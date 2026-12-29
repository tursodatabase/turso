use super::*;

/// Core implementation of IN expression logic that can be used in both conditional and expression contexts.
/// This follows SQLite's approach where a single core function handles all InList cases.
///
/// This is extracted from the original conditional implementation to be reusable.
/// The logic exactly matches the original conditional InList implementation.
///
/// An IN expression has one of the following formats:
///  ```sql
///      x IN (y1, y2,...,yN)
///      x IN (subquery) (Not yet implemented)
///  ```
/// The result of an IN operator is one of TRUE, FALSE, or NULL.  A NULL result
/// means that it cannot be determined if the LHS is contained in the RHS due
/// to the presence of NULL values.
///
/// One instruction compares x with a list of literals, see [translate_in_literals]. For the
/// other lists we do a simple full-scan with one comparison for each item.
///
/// Algorithm of the full-scan:
/// 1. Set the null-flag to false
/// 2. For each row in the RHS:
///     - Compare LHS and RHS
///     - If LHS matches RHS, returns TRUE
///     - If the comparison results in NULL, set the null-flag to true
/// 3. If the null-flag is true, return NULL
/// 4. Return FALSE
///
/// A "NOT IN" operator is computed by first computing the equivalent IN
/// operator, then interchanging the TRUE and FALSE results.
/// Compute the affinity for an IN expression.
/// For `x IN (y1, y2, ..., yN)`, the affinity is determined by the LHS expression `x`.
/// This follows SQLite's `exprINAffinity()` function.
fn in_expr_affinity(lhs: &ast::Expr, metadata: &impl ExprProperties) -> Affinity {
    // For parenthesized expressions (vectors), we take the first element's affinity
    // since scalar IN comparisons only use the first element
    match lhs {
        Expr::Parenthesized(exprs) if !exprs.is_empty() => get_expr_affinity(&exprs[0], metadata),
        _ => get_expr_affinity(lhs, metadata),
    }
}

#[instrument(skip(program, referenced_tables, resolver), level = Level::DEBUG)]
pub(super) fn translate_in_list(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    rhs: &[Box<ast::Expr>],
    condition_metadata: ConditionMetadata,
    // dest if null should be in ConditionMetadata
    resolver: &Resolver,
) -> Result<()> {
    let lhs_arity = expr_vector_size(lhs)?;
    if lhs_arity == 1 && rhs.len() > 2 && rhs.iter().all(|value| is_literal(value)) {
        return translate_in_literals(
            program,
            referenced_tables,
            lhs,
            rhs,
            condition_metadata,
            resolver,
        );
    }
    let lhs_reg = program.alloc_registers(lhs_arity);
    translate_row_value(
        program,
        referenced_tables,
        lhs,
        lhs_arity,
        lhs_reg,
        resolver,
    )?;
    let mut check_null_reg = 0;
    let mut check_null_in_row_values_reg = 0;
    let label_ok = program.allocate_label();
    let false_null_jump_targets_differ =
        condition_metadata.jump_target_when_false != condition_metadata.jump_target_when_null;

    // Compute the affinity for the IN comparison based on the LHS expression
    // This follows SQLite's exprINAffinity() approach
    let metadata = ExprContext::new(referenced_tables, resolver);
    let affinity = in_expr_affinity(lhs, &metadata);
    let cmp_flags = CmpInsFlags::default().with_affinity(affinity);
    let collation = in_list_collation(lhs, rhs, &metadata)?;

    if lhs_arity == 1 && false_null_jump_targets_differ {
        check_null_reg = program.alloc_register();
        program.emit_insn(Insn::BitAnd {
            lhs: lhs_reg,
            rhs: lhs_reg,
            dest: check_null_reg,
        });
    } else if lhs_arity > 1 {
        // Checking for NULL values in LHS so we can resolve to NULL early if found.
        // We can only early-jump if the expression can treat FALSE and NULL values the same.
        if !false_null_jump_targets_differ {
            for j in 0..lhs_arity {
                program.emit_insn(Insn::IsNull {
                    reg: lhs_reg + j,
                    target_pc: condition_metadata.jump_target_when_null,
                });
            }
        } else {
            check_null_in_row_values_reg = program.alloc_register();
            program.emit_insn(Insn::Integer {
                dest: check_null_in_row_values_reg,
                value: 0,
            });
        }
    }

    for (i, expr) in rhs.iter().enumerate() {
        let last_condition = i == rhs.len() - 1;
        let rhs_reg = program.alloc_registers(lhs_arity);
        translate_row_value(
            program,
            referenced_tables,
            expr,
            lhs_arity,
            rhs_reg,
            resolver,
        )?;

        if lhs_arity == 1 {
            // Scalar comparison path
            if check_null_reg != 0 && expr.can_be_null() {
                program.emit_insn(Insn::BitAnd {
                    lhs: check_null_reg,
                    rhs: rhs_reg,
                    dest: check_null_reg,
                });
            }

            if !last_condition || false_null_jump_targets_differ {
                if lhs_reg != rhs_reg {
                    program.emit_insn(Insn::Eq {
                        lhs: lhs_reg,
                        rhs: rhs_reg,
                        target_pc: label_ok,
                        flags: cmp_flags,
                        collation: collation.clone(),
                    });
                } else {
                    program.emit_insn(Insn::NotNull {
                        reg: lhs_reg,
                        target_pc: label_ok,
                    });
                }
            } else if lhs_reg != rhs_reg {
                program.emit_insn(Insn::Ne {
                    lhs: lhs_reg,
                    rhs: rhs_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                    flags: cmp_flags.jump_if_null(),
                    collation: collation.clone(),
                });
            } else {
                program.emit_insn(Insn::IsNull {
                    reg: lhs_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        } else {
            // Row-valued comparison path: compare each component
            if !last_condition || false_null_jump_targets_differ {
                // If all components match, jump to label_ok; otherwise skip to next RHS item
                let skip_label = program.allocate_label();

                // Check for unequal values and skip if one is found.
                for j in 0..lhs_arity {
                    let (aff, collation) =
                        row_component_affinity_collation(lhs, expr, j, &metadata)?;
                    let flags = CmpInsFlags::default().with_affinity(aff);
                    program.emit_insn(Insn::Ne {
                        lhs: lhs_reg + j,
                        rhs: rhs_reg + j,
                        target_pc: skip_label,
                        flags,
                        collation,
                    });
                }

                // Checking for null values after fully confirming there are no inequalities.
                // The goal is to avoid prematurely resolving the result to NULL when inequalities are
                // found when comparing row-values component-by-component. E.g. (NULL,1) IN ((2,2)) resolves
                // to FALSE but (NULL,2) IN ((2,2)) resolves to NULL.
                let set_null_flag_label = program.allocate_label();
                let null_target_label = if false_null_jump_targets_differ {
                    set_null_flag_label
                } else {
                    // skip setting the null flag when nulls are treated the same way as falses
                    skip_label
                };
                for j in 0..lhs_arity {
                    // keep this explicit so NULL checks are not unnecessarily emitted
                    if false_null_jump_targets_differ {
                        program.emit_insn(Insn::IsNull {
                            reg: lhs_reg + j,
                            target_pc: null_target_label,
                        })
                    }
                    program.emit_insn(Insn::IsNull {
                        reg: rhs_reg + j,
                        target_pc: null_target_label,
                    });
                }
                program.emit_insn(Insn::Goto {
                    target_pc: label_ok,
                });

                if check_null_in_row_values_reg != 0 {
                    program.preassign_label_to_next_insn(set_null_flag_label);
                    program.emit_insn(Insn::Integer {
                        value: 1,
                        dest: check_null_in_row_values_reg,
                    });
                }

                program.preassign_label_to_next_insn(skip_label);
            } else {
                // Last condition, simple case: jump to false if any component doesn't match
                for j in 0..lhs_arity {
                    let (aff, collation) =
                        row_component_affinity_collation(lhs, expr, j, &metadata)?;
                    let flags = CmpInsFlags::default().with_affinity(aff).jump_if_null();
                    program.emit_insn(Insn::Ne {
                        lhs: lhs_reg + j,
                        rhs: rhs_reg + j,
                        target_pc: condition_metadata.jump_target_when_false,
                        flags,
                        collation,
                    });
                }
            }
        }
    }
    if check_null_reg != 0 {
        program.emit_insn(Insn::IsNull {
            reg: check_null_reg,
            target_pc: condition_metadata.jump_target_when_null,
        });
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_false,
        });
    }

    if check_null_in_row_values_reg != 0 {
        program.emit_insn(Insn::If {
            reg: check_null_in_row_values_reg,
            target_pc: condition_metadata.jump_target_when_null,
            jump_if_null: false,
        });
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_false,
        });
    }

    // we don't know exactly what instruction will came next and it's important to chain label to the execution flow rather then exact next instruction
    // for example, next instruction can be register assignment, which can be moved by optimized to the constant section
    // in this case, label_ok must be changed accordingly and be re-binded to another instruction followed the current translation unit after constants reording
    program.preassign_label_to_next_insn(label_ok);

    // by default if IN expression is true we just continue to the next instruction
    if condition_metadata.jump_if_condition_is_true {
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_true,
        });
    }
    // todo: deallocate check_null_reg

    Ok(())
}

/// Whether `expr` is a literal or a parameter. A literal can have a sign.
fn is_literal(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Literal(_) | ast::Expr::Parameter(_) => true,
        ast::Expr::Unary(ast::UnaryOperator::Negative | ast::UnaryOperator::Positive, operand) => {
            matches!(operand.as_ref(), ast::Expr::Literal(_))
        }
        _ => false,
    }
}

/// Translates `lhs IN (rhs)` for a list of literals. They cannot give an error, so all of them
/// are in registers before the first comparison, and one instruction compares them with `lhs`.
fn translate_in_literals(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    rhs: &[Box<ast::Expr>],
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let lhs_reg = program.alloc_register();
    translate_row_value(program, referenced_tables, lhs, 1, lhs_reg, resolver)?;
    let start_reg = program.alloc_registers(rhs.len());
    for (i, value) in rhs.iter().enumerate() {
        translate_expr(program, referenced_tables, value, start_reg + i, resolver)?;
    }

    // The result is NULL and not FALSE if `lhs` is NULL, or if `lhs` is not in a list with a NULL.
    let mut null_items = Vec::new();
    if condition_metadata.jump_target_when_false != condition_metadata.jump_target_when_null {
        program.emit_insn(Insn::IsNull {
            reg: lhs_reg,
            target_pc: condition_metadata.jump_target_when_null,
        });
        null_items.extend((0..rhs.len()).filter(|&i| rhs[i].can_be_null()));
    }
    let is_true = program.allocate_label();
    let is_not_found = if null_items.is_empty() {
        condition_metadata.jump_target_when_false
    } else {
        program.allocate_label()
    };
    let metadata = ExprContext::new(referenced_tables, resolver);
    program.emit_insn(Insn::NotIn {
        reg: lhs_reg,
        start_reg,
        count: rhs.len(),
        target_pc: is_not_found,
        affinity: in_expr_affinity(lhs, &metadata),
        collation: in_list_collation(lhs, rhs, &metadata)?,
    });
    if !null_items.is_empty() {
        program.emit_insn(Insn::Goto { target_pc: is_true });
        program.preassign_label_to_next_insn(is_not_found);
        for i in null_items {
            program.emit_insn(Insn::IsNull {
                reg: start_reg + i,
                target_pc: condition_metadata.jump_target_when_null,
            });
        }
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_false,
        });
    }
    program.preassign_label_to_next_insn(is_true);
    if condition_metadata.jump_if_condition_is_true {
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_true,
        });
    }
    Ok(())
}

/// Sets `dest_reg` to 1 when the schema condition `expr` is true, and to 0
/// when it is false or NULL. As in SQLite, the condition is coded as jumps, so
/// an AND or OR does not run an operand that cannot change its result.
pub(crate) fn emit_schema_condition_flag(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    dest_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let is_true = program.allocate_label();
    let is_false = program.allocate_label();
    program.emit_int(0, dest_reg);
    translate_schema_condition_expr(
        program,
        referenced_tables,
        expr,
        ConditionMetadata {
            jump_if_condition_is_true: false,
            jump_target_when_true: is_true,
            jump_target_when_false: is_false,
            jump_target_when_null: is_false,
        },
        resolver,
    )?;
    program.preassign_label_to_next_insn(is_true);
    program.emit_int(1, dest_reg);
    program.preassign_label_to_next_insn(is_false);
    Ok(())
}

/// Translates the CHECK constraint `expr` as jumps: to `passed_label` when
/// it is true or NULL, and to the next instruction when it is false. As in
/// SQLite's sqlite3ExprIfTrue() with SQLITE_JUMPIFNULL, an AND, OR or NOT is
/// coded as jumps, so an operand that cannot change the result does not run.
pub(crate) fn translate_check_constraint_jumps(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    passed_label: BranchOffset,
    resolver: &Resolver,
) -> Result<()> {
    let failed = program.allocate_label();
    translate_schema_condition_expr(
        program,
        referenced_tables,
        expr,
        ConditionMetadata {
            jump_if_condition_is_true: true,
            jump_target_when_true: passed_label,
            jump_target_when_false: failed,
            jump_target_when_null: passed_label,
        },
        resolver,
    )?;
    program.preassign_label_to_next_insn(failed);
    Ok(())
}

/// Translates a CHECK constraint or the WHERE clause of a partial index as a
/// condition, as [translate_condition_expr()] does, but keeps all of its code
/// in place. No constant part moves to the init section, because there it runs
/// even when the AND or OR around it skips it. A date() call that reads the
/// clock fails when it runs in a schema expression.
fn translate_schema_condition_expr(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let next_span_idx = program.constants_in_place_start();
    translate_condition_expr(
        program,
        referenced_tables,
        expr,
        condition_metadata,
        resolver,
    )?;
    program.constant_spans_invalidate_after(next_span_idx);
    Ok(())
}

/// Jumps to `not_true` when `condition` is false or NULL, and continues with the next instruction
/// when it is true. This is the jump of a WHEN term, an iif() condition and a FILTER clause.
///
/// As in SQLite's sqlite3ExprIfFalse(), comparisons jump directly, and their result does not go
/// through a register.
pub(crate) fn translate_jump_if_not_true(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    condition: &ast::Expr,
    not_true: BranchOffset,
    resolver: &Resolver,
) -> Result<()> {
    // Both operands of one comparison run in each case. With direct jumps, an AND or OR skips an
    // operand that cannot change the result. [translate_expr] runs such an operand, so a function
    // call in it can give an error. Thus only an AND or OR without function calls jumps directly.
    let jumps_directly = only_compares_values(condition)
        || match unwrap_parens(condition)? {
            ast::Expr::Binary(_, op, _) => op.is_comparison(),
            ast::Expr::IsNull(_)
            | ast::Expr::NotNull(_)
            | ast::Expr::InList { .. }
            | ast::Expr::Between { .. } => true,
            _ => false,
        };
    if let Some(referenced_tables) = referenced_tables.filter(|_| jumps_directly) {
        let is_true = program.allocate_label();
        translate_condition_expr(
            program,
            referenced_tables,
            condition,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: is_true,
                jump_target_when_false: not_true,
                jump_target_when_null: not_true,
            },
            resolver,
        )?;
        program.preassign_label_to_next_insn(is_true);
    } else {
        let reg = program.alloc_register();
        translate_expr(program, referenced_tables, condition, reg, resolver)?;
        program.emit_insn(Insn::IfNot {
            reg,
            target_pc: not_true,
            jump_if_null: true,
        });
    }
    Ok(())
}

/// Whether `condition` only compares columns, literals and parameters, also with AND, OR and NOT.
/// Its literals and parameters cannot give an error, so they can run before the condition. Only a
/// virtual column can give an error. As in SQLite, an AND or OR does not read a column that cannot
/// change its result.
pub(super) fn only_compares_values(condition: &ast::Expr) -> bool {
    match condition {
        ast::Expr::Parenthesized(exprs) => exprs.len() == 1 && only_compares_values(&exprs[0]),
        ast::Expr::Binary(lhs, ast::Operator::And | ast::Operator::Or, rhs) => {
            only_compares_values(lhs) && only_compares_values(rhs)
        }
        ast::Expr::Unary(ast::UnaryOperator::Not, operand) => only_compares_values(operand),
        ast::Expr::Binary(lhs, op, rhs) => {
            op.is_comparison() && is_plain_value(lhs) && is_plain_value(rhs)
        }
        ast::Expr::IsNull(operand) | ast::Expr::NotNull(operand) => is_plain_value(operand),
        ast::Expr::InList {
            lhs,
            not: _not,
            rhs,
        } => is_plain_value(lhs) && rhs.iter().all(|value| is_plain_value(value)),
        ast::Expr::Between {
            lhs,
            not: _not,
            start,
            end,
        } => is_plain_value(lhs) && is_plain_value(start) && is_plain_value(end),
        _ => false,
    }
}

/// Whether `expr` is a column, a literal or a parameter, also with a sign or a collation.
fn is_plain_value(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Literal(_)
        | ast::Expr::Parameter(_) => true,
        ast::Expr::Unary(ast::UnaryOperator::Negative | ast::UnaryOperator::Positive, operand)
        | ast::Expr::Collate(operand, _) => is_plain_value(operand),
        _ => false,
    }
}

#[instrument(skip(program, referenced_tables, expr, resolver), level = Level::DEBUG)]
pub fn translate_condition_expr(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let expr = simplified_and_or(expr);
    if resolver.resolve_cached_expr_reg(expr).is_some() {
        let reg = program.alloc_register();
        translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
        emit_cond_jump(program, condition_metadata, reg);
        return Ok(());
    }
    if has_expression_index_values(program, Some(referenced_tables)) {
        let index_value_reg = program.alloc_register();
        if try_emit_expression_index_value(
            program,
            Some(referenced_tables),
            expr,
            index_value_reg,
            resolver,
        )? {
            emit_cond_jump(program, condition_metadata, index_value_reg);
            return Ok(());
        }
        program.release_registers(index_value_reg, 1);
    }
    if let ast::Expr::Binary(lhs, ast::Operator::And | ast::Operator::Or, rhs) = expr {
        if let Some(operand) = shared_operand(lhs, rhs, resolver)? {
            return translate_conditions_with_operand(
                program,
                referenced_tables,
                expr,
                operand,
                condition_metadata,
                resolver,
            );
        }
    }
    match expr {
        ast::Expr::Binary(lhs, ast::Operator::And, rhs) => {
            // In a binary AND, never jump to the parent 'jump_target_when_true' label on the first condition, because
            // the second condition MUST also be true. Instead we instruct the child expression to jump to a local
            // true label.
            // A NULL left side goes to the NULL target only when that is the
            // false target. Otherwise the right side decides between false
            // and NULL, as with SQLite's jumpIfNull^SQLITE_JUMPIFNULL.
            let jump_target_when_true = program.allocate_label();
            let null_is_false = condition_metadata.jump_target_when_null
                == condition_metadata.jump_target_when_false;
            translate_condition_expr(
                program,
                referenced_tables,
                lhs,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_true,
                    jump_target_when_null: if null_is_false {
                        condition_metadata.jump_target_when_false
                    } else {
                        jump_target_when_true
                    },
                    ..condition_metadata
                },
                resolver,
            )?;
            program.preassign_label_to_next_insn(jump_target_when_true);
            translate_condition_expr(
                program,
                referenced_tables,
                rhs,
                condition_metadata,
                resolver,
            )
        }
        ast::Expr::Binary(lhs, ast::Operator::Or, rhs) => {
            // In a binary OR, never jump to the parent 'jump_target_when_false' or
            // 'jump_target_when_null' label on the first condition, because the second
            // condition CAN also be true. Instead we instruct the child expression to
            // jump to a local false label so the right side of OR gets evaluated.
            // This is critical for cases like `x IN (NULL, 3) OR b` where the left side
            // evaluates to NULL — we must still evaluate the right side.
            // When the NULL target is the true target, a NULL left side goes
            // there at once, because the OR is then true or NULL.
            let jump_target_when_false = program.allocate_label();
            let null_is_true = condition_metadata.jump_target_when_null
                == condition_metadata.jump_target_when_true;
            translate_condition_expr(
                program,
                referenced_tables,
                lhs,
                ConditionMetadata {
                    jump_if_condition_is_true: true,
                    jump_target_when_false,
                    jump_target_when_null: if null_is_true {
                        condition_metadata.jump_target_when_true
                    } else {
                        jump_target_when_false
                    },
                    ..condition_metadata
                },
                resolver,
            )?;
            program.preassign_label_to_next_insn(jump_target_when_false);
            translate_condition_expr(
                program,
                referenced_tables,
                rhs,
                condition_metadata,
                resolver,
            )
        }
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => translate_condition_expr(
            program,
            referenced_tables,
            &exprs[0],
            condition_metadata,
            resolver,
        ),
        // As in SQLite's sqlite3ExprIfTrue() and sqlite3ExprIfFalse(), NOT is
        // coded as jumps on its operand with the true and false targets
        // swapped. Then an AND or OR under NOT does not run an operand that
        // cannot change the result. NOT NULL is NULL, so the NULL target stays.
        ast::Expr::Unary(ast::UnaryOperator::Not, inner) => translate_condition_expr(
            program,
            referenced_tables,
            inner,
            ConditionMetadata {
                jump_if_condition_is_true: !condition_metadata.jump_if_condition_is_true,
                jump_target_when_true: condition_metadata.jump_target_when_false,
                jump_target_when_false: condition_metadata.jump_target_when_true,
                jump_target_when_null: condition_metadata.jump_target_when_null,
            },
            resolver,
        ),
        _ => translate_leaf_condition_expr(
            program,
            referenced_tables,
            expr,
            condition_metadata,
            resolver,
        ),
    }
}

/// Translates `expr`, an AND or OR whose two sides compare `operand` first. It
/// is never inlined, so that [translate_condition_expr()] does not pay for a
/// second resolver at every level.
#[inline(never)]
fn translate_conditions_with_operand(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    operand: &ast::Expr,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let mut resolver = resolver.fork_with_expr_cache();
    translate_shared_operand(program, Some(referenced_tables), operand, &mut resolver)?;
    translate_condition_expr(
        program,
        referenced_tables,
        expr,
        condition_metadata,
        &resolver,
    )
}

/// Computes `operand` one time and adds its register to the cache of `resolver`.
/// Conditions that are translated with this resolver then read the register. A
/// row value has one register for each of its columns.
pub(crate) fn translate_shared_operand(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    operand: &ast::Expr,
    resolver: &mut Resolver,
) -> Result<()> {
    let len = expr_vector_size(operand)?;
    let start_reg = if len == 1 {
        resolve_expr(program, referenced_tables, operand, resolver)?
    } else {
        let start_reg = program.alloc_registers(len);
        translate_row_value(
            program,
            referenced_tables,
            operand,
            len,
            start_reg,
            resolver,
        )?;
        start_reg
    };
    resolver.enable_expr_to_reg_cache();
    for idx in 0..len {
        let component = row_value_component_expr(operand, idx)?.into_owned();
        resolver.cache_expr_reg(std::borrow::Cow::Owned(component), start_reg + idx);
    }
    Ok(())
}

/// The expression that `condition` and `next`, a condition that runs after it
/// for the same row, both compare first with another value. For example,
/// `a BETWEEN x AND y` is `a >= x AND a <= y`. Both conditions can then use one
/// register for this expression. Returns `None` if it is in a register already.
pub(crate) fn shared_operand<'e>(
    condition: &'e ast::Expr,
    next: &ast::Expr,
    resolver: &Resolver,
) -> Result<Option<&'e ast::Expr>> {
    let (Some(operand), Some(next_operand)) = (
        first_compared_operand(condition)?,
        first_compared_operand(next)?,
    ) else {
        return Ok(None);
    };
    // A cache that is not enabled yet has expressions for registers that this
    // condition does not write.
    let cache_is_usable =
        resolver.expr_to_reg_cache_enabled || resolver.expr_to_reg_cache.is_empty();
    let can_share = cache_is_usable
        && exprs_are_equivalent(operand, next_operand)
        && expr_vector_size(operand)? == 1
        && !operand.is_constant(resolver)
        && resolver.resolve_cached_expr_reg(operand).is_none()
        && !expr_is_volatile(operand, resolver)?;
    Ok(can_share.then_some(operand))
}

/// The left operand of the comparison that `condition` always runs first. The
/// search looks only at an AND or OR of comparisons, so that a long chain of
/// conditions does not search each part many times.
fn first_compared_operand(condition: &ast::Expr) -> Result<Option<&ast::Expr>> {
    use ast::Operator::*;
    let first = match unwrap_parens(condition)? {
        ast::Expr::Binary(first, And | Or, _) => unwrap_parens(first)?,
        first => first,
    };
    Ok(match first {
        ast::Expr::Binary(
            operand,
            Less | LessEquals | Greater | GreaterEquals | Equals | NotEquals,
            _,
        ) => Some(operand),
        ast::Expr::Between {
            lhs,
            not: _not,
            start: _start,
            end: _end,
        } => Some(lhs),
        _ => None,
    })
}

/// `expr` without the operands of AND and OR that a known TRUE or FALSE
/// operand makes useless, as SQLite's sqlite3ExprSimplifiedAndOr(). For
/// example, `x OR 1` is `1`, and `x AND 1` is `x`.
fn simplified_and_or(expr: &ast::Expr) -> &ast::Expr {
    let (lhs, op, rhs) = match expr {
        ast::Expr::Binary(lhs, op @ (ast::Operator::And | ast::Operator::Or), rhs) => {
            (lhs, op, rhs)
        }
        _ => return expr,
    };
    let lhs = simplified_and_or(lhs);
    let rhs = simplified_and_or(rhs);
    let is_and = *op == ast::Operator::And;
    if known_truth_value(lhs) == Some(true) || known_truth_value(rhs) == Some(false) {
        if is_and {
            rhs
        } else {
            lhs
        }
    } else if known_truth_value(rhs) == Some(true) || known_truth_value(lhs) == Some(false) {
        if is_and {
            lhs
        } else {
            rhs
        }
    } else {
        expr
    }
}

/// The truth value that SQLite gives an expression while it parses it: an
/// integer literal that fits in 32 bits, or TRUE or FALSE. These are the
/// expressions that SQLite marks EP_IsTrue or EP_IsFalse. Other constants
/// are not known, so an operand next to them still runs, as in SQLite.
fn known_truth_value(expr: &ast::Expr) -> Option<bool> {
    match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => known_truth_value(&exprs[0]),
        ast::Expr::Literal(ast::Literal::True) => Some(true),
        ast::Expr::Literal(ast::Literal::False) => Some(false),
        ast::Expr::Literal(ast::Literal::Numeric(text)) => {
            let value = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
                Some(hex) if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
                    u32::from_str_radix(hex.trim_start_matches('0'), 16)
                        .ok()
                        .or_else(|| hex.bytes().all(|b| b == b'0').then_some(0))
                        .filter(|v| v & 0x8000_0000 == 0)? as i64
                }
                Some(_) => return None,
                None if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) => {
                    text.parse::<i32>().ok()? as i64
                }
                None => return None,
            };
            Some(value != 0)
        }
        _ => None,
    }
}

/// Translates a condition that is not an AND, an OR, a NOT, or a parenthesized
/// condition. It is never inlined, so that the recursion over AND and OR in
/// [translate_condition_expr()] does not pay for its stack frame at every level.
#[inline(never)]
fn translate_leaf_condition_expr(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    match expr {
        ast::Expr::SubqueryResult { query_type, .. } => match query_type {
            SubqueryType::Exists { result_reg } => {
                emit_cond_jump(program, condition_metadata, *result_reg);
            }
            SubqueryType::In { .. } => {
                let result_reg = program.alloc_register();
                translate_expr(program, Some(referenced_tables), expr, result_reg, resolver)?;
                emit_cond_jump(program, condition_metadata, result_reg);
            }
            SubqueryType::Array { .. } => {
                unreachable!("the typer wraps an ARRAY sublink in a typed node")
            }
            SubqueryType::RowValue { num_regs, .. } => {
                if *num_regs != 1 {
                    // A query like SELECT * FROM t WHERE (SELECT ...) must return a single column.
                    return Err(resolver.catalog.dialect.refusal_error(
                        crate::dialect::Refusal::ScalarSubqueryColumnCount {
                            columns: *num_regs,
                            in_result_list: false,
                        },
                    ));
                }
                let result_reg = program.alloc_register();
                translate_expr(program, Some(referenced_tables), expr, result_reg, resolver)?;
                emit_cond_jump(program, condition_metadata, result_reg);
            }
        },
        ast::Expr::Register { .. } => {
            crate::bail_parse_error!(
                "Register in WHERE clause is currently unused. Consider removing Resolver::expr_to_reg_cache and using Expr::Register instead"
            );
        }
        ast::Expr::Collate(_, _) => {
            crate::bail_parse_error!("Collate in WHERE clause is not supported");
        }
        ast::Expr::DoublyQualified(_, _, _) | ast::Expr::Id(_) | ast::Expr::Qualified(_, _) => {
            crate::bail_parse_error!(
                "DoublyQualified/Id/Qualified should have been rewritten to Column during binding"
            );
        }
        ast::Expr::Exists(_) => {
            crate::bail_parse_error!("EXISTS in WHERE clause is not supported");
        }
        ast::Expr::Subquery(_) => {
            crate::bail_parse_error!("Subquery in WHERE clause is not supported");
        }
        ast::Expr::InSelect { .. } => {
            crate::bail_parse_error!("IN (...subquery) in WHERE clause is not supported");
        }
        ast::Expr::InTable { .. } => {
            crate::bail_parse_error!("Table expression in WHERE clause is not supported");
        }
        ast::Expr::FunctionCallStar { .. } => {
            crate::bail_parse_error!("FunctionCallStar in WHERE clause is not supported");
        }
        ast::Expr::Raise(_, _) => {
            crate::bail_parse_error!("RAISE in WHERE clause is not supported");
        }
        ast::Expr::Between { start, end, .. } if is_plain_value(start) && is_plain_value(end) => {
            translate_between_condition(
                program,
                referenced_tables,
                expr,
                condition_metadata,
                resolver,
            )?;
        }
        // Both bounds run in each case, because one of them can give an error.
        ast::Expr::Between { .. } => {
            let between_result_reg = program.alloc_register();
            translate_between_expr(
                program,
                Some(referenced_tables),
                expr,
                between_result_reg,
                resolver,
            )?;
            emit_cond_jump(program, condition_metadata, between_result_reg);
        }
        ast::Expr::Parameter(_) => {
            let reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
            emit_cond_jump(program, condition_metadata, reg);
        }
        ast::Expr::Name(_) => {
            crate::bail_parse_error!("Name as a direct predicate in WHERE clause is not supported");
        }
        ast::Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _) => {
            unreachable!("AND and OR are translated by translate_condition_expr()")
        }
        // Handle IS TRUE/IS FALSE/IS NOT TRUE/IS NOT FALSE in conditions
        // Delegate to translate_expr which handles these correctly with IsTrue instruction
        ast::Expr::Binary(_, ast::Operator::Is | ast::Operator::IsNot, e2)
            if truth_test_rhs(e2).is_some() =>
        {
            let reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
            emit_cond_jump(program, condition_metadata, reg);
        }
        // Handle IS NULL/IS NOT NULL in conditions using IsNull/NotNull opcodes.
        // "a IS NULL" is parsed as Binary(a, Is, Null), but we need to use the IsNull opcode
        // (not Eq/Ne with null_eq flag) for correct NULL handling in WHERE clauses.
        ast::Expr::Binary(e1, ast::Operator::Is, e2)
            if matches!(e2.as_ref(), ast::Expr::Literal(ast::Literal::Null)) =>
        {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), e1, cur_reg, resolver)?;
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        ast::Expr::Binary(e1, ast::Operator::IsNot, e2)
            if matches!(e2.as_ref(), ast::Expr::Literal(ast::Literal::Null)) =>
        {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), e1, cur_reg, resolver)?;
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        ast::Expr::Binary(e1, op, e2) => {
            let result_reg = program.alloc_register();
            binary_expr_shared(
                program,
                Some(referenced_tables),
                e1,
                e2,
                op,
                result_reg,
                resolver,
                BinaryEmitMode::Condition(condition_metadata),
            )?;
        }
        ast::Expr::Unresolved(_) => {
            unreachable!("name binding replaces each unresolved node")
        }
        ast::Expr::Literal(_)
        | ast::Expr::Typed(_)
        | ast::Expr::Cast { .. }
        | ast::Expr::FunctionCall { .. }
        | ast::Expr::AggregateOfEnclosingQuery { .. }
        | ast::Expr::MergedColumn(_)
        | ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Case { .. } => {
            let reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
            emit_cond_jump(program, condition_metadata, reg);
        }

        ast::Expr::InList { lhs, not, rhs } => {
            let ConditionMetadata {
                jump_if_condition_is_true,
                jump_target_when_true,
                jump_target_when_false,
                jump_target_when_null,
            } = condition_metadata;

            // Adjust targets if `NOT IN`
            let (adjusted_metadata, not_true_label, not_false_label) = if *not {
                let not_true_label = program.allocate_label();
                let not_false_label = program.allocate_label();
                (
                    ConditionMetadata {
                        jump_if_condition_is_true,
                        jump_target_when_true: not_true_label,
                        jump_target_when_false: not_false_label,
                        jump_target_when_null,
                    },
                    Some(not_true_label),
                    Some(not_false_label),
                )
            } else {
                (condition_metadata, None, None)
            };

            translate_in_list(
                program,
                Some(referenced_tables),
                lhs,
                rhs,
                adjusted_metadata,
                resolver,
            )?;

            if *not {
                // When IN is TRUE (match found), NOT IN should be FALSE
                program.preassign_label_to_next_insn(not_true_label.unwrap());
                program.emit_insn(Insn::Goto {
                    target_pc: jump_target_when_false,
                });

                // When IN is FALSE (no match), NOT IN should be TRUE
                program.preassign_label_to_next_insn(not_false_label.unwrap());
                program.emit_insn(Insn::Goto {
                    target_pc: jump_target_when_true,
                });
            }
        }
        ast::Expr::Like { not, .. } => {
            let cur_reg = program.alloc_register();
            translate_like_base(program, Some(referenced_tables), expr, cur_reg, resolver)?;
            if !*not {
                emit_cond_jump(program, condition_metadata, cur_reg);
            } else if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::IfNot {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                    jump_if_null: condition_metadata.null_jumps(),
                });
            } else {
                program.emit_insn(Insn::If {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                    jump_if_null: condition_metadata.null_jumps(),
                });
            }
        }
        ast::Expr::Parenthesized(exprs) => {
            turso_assert!(exprs.len() != 1);
            crate::bail_parse_error!(
                "parenthesized conditional should have exactly one expression"
            );
        }
        ast::Expr::NotNull(expr) => {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, cur_reg, resolver)?;
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        ast::Expr::IsNull(expr) => {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, cur_reg, resolver)?;
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        // NOT is coded as jumps by translate_condition_expr(). The other unary
        // operators give a value, so the jump tests that value.
        ast::Expr::Unary(_, _) => {
            let expr_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, expr_reg, resolver)?;
            emit_cond_jump(program, condition_metadata, expr_reg);
        }
        ast::Expr::Default => {
            crate::bail_parse_error!("DEFAULT is only valid in INSERT VALUES");
        }
    }
    Ok(())
}
