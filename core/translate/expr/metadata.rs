use super::*;

#[derive(Debug, Clone, Copy)]
pub struct ConditionMetadata {
    pub jump_if_condition_is_true: bool,
    pub jump_target_when_true: BranchOffset,
    pub jump_target_when_false: BranchOffset,
    pub jump_target_when_null: BranchOffset,
}

impl ConditionMetadata {
    /// Whether a NULL result takes the jump of the condition. It does when the
    /// NULL target is the jump target, as with SQLite's SQLITE_JUMPIFNULL.
    /// Otherwise a NULL result goes to the next instruction.
    pub(super) fn null_jumps(&self) -> bool {
        let jump_target = if self.jump_if_condition_is_true {
            self.jump_target_when_true
        } else {
            self.jump_target_when_false
        };
        self.jump_target_when_null == jump_target
    }
}

#[inline(never)]
pub(super) fn translate_between_expr(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    between_expr: &ast::Expr,
    target_register: usize,
    resolver: &Resolver,
    emit_mode: BinaryEmitMode,
) -> Result<usize> {
    let ast::Expr::Between {
        lhs,
        not,
        start,
        end,
    } = between_expr
    else {
        unreachable!("translate_between_expr expects Expr::Between");
    };
    let (lower_expr, upper_expr, combine_op) =
        build_between_terms(*lhs.clone(), *not, *start.clone(), *end.clone());
    expr_vector_size(between_expr)?;
    let lhs_arity = expr_vector_size(lhs)?;
    if lhs_arity > 1
        && !expr_contains_subquery(lhs)
        && !expr_contains_nondeterministic_scalar_function(lhs, resolver)?
    {
        let expr = ast::Expr::Binary(Box::new(lower_expr), combine_op, Box::new(upper_expr));
        match emit_mode {
            BinaryEmitMode::Value => {
                translate_expr(program, referenced_tables, &expr, target_register, resolver)?;
            }
            BinaryEmitMode::Condition(metadata) => {
                translate_condition_expr(
                    program,
                    referenced_tables.expect("conditions require table references"),
                    &expr,
                    metadata,
                    resolver,
                )?;
            }
        }
        return Ok(target_register);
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
    let next_comparison = program.allocate_label();
    let mut result_regs = [0; 2];
    for (index, expr) in [&lower_expr, &upper_expr].into_iter().enumerate() {
        let is_lower = index == 0;
        let mode = match emit_mode {
            BinaryEmitMode::Condition(metadata) if is_lower => BinaryEmitMode::Condition(if *not {
                ConditionMetadata {
                    jump_if_condition_is_true: true,
                    jump_target_when_false: next_comparison,
                    jump_target_when_null: next_comparison,
                    ..metadata
                }
            } else {
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_true: next_comparison,
                    ..metadata
                }
            }),
            mode => mode,
        };
        // A constant in the upper bound can fail. It must stay behind the branch.
        let span = (!is_lower && matches!(mode, BinaryEmitMode::Condition(_)))
            .then(|| program.constants_in_place_start());
        result_regs[index] = program.alloc_register();
        let result = emit_between_comparison(
            program,
            referenced_tables,
            expr,
            lhs_reg,
            lhs_arity,
            result_regs[index],
            resolver,
            mode,
        );
        if let Some(span) = span {
            program.constant_spans_invalidate_after(span);
        }
        result?;
        if is_lower {
            program.preassign_label_to_next_insn(next_comparison);
        }
    }

    if matches!(emit_mode, BinaryEmitMode::Value) {
        let [lower_reg, upper_reg] = result_regs;
        program.emit_insn(match combine_op {
            ast::Operator::And => Insn::And {
                lhs: lower_reg,
                rhs: upper_reg,
                dest: target_register,
            },
            ast::Operator::Or => Insn::Or {
                lhs: lower_reg,
                rhs: upper_reg,
                dest: target_register,
            },
            _ => unreachable!("BETWEEN combine operator must be AND/OR"),
        });
    }

    Ok(target_register)
}

/// Emits one comparison from the saved left operand. The two bounds can
/// require different types or affinities for that operand.
#[allow(clippy::too_many_arguments)]
fn emit_between_comparison(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    lhs_reg: usize,
    arity: usize,
    result_reg: usize,
    resolver: &Resolver,
    mode: BinaryEmitMode,
) -> Result<()> {
    let ast::Expr::Binary(lhs, op, bound) = expr else {
        unreachable!("BETWEEN terms must be comparisons");
    };
    let bound_reg = program.alloc_registers(arity);
    let lhs_reg = translate_in_lhs_for_element(
        program,
        referenced_tables,
        lhs,
        lhs_reg,
        arity,
        bound,
        resolver,
    )?;
    translate_compared_operand(program, referenced_tables, bound, lhs, bound_reg, resolver)?;
    if arity == 1 {
        return match mode {
            BinaryEmitMode::Value => emit_binary_insn(
                program,
                op,
                lhs_reg,
                bound_reg,
                result_reg,
                lhs,
                bound,
                referenced_tables,
                resolver,
            ),
            BinaryEmitMode::Condition(metadata) => emit_binary_condition_insn(
                program,
                op,
                lhs_reg,
                bound_reg,
                result_reg,
                lhs,
                bound,
                referenced_tables,
                metadata,
                resolver,
            ),
        };
    }
    emit_binary_expr_row_valued(
        program,
        op,
        lhs_reg,
        bound_reg,
        arity,
        result_reg,
        lhs,
        bound,
        referenced_tables,
        resolver,
    )?;
    if let BinaryEmitMode::Condition(metadata) = mode {
        emit_cond_jump(program, metadata, result_reg);
    }
    Ok(())
}

pub(in crate::translate) fn build_between_terms(
    lhs: ast::Expr,
    not: bool,
    start: ast::Expr,
    end: ast::Expr,
) -> (ast::Expr, ast::Expr, ast::Operator) {
    let (lower_op, upper_op, combine_op) = if not {
        (
            ast::Operator::Less,
            ast::Operator::Greater,
            ast::Operator::Or,
        )
    } else {
        (
            ast::Operator::GreaterEquals,
            ast::Operator::LessEquals,
            ast::Operator::And,
        )
    };
    let lower_expr = ast::Expr::Binary(Box::new(lhs.clone()), lower_op, Box::new(start));
    let upper_expr = ast::Expr::Binary(Box::new(lhs), upper_op, Box::new(end));
    (lower_expr, upper_expr, combine_op)
}

#[instrument(skip_all, level = Level::DEBUG)]
pub(super) fn emit_cond_jump(
    program: &mut ProgramBuilder,
    cond_meta: ConditionMetadata,
    reg: usize,
) {
    if cond_meta.jump_if_condition_is_true {
        program.emit_insn(Insn::If {
            reg,
            target_pc: cond_meta.jump_target_when_true,
            jump_if_null: cond_meta.null_jumps(),
        });
    } else {
        program.emit_insn(Insn::IfNot {
            reg,
            target_pc: cond_meta.jump_target_when_false,
            jump_if_null: cond_meta.null_jumps(),
        });
    }
}

pub(super) fn supports_row_value_binary_comparison(operator: &ast::Operator) -> bool {
    matches!(
        operator,
        ast::Operator::Equals
            | ast::Operator::NotEquals
            | ast::Operator::Less
            | ast::Operator::LessEquals
            | ast::Operator::Greater
            | ast::Operator::GreaterEquals
            | ast::Operator::Is
            | ast::Operator::IsNot
    )
}

macro_rules! expect_arguments_exact {
    (
        $args:expr,
        $expected_arguments:expr,
        $func:ident
    ) => {{
        let args = $args;
        let args = if !args.is_empty() {
            if args.len() != $expected_arguments {
                crate::bail_parse_error!(
                    "{} function called with not exactly {} arguments",
                    $func.to_string(),
                    $expected_arguments,
                );
            }
            args
        } else {
            crate::bail_parse_error!("{} function with no arguments", $func.to_string());
        };

        args
    }};
}

macro_rules! expect_arguments_max {
    (
        $args:expr,
        $expected_arguments:expr,
        $func:ident
    ) => {{
        let args = $args;
        let args = if !args.is_empty() {
            if args.len() > $expected_arguments {
                crate::bail_parse_error!(
                    "{} function called with more than {} arguments",
                    $func.to_string(),
                    $expected_arguments,
                );
            }
            args
        } else {
            crate::bail_parse_error!("{} function with no arguments", $func.to_string());
        };

        args
    }};
}

/// Translate a function that is desugared into a dedicated variadic-argument instruction.
/// Evaluates all args into consecutive registers, then emits the instruction.
/// The instruction must have fields `start_reg`, `count`, and `dest`.
///
/// Used by: Array (MakeArray), struct_pack (also MakeArray).
macro_rules! translate_variadic_insn {
    ($program:expr, $referenced_tables:expr, $resolver:expr, $args:expr, $dest:expr,
     $Insn:ident) => {{
        let start_reg = $program.alloc_registers($args.len());
        for (i, arg) in $args.iter().enumerate() {
            translate_expr($program, $referenced_tables, arg, start_reg + i, $resolver)?;
        }
        $program.emit_insn(Insn::$Insn {
            start_reg,
            count: $args.len(),
            dest: $dest,
        });
        Ok($dest)
    }};
}

/// Translate a function that is desugared into a dedicated fixed-argument instruction.
/// Evaluates each arg into its own register, then emits the instruction using a
/// caller-provided expression that can reference the allocated registers by index.
///
/// `$reg_names` is a comma-separated list of identifiers bound to allocated
/// registers for the corresponding arg indices.
///
/// Used by: ArrayElement, ArraySetElement, UnionTag, UnionExtract, UnionValue.
macro_rules! translate_fixed_insn {
    ($program:expr, $referenced_tables:expr, $resolver:expr, $args:expr, $dest:expr,
     [$($reg_name:ident <- $idx:expr),+], $insn_expr:expr) => {{
        $(
            let $reg_name = $program.alloc_register();
            translate_expr($program, $referenced_tables, &$args[$idx], $reg_name, $resolver)?;
        )+
        $program.emit_insn($insn_expr);
        Ok($dest)
    }};
}

#[inline]
/// For expression indexes, try to emit code that directly reads the value from the index
/// under the following conditions:
/// - The expression only references columns from a single table
/// - The referenced table has an index whose expression matches the given expression
///
/// If an expression index exactly matches the requested expression, we can
/// fetch the precomputed value from the index key instead of re-evaluating
/// the expression. That matters for:
/// - SELECT a/b FROM t with INDEX ON t(a/b) (avoid computing a/b for every row)
/// - ORDER BY a+b when the index already stores a+b (preserves ordering)
///
/// If an outer join can set the index cursor to a null row, the original
/// expression is computed for that row instead, as in SQLite: an expression
/// over NULL inputs does not always produce NULL.
///
/// We mut do this check early in translate_expr so downstream translation does
/// not build redundant bytecode.
pub(super) fn try_emit_expression_index_value(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    target_register: usize,
    resolver: &Resolver,
) -> Result<bool> {
    let Some(referenced_tables) = referenced_tables else {
        return Ok(false);
    };
    let Some((table, index, expression_position)) =
        selected_expression_index(expr, referenced_tables)
    else {
        return Ok(false);
    };
    // A table cursor override identifies a row from a separate table read, which
    // the index cursor is not positioned on, so compute the expression from that row.
    if program.has_table_cursor_override(table.internal_id) {
        return Ok(false);
    }
    if !table
        .expression_index_usages
        .iter()
        .any(|usage| exprs_are_equivalent(&usage.expr, expr))
    {
        return Ok(false);
    }
    let Some(index_cursor) =
        program.resolve_cursor_id_safe(&CursorKey::index(table.internal_id, index.clone()))
    else {
        return Ok(false);
    };
    if !referenced_tables.index_cursor_may_be_null_row(table.internal_id) {
        program.emit_column_or_rowid(index_cursor, expression_position, target_register);
        return Ok(true);
    }

    let compute_expression = program.allocate_label();
    let expression_done = program.allocate_label();
    program.emit_insn(Insn::IfNullRow {
        cursor_id: index_cursor,
        target_pc: compute_expression,
        dest: target_register,
    });
    program.emit_column_or_rowid(index_cursor, expression_position, target_register);
    program.emit_insn(Insn::Goto {
        target_pc: expression_done,
    });

    program.preassign_label_to_next_insn(compute_expression);
    let skipped_index_values = program.flags.skip_expression_index_values();
    program.flags.set_skip_expression_index_values(true);
    let result = translate_expr(
        program,
        Some(referenced_tables),
        expr,
        target_register,
        resolver,
    );
    program
        .flags
        .set_skip_expression_index_values(skipped_index_values);
    result?;
    program.preassign_label_to_next_insn(expression_done);
    Ok(true)
}

macro_rules! expect_arguments_min {
    (
        $args:expr,
        $expected_arguments:expr,
        $func:ident
    ) => {{
        let args = $args;
        let args = if !args.is_empty() {
            if args.len() < $expected_arguments {
                crate::bail_parse_error!(
                    "{} function with less than {} arguments",
                    $func.to_string(),
                    $expected_arguments
                );
            }
            args
        } else {
            crate::bail_parse_error!("{} function with no arguments", $func.to_string());
        };
        args
    }};
}

#[allow(unused_macros)]
macro_rules! expect_arguments_even {
    (
        $args:expr,
        $func:ident
    ) => {{
        let args = $args;
        if args.len() % 2 != 0 {
            crate::bail_parse_error!(
                "{} function requires an even number of arguments",
                $func.to_string()
            );
        };
        // The only function right now that requires an even number is `json_object` and it allows
        // to have no arguments, so thats why in this macro we do not bail with the `function with no arguments` error
        args
    }};
}
