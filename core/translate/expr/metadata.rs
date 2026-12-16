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
) -> Result<usize> {
    let mut between_expr = between_expr.clone();
    let ast::Expr::Between {
        ref mut lhs,
        not,
        ref mut start,
        ref mut end,
    } = between_expr
    else {
        unreachable!("translate_between_expr expects Expr::Between");
    };

    let lhs_len = expr_vector_size(lhs)?;
    let lhs_reg = program.alloc_registers(lhs_len);
    translate_row_value(program, referenced_tables, lhs, lhs_len, lhs_reg, resolver)?;

    // Cache the left-side components so each comparison reuses the registers
    // above instead of evaluating the left side again. Bounds are translated
    // with the plain resolver: a bound that equals the left side is a
    // separate evaluation and must not reuse a cached register.
    let mut between_resolver = resolver.fork_with_expr_cache();
    between_resolver.enable_expr_to_reg_cache();
    for idx in 0..lhs_len {
        let component = row_value_component_expr(lhs, idx)?.into_owned();
        between_resolver.cache_expr_reg(std::borrow::Cow::Owned(component), lhs_reg + idx);
    }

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
    let lower_reg = emit_between_comparison(
        program,
        referenced_tables,
        lhs,
        start,
        &lower_op,
        lhs_len,
        &between_resolver,
        resolver,
    )?;
    let upper_reg = emit_between_comparison(
        program,
        referenced_tables,
        lhs,
        end,
        &upper_op,
        lhs_len,
        &between_resolver,
        resolver,
    )?;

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

    Ok(target_register)
}

/// Emits one side of a BETWEEN comparison (`lhs >= bound` or `lhs <= bound`,
/// flipped for NOT BETWEEN) into a fresh register. The left side is resolved
/// through `lhs_resolver`, whose cache holds the registers that
/// `translate_between_expr` filled with the left side's values; the bound is
/// resolved through `resolver`, so a bound equal to the left side is
/// evaluated again instead of reusing the cached register.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn emit_between_comparison(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    bound: &ast::Expr,
    op: &ast::Operator,
    lhs_len: usize,
    lhs_resolver: &Resolver,
    resolver: &Resolver,
) -> Result<usize> {
    // A custom type's operator (PostgreSQL types such as date and timestamp)
    // runs the whole comparison as a function call, as it does for a Binary
    // expression. Try it first, with the plain resolver, before decomposing.
    let comparison = ast::Expr::Binary(Box::new(lhs.clone()), *op, Box::new(bound.clone()));
    if let Some(result_reg) =
        emit_custom_type_operator(program, referenced_tables, &comparison, resolver)?
    {
        let target_register = program.alloc_register();
        if result_reg != target_register {
            program.emit_insn(Insn::Copy {
                src_reg: result_reg,
                dst_reg: target_register,
                extra_amount: 0,
            });
        }
        return Ok(target_register);
    }

    let target_register = program.alloc_register();
    let lhs_regs = program.alloc_registers(lhs_len);
    let bound_regs = program.alloc_registers(lhs_len);
    for idx in 0..lhs_len {
        let lhs_component = row_value_component_expr(lhs, idx)?;
        let bound_component = row_value_component_expr(bound, idx)?;
        let lhs_reg = resolve_compared_value(
            program,
            referenced_tables,
            &lhs_component,
            &bound_component,
            lhs_resolver,
        )?;
        if lhs_reg != lhs_regs + idx {
            program.emit_insn(Insn::Copy {
                src_reg: lhs_reg,
                dst_reg: lhs_regs + idx,
                extra_amount: 0,
            });
        }
        let bound_reg = resolve_compared_value(
            program,
            referenced_tables,
            &bound_component,
            &lhs_component,
            resolver,
        )?;
        if bound_reg != bound_regs + idx {
            program.emit_insn(Insn::Copy {
                src_reg: bound_reg,
                dst_reg: bound_regs + idx,
                extra_amount: 0,
            });
        }
    }
    if lhs_len == 1 {
        let lhs_component = row_value_component_expr(lhs, 0)?;
        let bound_component = row_value_component_expr(bound, 0)?;
        emit_binary_insn(
            program,
            op,
            lhs_regs,
            bound_regs,
            target_register,
            &lhs_component,
            &bound_component,
            referenced_tables,
            resolver,
        )?;
    } else {
        emit_binary_expr_row_valued(
            program,
            op,
            lhs_regs,
            bound_regs,
            lhs_len,
            target_register,
            lhs,
            bound,
            referenced_tables,
            resolver,
        )?;
    }
    Ok(target_register)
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
