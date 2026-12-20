use super::*;

#[derive(Debug, Clone, Copy)]
pub struct ConditionMetadata {
    pub(crate) jump_if_condition_is_true: bool,
    pub(crate) jump_target_when_true: BranchOffset,
    pub(crate) jump_target_when_false: BranchOffset,
    pub(crate) jump_target_when_null: BranchOffset,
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
    let ast::Expr::Between { not, .. } = between_expr else {
        unreachable!("translate_between_expr expects Expr::Between");
    };
    let (between_resolver, lower, upper) =
        between_comparison_exprs(program, referenced_tables, between_expr, resolver)?;

    let lower_reg = program.alloc_register();
    binary_expr_shared(
        program,
        referenced_tables,
        &lower,
        lower_reg,
        resolver,
        &between_resolver,
        BinaryEmitMode::Value,
    )?;
    let upper_reg = program.alloc_register();
    binary_expr_shared(
        program,
        referenced_tables,
        &upper,
        upper_reg,
        resolver,
        &between_resolver,
        BinaryEmitMode::Value,
    )?;

    program.emit_insn(if *not {
        Insn::Or {
            lhs: lower_reg,
            rhs: upper_reg,
            dest: target_register,
        }
    } else {
        Insn::And {
            lhs: lower_reg,
            rhs: upper_reg,
            dest: target_register,
        }
    });

    Ok(target_register)
}

/// Translates the left side of a BETWEEN once, and returns the two
/// comparisons that make up the BETWEEN together with the resolver that
/// holds the left-side registers. Both comparisons use that resolver for the
/// left side, so the left side does not run again.
pub(super) fn between_comparison_exprs<'a>(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    between_expr: &ast::Expr,
    resolver: &Resolver<'a>,
) -> Result<(Resolver<'a>, ast::Expr, ast::Expr)> {
    let ast::Expr::Between {
        lhs,
        not,
        start,
        end,
    } = between_expr
    else {
        unreachable!("between_comparison_exprs expects Expr::Between");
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

    let (lower_op, upper_op) = if *not {
        (ast::Operator::Less, ast::Operator::Greater)
    } else {
        (ast::Operator::GreaterEquals, ast::Operator::LessEquals)
    };
    // The dialect can cast the left side differently for each comparison.
    // Build each comparison with that cast; the left side still comes from
    // the registers above through `between_resolver`.
    let (lower_lhs, upper_lhs) = if resolver.schema().type_registry().is_empty() {
        (lhs.as_ref().clone(), lhs.as_ref().clone())
    } else {
        let context = ExprContext::new(referenced_tables, resolver);
        let env = context.type_env();
        let dialect = resolver.catalog.dialect.as_ref();
        let [lower_types, upper_types] =
            between_comparison_casts(lhs, start, end, *not, &env, dialect)?;
        (
            cast_expression(lhs.as_ref().clone(), lower_types[0].clone()),
            cast_expression(lhs.as_ref().clone(), upper_types[0].clone()),
        )
    };
    let lower = ast::Expr::Binary(Box::new(lower_lhs), lower_op, start.clone());
    let upper = ast::Expr::Binary(Box::new(upper_lhs), upper_op, end.clone());
    Ok((between_resolver, lower, upper))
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
