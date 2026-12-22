//! Emits bytecode for [ast::Typed] nodes, which only a typed dialect's typer writes.
//!
//! The dialect provides the function that computes each value ([crate::dialect::funcs]). This
//! file only emits the code around the calls: moves, NULL tests, branches, and `AND`, `OR` and
//! `NOT` on booleans.

use super::*;
use crate::dialect::{CallSite, DialectArray, DialectCall, NodeOp, ScalarRequest};

/// Panics when `expr` is a node that the typer must replace, because only SQLite has code for it.
pub(crate) fn assert_no_untyped_nodes(expr: &ast::Expr) {
    match expr {
        // AND, OR and NOT have three-valued logic in every dialect.
        ast::Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
        | ast::Expr::Unary(UnaryOperator::Not, _) => {}
        // A NULL fills a missing value, such as for a column with no DEFAULT. NULL is stored the
        // same way in every type.
        ast::Expr::Literal(ast::Literal::Null) => {}
        ast::Expr::Binary(..)
        | ast::Expr::Unary(..)
        | ast::Expr::Between { .. }
        | ast::Expr::Case { .. }
        | ast::Expr::Cast { .. }
        | ast::Expr::Collate(..)
        | ast::Expr::FunctionCall { .. }
        | ast::Expr::FunctionCallStar { .. }
        | ast::Expr::InList { .. }
        | ast::Expr::Like { .. }
        | ast::Expr::Literal(_)
        | ast::Expr::Parameter(_)
        | ast::Expr::InTable { .. }
        | ast::Expr::MergedColumn(_)
        | ast::Expr::Parenthesized(_)
        | ast::Expr::Raise(..)
        | ast::Expr::Default
        // Name binding and the planner replace these before code generation.
        | ast::Expr::Id(_)
        | ast::Expr::Name(_)
        | ast::Expr::Qualified(..)
        | ast::Expr::DoublyQualified(..)
        | ast::Expr::Exists(_)
        | ast::Expr::InSelect { .. }
        | ast::Expr::Subquery(_)
        | ast::Expr::Unresolved(_) => {
            panic_sqlite_rule_on_typed_node("code generation rules", expr.into())
        }
        ast::Expr::Typed(_)
        | ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Register { .. }
        | ast::Expr::SubqueryResult { .. }
        | ast::Expr::AggregateOfEnclosingQuery { .. }
        | ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_) => {}
    }
}

/// Emits the bytecode of a typed node into `target_register`.
pub(super) fn translate_typed_node(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    typed: &ast::Typed,
    target_register: usize,
    resolver: &Resolver,
) -> Result<usize> {
    let typer = resolver.catalog.typer();
    let boolean = typer.boolean_type();
    match typed {
        ast::Typed::InlinableCall { .. } => unreachable!(
            "stage 2 of the bind puts the body of an SQL function in place of its call"
        ),
        ast::Typed::Const { value, .. } => emit_datum(program, value, target_register)?,
        ast::Typed::Param { parameter, .. } => {
            emit_parameter(program, parameter, target_register)?;
        }
        ast::Typed::ExecParam { register, .. } => {
            program.emit_insn(Insn::Copy {
                src_reg: *register,
                dst_reg: target_register,
                extra_amount: 0,
            });
        }
        ast::Typed::Func { function, args, .. }
            if typer.function_info(*function).sequence.is_some() =>
        {
            translate_sequence_call(
                program,
                referenced_tables,
                *function,
                args,
                target_register,
                resolver,
            )?;
        }
        ast::Typed::Func {
            function,
            args,
            input_collation,
            ..
        }
        | ast::Typed::Op {
            function,
            args,
            input_collation,
            ..
        } => {
            let start_reg = translate_arguments(program, referenced_tables, args.iter(), resolver)?;
            let call = function_call(
                *function,
                argument_types(args.iter(), referenced_tables, resolver)?,
                typed.value_type(boolean),
                *input_collation,
                resolver,
            )?;
            emit_call(program, call, start_reg, target_register);
        }
        ast::Typed::DistinctFrom {
            function,
            left,
            right,
            input_collation,
            ..
        } => {
            // Two NULLs are not distinct, and a NULL and a value are: `NULL IS DISTINCT FROM 1`.
            let operands = [left, right];
            let start_reg =
                translate_arguments(program, referenced_tables, operands.into_iter(), resolver)?;
            let call = function_call(
                *function,
                argument_types(operands.into_iter(), referenced_tables, resolver)?,
                result_of(*function, resolver),
                *input_collation,
                resolver,
            )?;
            let left_is_null = program.allocate_label();
            let done = program.allocate_label();
            program.emit_int(1, target_register);
            program.emit_insn(Insn::IsNull {
                reg: start_reg,
                target_pc: left_is_null,
            });
            program.emit_insn(Insn::IsNull {
                reg: start_reg + 1,
                target_pc: done,
            });
            let equal_reg = program.alloc_register();
            emit_call(program, call, start_reg, equal_reg);
            program.emit_insn(Insn::Not {
                reg: equal_reg,
                dest: target_register,
            });
            program.emit_insn(Insn::Goto { target_pc: done });
            program.preassign_label_to_next_insn(left_is_null);
            program.emit_insn(Insn::NotNull {
                reg: start_reg + 1,
                target_pc: done,
            });
            program.emit_int(0, target_register);
            program.preassign_label_to_next_insn(done);
        }
        ast::Typed::NullIf {
            function,
            left,
            right,
            input_collation,
            ..
        } => {
            let operands = [left, right];
            let start_reg =
                translate_arguments(program, referenced_tables, operands.into_iter(), resolver)?;
            let call = function_call(
                *function,
                argument_types(operands.into_iter(), referenced_tables, resolver)?,
                result_of(*function, resolver),
                *input_collation,
                resolver,
            )?;
            let done = program.allocate_label();
            program.emit_insn(Insn::Copy {
                src_reg: start_reg,
                dst_reg: target_register,
                extra_amount: 0,
            });
            program.emit_insn(Insn::IsNull {
                reg: start_reg,
                target_pc: done,
            });
            program.emit_insn(Insn::IsNull {
                reg: start_reg + 1,
                target_pc: done,
            });
            let equal_reg = program.alloc_register();
            emit_call(program, call, start_reg, equal_reg);
            program.emit_insn(Insn::IfNot {
                reg: equal_reg,
                target_pc: done,
                jump_if_null: true,
            });
            program.emit_null(target_register, None);
            program.preassign_label_to_next_insn(done);
        }
        ast::Typed::ScalarArrayOp {
            function,
            any,
            scalar,
            array,
            input_collation,
            ..
        } => translate_scalar_array_op(
            program,
            referenced_tables,
            *function,
            *any,
            scalar,
            array,
            *input_collation,
            target_register,
            resolver,
        )?,
        // Binary-compatible types whose stored forms differ: the dialect converts the value.
        ast::Typed::Relabel { arg, ty, .. } if typer.relabel_changes_stored_form(ty.id) => {
            translate_node_call(
                program,
                referenced_tables,
                NodeOp::Relabel { ty: ty.id },
                std::iter::once(arg),
                typed.value_type(boolean),
                target_register,
                resolver,
            )?
        }
        // The same stored value with another type or collation.
        ast::Typed::Relabel { arg, .. } | ast::Typed::Collate { arg, .. } => {
            translate_expr(program, referenced_tables, arg, target_register, resolver)?;
        }
        ast::Typed::CoerceViaIo {
            arg,
            source,
            ty,
            collation: _collation,
            format: _,
        } => {
            let io = typer.io_coercion(*source, *ty);
            let plain = |id: ast::TypeId| ast::ValueType {
                ty: ast::DialectType::plain(id),
                collation: ast::CollationId::NONE,
            };
            let source_reg = program.alloc_register();
            translate_expr(program, referenced_tables, arg, source_reg, resolver)?;
            // The output function skips NULL. A non-strict input function also runs on NULL.
            let input_regs = program.alloc_registers(1 + io.input_arguments.len());
            // Neither function gets a collation.
            let no_collation = ast::CollationId::NONE;
            let output = function_call(
                io.output,
                vec![plain(*source)],
                io.text,
                no_collation,
                resolver,
            )?;
            let no_text = program.allocate_label();
            program.emit_null(input_regs, None);
            program.emit_insn(Insn::IsNull {
                reg: source_reg,
                target_pc: no_text,
            });
            emit_call(program, output, source_reg, input_regs);
            program.preassign_label_to_next_insn(no_text);
            let mut input_types = vec![io.text];
            for (index, (value, ty)) in io.input_arguments.iter().enumerate() {
                emit_datum(program, value, input_regs + 1 + index)?;
                input_types.push(*ty);
            }
            let input = function_call(io.input, input_types, plain(*ty), no_collation, resolver)?;
            emit_call(program, input, input_regs, target_register);
        }
        ast::Typed::ArrayCoerce { arg, element, .. } => {
            // `element` runs for each element of the source, also for a NULL element.
            let source = value_type(arg, referenced_tables, resolver)?;
            let array = Arc::new(DialectArray {
                site: CallSite {
                    function: None,
                    arguments: vec![source],
                    result: typed.value_type(boolean),
                    input_collation: ast::CollationId::NONE,
                },
                ops: typer.array_ops(source)?,
            });
            let source_reg = program.alloc_register();
            translate_expr(program, referenced_tables, arg, source_reg, resolver)?;
            let loop_reg = program.alloc_register();
            let element_reg = program.alloc_register();
            let converted_reg = program.alloc_register();
            let done = program.allocate_label();
            let next = program.allocate_label();
            let close = program.allocate_label();
            program.emit_null(target_register, None);
            program.emit_insn(Insn::IsNull {
                reg: source_reg,
                target_pc: done,
            });
            program.emit_insn(Insn::DialectArrayOpen {
                array: array.clone(),
                array_reg: source_reg,
                loop_reg,
            });
            program.preassign_label_to_next_insn(next);
            program.emit_insn(Insn::DialectArrayNext {
                loop_reg,
                dest: element_reg,
                target_pc_when_done: close,
            });
            with_case_test(program, Some(element_reg), |program| {
                translate_expr_no_constant_opt(
                    program,
                    referenced_tables,
                    element,
                    converted_reg,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )
            })?;
            program.emit_insn(Insn::DialectArrayPush {
                loop_reg,
                value_reg: converted_reg,
            });
            program.emit_insn(Insn::Goto { target_pc: next });
            program.preassign_label_to_next_insn(close);
            program.emit_insn(Insn::DialectArrayClose {
                array,
                loop_reg,
                source_reg,
                dest: target_register,
            });
            program.preassign_label_to_next_insn(done);
        }
        ast::Typed::Case {
            arg,
            whens,
            default,
            ..
        } => {
            // `arg` is computed once, and each condition reads it as a CaseTest.
            let arg_reg = match arg {
                Some(arg) => {
                    let reg = program.alloc_register();
                    translate_expr(program, referenced_tables, arg, reg, resolver)?;
                    Some(reg)
                }
                None => None,
            };
            let condition_reg = program.alloc_register();
            let done = program.allocate_label();
            for (condition, result) in whens {
                let next = program.allocate_label();
                // A condition runs only when the ones before it are not true,
                // so its constants are not hoisted to run once before the loop.
                with_case_test(program, arg_reg, |program| {
                    translate_expr_no_constant_opt(
                        program,
                        referenced_tables,
                        condition,
                        condition_reg,
                        resolver,
                        NoConstantOptReason::RegisterReuse,
                    )
                })?;
                program.emit_insn(Insn::IfNot {
                    reg: condition_reg,
                    target_pc: next,
                    jump_if_null: true,
                });
                translate_expr_no_constant_opt(
                    program,
                    referenced_tables,
                    result,
                    target_register,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                program.emit_insn(Insn::Goto { target_pc: done });
                program.preassign_label_to_next_insn(next);
            }
            match default {
                Some(default) => {
                    translate_expr_no_constant_opt(
                        program,
                        referenced_tables,
                        default,
                        target_register,
                        resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                }
                None => program.emit_null(target_register, None),
            }
            program.preassign_label_to_next_insn(done);
        }
        ast::Typed::CoerceToDomain { arg, ty, .. } => {
            translate_expr(program, referenced_tables, arg, target_register, resolver)?;
            translate_domain_checks(
                program,
                *ty,
                value_type(arg, referenced_tables, resolver)?,
                target_register,
                resolver,
            )?;
        }
        ast::Typed::CoerceToDomainValue { .. } => {
            let &(_, src_reg) = program.open_domains.last().expect(
                "a CoerceToDomainValue node is in a check of a domain, which supplies its value",
            );
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: target_register,
                extra_amount: 0,
            });
        }
        ast::Typed::CaseTest { .. } => {
            let src_reg = program.case_test_register.expect(
                "a CaseTest node is in a CASE or in an array cast, which supplies its value",
            );
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: target_register,
                extra_amount: 0,
            });
        }
        ast::Typed::Array {
            ty,
            element,
            elements,
            multidims,
            ..
        } => {
            let node = NodeOp::Array {
                ty: *ty,
                element: *element,
                multidims: *multidims,
            };
            translate_node_call(
                program,
                referenced_tables,
                node,
                elements.iter(),
                typed.value_type(boolean),
                target_register,
                resolver,
            )?;
        }
        ast::Typed::SubscriptingRef {
            container,
            container_type,
            element,
            upper,
            lower,
            ..
        } => {
            let given = |bounds: &[Option<ast::Expr>]| bounds.iter().map(Option::is_some).collect();
            let node = NodeOp::Subscript {
                container: *container_type,
                element: *element,
                upper: given(upper),
                lower: given(lower),
            };
            let args = std::iter::once(container)
                .chain(upper.iter().flatten())
                .chain(lower.iter().flatten());
            translate_node_call(
                program,
                referenced_tables,
                node,
                args,
                typed.value_type(boolean),
                target_register,
                resolver,
            )?;
        }
        ast::Typed::ArraySubLink { subquery, .. } => {
            translate_expr(
                program,
                referenced_tables,
                subquery,
                target_register,
                resolver,
            )?;
        }
        ast::Typed::Row { args, ty, .. } => translate_node_call(
            program,
            referenced_tables,
            NodeOp::Row { ty: *ty },
            args.iter(),
            typed.value_type(boolean),
            target_register,
            resolver,
        )?,
        ast::Typed::RowNullTest { arg, is_null } => translate_node_call(
            program,
            referenced_tables,
            NodeOp::RowNullTest { is_null: *is_null },
            std::iter::once(arg),
            typed.value_type(boolean),
            target_register,
            resolver,
        )?,
        ast::Typed::SqlValueFunction { function, ty } => translate_node_call(
            program,
            referenced_tables,
            NodeOp::SqlValue {
                function: *function,
                ty: *ty,
            },
            std::iter::empty(),
            typed.value_type(boolean),
            target_register,
            resolver,
        )?,
        ast::Typed::Coalesce { args, .. } => {
            // An argument runs only when the ones before it are NULL.
            let done = program.allocate_label();
            for (index, arg) in args.iter().enumerate() {
                translate_expr_no_constant_opt(
                    program,
                    referenced_tables,
                    arg,
                    target_register,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                if index + 1 < args.len() {
                    program.emit_insn(Insn::NotNull {
                        reg: target_register,
                        target_pc: done,
                    });
                }
            }
            program.preassign_label_to_next_insn(done);
        }
        ast::Typed::MinMax {
            greatest,
            ty,
            compare,
            args,
            collation,
            input_collation,
        } => {
            // GREATEST and LEAST skip NULLs and compare with the type's comparison function.
            let value = ast::ValueType {
                ty: ast::DialectType::plain(*ty),
                collation: *collation,
            };
            // The call has the function's result type, not the node's type, because a dialect can
            // store the two differently.
            let call = function_call(
                *compare,
                vec![value, value],
                result_of(*compare, resolver),
                *input_collation,
                resolver,
            )?;
            let args_reg = translate_arguments(program, referenced_tables, args.iter(), resolver)?;
            let pair_reg = program.alloc_registers(2);
            let order_reg = program.alloc_register();
            program.emit_null(target_register, None);
            for index in 0..args.len() {
                let arg_reg = args_reg + index;
                let take = program.allocate_label();
                let next = program.allocate_label();
                program.emit_insn(Insn::IsNull {
                    reg: arg_reg,
                    target_pc: next,
                });
                program.emit_insn(Insn::IsNull {
                    reg: target_register,
                    target_pc: take,
                });
                program.emit_insn(Insn::Copy {
                    src_reg: target_register,
                    dst_reg: pair_reg,
                    extra_amount: 0,
                });
                program.emit_insn(Insn::Copy {
                    src_reg: arg_reg,
                    dst_reg: pair_reg + 1,
                    extra_amount: 0,
                });
                emit_call(program, call.clone(), pair_reg, order_reg);
                // The best value so far is the left operand.
                if *greatest {
                    program.emit_insn(Insn::IfNeg {
                        reg: order_reg,
                        target_pc: take,
                    });
                } else {
                    program.emit_insn(Insn::IfPos {
                        reg: order_reg,
                        target_pc: take,
                        decrement_by: 0,
                    });
                }
                program.emit_insn(Insn::Goto { target_pc: next });
                program.preassign_label_to_next_insn(take);
                program.emit_insn(Insn::Copy {
                    src_reg: arg_reg,
                    dst_reg: target_register,
                    extra_amount: 0,
                });
                program.preassign_label_to_next_insn(next);
            }
        }
        ast::Typed::BooleanTest { arg, test } => {
            let reg = program.alloc_register();
            translate_expr(program, referenced_tables, arg, reg, resolver)?;
            // (the value for NULL, whether to invert a value that is not NULL)
            let (null_value, invert) = match test {
                ast::BooleanTest::IsTrue => (false, false),
                ast::BooleanTest::IsNotTrue => (true, true),
                ast::BooleanTest::IsFalse => (false, true),
                ast::BooleanTest::IsNotFalse => (true, false),
                ast::BooleanTest::IsUnknown | ast::BooleanTest::IsNotUnknown => {
                    let done = program.allocate_label();
                    program.emit_int(1, target_register);
                    program.emit_insn(if *test == ast::BooleanTest::IsUnknown {
                        Insn::IsNull {
                            reg,
                            target_pc: done,
                        }
                    } else {
                        Insn::NotNull {
                            reg,
                            target_pc: done,
                        }
                    });
                    program.emit_int(0, target_register);
                    program.preassign_label_to_next_insn(done);
                    return Ok(target_register);
                }
            };
            program.emit_insn(Insn::IsTrue {
                reg,
                dest: target_register,
                null_value,
                invert,
            });
        }
        ast::Typed::Aggregate { levels_up, .. } => {
            // A query keeps the aggregate's value in a register. With no such query the
            // aggregate is misplaced, such as an aggregate in WHERE.
            let Some(src_reg) = resolver.resolve_aggregate_of_query_reg(expr, *levels_up) else {
                crate::bail_error!(
                    MisusedAggregate,
                    "aggregate functions are not allowed in this clause"
                );
            };
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: target_register,
                extra_amount: 0,
            });
        }
    }
    Ok(target_register)
}

/// Emits `scalar op ANY (array)` or `scalar op ALL (array)` with PostgreSQL's NULL rules.
/// Example: `NULL = ANY ('{}'::int[])` is false, and `1 = ANY ('{NULL}'::int[])` is NULL.
#[expect(clippy::too_many_arguments)]
fn translate_scalar_array_op(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    function: ast::FunctionId,
    any: bool,
    scalar: &ast::Expr,
    array: &ast::Expr,
    input_collation: ast::CollationId,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    let typer = resolver.catalog.typer();
    let scalar_type = value_type(scalar, referenced_tables, resolver)?;
    let array_type = value_type(array, referenced_tables, resolver)?;
    let strict = typer.function_info(function).strict;
    let array_code = typer.array_ops(array_type)?;
    let call = function_call(
        function,
        vec![scalar_type, array_code.element()],
        result_of(function, resolver),
        input_collation,
        resolver,
    )?;
    let array_code = Arc::new(DialectArray {
        site: CallSite {
            function: None,
            arguments: vec![array_type],
            result: array_type,
            input_collation: ast::CollationId::NONE,
        },
        ops: array_code,
    });

    let operands_reg = program.alloc_registers(2);
    let element_reg = operands_reg + 1;
    let array_reg = program.alloc_register();
    let loop_reg = program.alloc_register();
    let null_seen_reg = program.alloc_register();
    let test_reg = program.alloc_register();
    translate_expr(program, referenced_tables, scalar, operands_reg, resolver)?;
    translate_expr(program, referenced_tables, array, array_reg, resolver)?;

    let done = program.allocate_label();
    let test = program.allocate_label();
    let mark_null = program.allocate_label();
    let next = program.allocate_label();
    let decided = program.allocate_label();
    let finish = program.allocate_label();
    let null_result = program.allocate_label();
    program.emit_null(target_register, None);
    program.emit_insn(Insn::IsNull {
        reg: array_reg,
        target_pc: done,
    });
    program.emit_insn(Insn::DialectArrayOpen {
        array: array_code,
        array_reg,
        loop_reg,
    });
    program.emit_int(0, null_seen_reg);
    program.emit_int(i64::from(!any), target_register);
    // An empty array keeps the result that the line before set.
    program.emit_insn(Insn::DialectArrayNext {
        loop_reg,
        dest: element_reg,
        target_pc_when_done: done,
    });
    if strict {
        program.emit_insn(Insn::IsNull {
            reg: operands_reg,
            target_pc: null_result,
        });
    }
    program.preassign_label_to_next_insn(test);
    if strict {
        program.emit_insn(Insn::IsNull {
            reg: element_reg,
            target_pc: mark_null,
        });
    }
    emit_call(program, call, operands_reg, test_reg);
    program.emit_insn(Insn::IsNull {
        reg: test_reg,
        target_pc: mark_null,
    });
    program.emit_insn(if any {
        Insn::If {
            reg: test_reg,
            target_pc: decided,
            jump_if_null: false,
        }
    } else {
        Insn::IfNot {
            reg: test_reg,
            target_pc: decided,
            jump_if_null: false,
        }
    });
    program.emit_insn(Insn::Goto { target_pc: next });
    program.preassign_label_to_next_insn(mark_null);
    program.emit_int(1, null_seen_reg);
    program.preassign_label_to_next_insn(next);
    program.emit_insn(Insn::DialectArrayNext {
        loop_reg,
        dest: element_reg,
        target_pc_when_done: finish,
    });
    program.emit_insn(Insn::Goto { target_pc: test });
    program.preassign_label_to_next_insn(decided);
    program.emit_int(i64::from(any), target_register);
    program.emit_insn(Insn::Goto { target_pc: done });
    program.preassign_label_to_next_insn(finish);
    program.emit_insn(Insn::IfNot {
        reg: null_seen_reg,
        target_pc: done,
        jump_if_null: false,
    });
    program.preassign_label_to_next_insn(null_result);
    program.emit_null(target_register, None);
    program.preassign_label_to_next_insn(done);
    Ok(())
}

/// `lhs AND rhs` or `lhs OR rhs` as a value, with SQL three-valued logic. The right
/// operand is skipped when the left decides the result: `false AND x` is false, and
/// `true OR x` is true.
pub(super) fn translate_and_or(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    is_and: bool,
    rhs: &ast::Expr,
    target_register: usize,
    resolver: &Resolver,
) -> Result<usize> {
    let lhs_reg = program.alloc_register();
    let rhs_reg = program.alloc_register();
    let done = program.allocate_label();
    // PostgreSQL computes constants when it plans the statement, so a constant in `rhs` that
    // fails, such as `1 / 0`, fails the statement even when `lhs` decides. It drops `rhs` when
    // `lhs` is a constant that decides, as in `1 = 2 AND 1 / 0 = 1`.
    let outer_operands = program.operands_with_constants_computed.len();
    if !resolver
        .catalog
        .dialect
        .evaluates_failing_constants_when_reached()
        && !lhs.is_constant(resolver)
        && !program
            .operands_with_constants_computed
            .contains(&operand_address(rhs))
    {
        emit_constant_parts(program, referenced_tables, rhs, resolver)?;
    }
    translate_expr(program, referenced_tables, lhs, lhs_reg, resolver)?;
    // The result when `lhs` decides it.
    program.emit_int(i64::from(!is_and), target_register);
    program.emit_insn(if is_and {
        Insn::IfNot {
            reg: lhs_reg,
            target_pc: done,
            jump_if_null: false,
        }
    } else {
        Insn::If {
            reg: lhs_reg,
            target_pc: done,
            jump_if_null: false,
        }
    });
    translate_expr(program, referenced_tables, rhs, rhs_reg, resolver)?;
    program
        .operands_with_constants_computed
        .truncate(outer_operands);
    program.emit_insn(if is_and {
        Insn::And {
            lhs: lhs_reg,
            rhs: rhs_reg,
            dest: target_register,
        }
    } else {
        Insn::Or {
            lhs: lhs_reg,
            rhs: rhs_reg,
            dest: target_register,
        }
    });
    program.preassign_label_to_next_insn(done);
    Ok(target_register)
}

/// Computes the constants in `expr` that PostgreSQL computes when it plans the statement, and
/// drops the values. In `b = 1 / 0`, this is `1 / 0`.
/// Of a CASE or COALESCE, it reads only the [operands_that_always_run].
// FIXME(pg-const-fold): hand-codes that eval_const_expressions computes a constant even where the
// row does not need it. A constant folder in the planner replaces this, and also finds the
// constants that this skips: `CASE WHEN a THEN 1 / 0 END` fails in PostgreSQL.
#[inline(never)]
fn emit_constant_parts(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    resolver: &Resolver,
) -> Result<()> {
    walk_expr(expr, &mut |part| {
        if decided_and_or(part, resolver)?.is_some() {
            return Ok(WalkControl::SkipChildren);
        }
        if part.is_constant(resolver) {
            if is_constant_call(part) {
                let reg = program.alloc_register();
                translate_expr(program, referenced_tables, part, reg, resolver)?;
            }
            return Ok(WalkControl::SkipChildren);
        }
        match part {
            ast::Expr::Binary(_, ast::Operator::And | ast::Operator::Or, rhs) => {
                program
                    .operands_with_constants_computed
                    .push(operand_address(rhs));
                Ok(WalkControl::Continue)
            }
            ast::Expr::Typed(typed)
                if matches!(
                    typed.as_ref(),
                    ast::Typed::Case { .. } | ast::Typed::Coalesce { .. }
                ) =>
            {
                for operand in operands_that_always_run(typed, resolver)? {
                    emit_constant_parts(program, referenced_tables, operand, resolver)?;
                }
                Ok(WalkControl::SkipChildren)
            }
            _ => Ok(WalkControl::Continue),
        }
    })?;
    Ok(())
}

/// The operands of a CASE or COALESCE that run for every row, whatever the row holds:
/// - `CASE x WHEN y THEN ..` always compares `x` with `y`, and `coalesce(x, y)` computes `x`.
/// - After a written FALSE condition or NULL argument, the next one always runs too, and so does
///   the result of a written TRUE condition.
///
/// PostgreSQL may drop any other operand. In `coalesce(b = 0 OR true, 1 / 0 = 1)`, the first
/// argument is always true, so `1 / 0` does not fail.
fn operands_that_always_run<'a>(
    typed: &'a ast::Typed,
    resolver: &Resolver,
) -> Result<Vec<&'a ast::Expr>> {
    let is_null = |expr: &ast::Expr| {
        matches!(expr, ast::Expr::Typed(typed)
            if matches!(typed.as_ref(), ast::Typed::Const { value, .. } if value.is_null()))
    };
    let mut operands = Vec::new();
    match typed {
        ast::Typed::Case {
            arg: Some(arg),
            whens,
            ..
        } => operands.extend([arg, &whens[0].0]),
        ast::Typed::Case {
            arg: None,
            whens,
            default,
            ..
        } => {
            for (condition, result) in whens {
                operands.push(condition);
                match known_boolean(condition, resolver)? {
                    Some(true) => {
                        operands.push(result);
                        return Ok(operands);
                    }
                    Some(false) => {}
                    None if is_null(condition) => {}
                    None => return Ok(operands),
                }
            }
            operands.extend(default);
        }
        ast::Typed::Coalesce { args, .. } => {
            let nulls = args.iter().take_while(|arg| is_null(arg)).count();
            operands.extend(args.iter().take(nulls + 1));
        }
        _ => unreachable!("only a CASE or COALESCE has operands that may not run"),
    }
    Ok(operands)
}

/// The value of an AND or OR of typed operands that a written TRUE or FALSE decides, so that no
/// operand has to run. As in PostgreSQL's simplify_and_arguments and simplify_or_arguments:
/// - `x AND false` is false, and `x OR true` is true. `x` does not run.
/// - The operands are read from the left, so a constant call before the TRUE or FALSE runs:
///   `1 / 0 = 1 OR true` fails, and `true OR 1 / 0 = 1` is true.
// FIXME(pg-const-fold): sees only a written TRUE or FALSE. PostgreSQL computes `1 = 2` first, so
// `a AND 1 = 2 AND 1 / 0 = 1` is false there. A constant folder in the planner replaces this.
pub(super) fn decided_and_or(expr: &ast::Expr, resolver: &Resolver) -> Result<Option<bool>> {
    let ast::Expr::Binary(lhs, operator @ (ast::Operator::And | ast::Operator::Or), rhs) = expr
    else {
        return Ok(None);
    };
    let decides = *operator == ast::Operator::Or;
    let left = known_boolean(lhs, resolver)?;
    if left == Some(decides) {
        return Ok(left);
    }
    let right = known_boolean(rhs, resolver)?;
    if left.is_some() || (right == Some(decides) && !contains_constant_call(lhs, resolver)?) {
        return Ok(right);
    }
    Ok(None)
}

/// The value of a written TRUE or FALSE, or of a NOT, AND or OR that one decides.
fn known_boolean(expr: &ast::Expr, resolver: &Resolver) -> Result<Option<bool>> {
    match expr {
        ast::Expr::Typed(typed) => Ok(match typed.as_ref() {
            ast::Typed::Const {
                value: ast::Datum::Integer(value),
                ..
            } => Some(*value != 0),
            _ => None,
        }),
        ast::Expr::Unary(UnaryOperator::Not, arg) => {
            Ok(known_boolean(arg, resolver)?.map(|value| !value))
        }
        _ => decided_and_or(expr, resolver),
    }
}

/// Whether `expr` has a constant that calls a function, such as `1 / 0`.
fn contains_constant_call(expr: &ast::Expr, resolver: &Resolver) -> Result<bool> {
    let mut found = false;
    walk_expr(expr, &mut |part| {
        found = found || (part.is_constant(resolver) && is_constant_call(part));
        Ok(if found {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    })?;
    Ok(found)
}

fn operand_address(operand: &ast::Expr) -> usize {
    std::ptr::from_ref(operand).addr()
}

/// Whether the constant `expr` calls a function, so that it can fail. A literal and a parameter
/// do not.
fn is_constant_call(expr: &ast::Expr) -> bool {
    !matches!(expr, ast::Expr::Typed(typed)
        if matches!(typed.as_ref(), ast::Typed::Const { .. } | ast::Typed::Param { .. }))
}

/// Emits a LIMIT or OFFSET count into `target_register`: a non-negative integer or NULL.
/// The dialect's check rejects a bad count: PostgreSQL fails `LIMIT -1` with 2201W.
pub(crate) fn translate_row_count(
    program: &mut ProgramBuilder,
    count: &ast::Expr,
    clause: &'static str,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    translate_node_call(
        program,
        None,
        NodeOp::LimitOffsetCheck { clause },
        std::iter::once(count),
        value_type(count, None, resolver)?,
        target_register,
        resolver,
    )
}

/// Emits a call of the dialect's function for `node`, an operation such as `ARRAY[1, 2]`.
fn translate_node_call<'a>(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    node: NodeOp,
    args: impl Iterator<Item = &'a ast::Expr> + Clone,
    result: ast::ValueType,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    let call = Arc::new(DialectCall {
        site: CallSite {
            function: None,
            arguments: argument_types(args.clone(), referenced_tables, resolver)?,
            result,
            input_collation: ast::CollationId::NONE,
        },
        func: resolver
            .catalog
            .typer()
            .scalar_func(ScalarRequest::Node(node))?,
        // The node's function handles NULL arguments itself.
        strict: false,
    });
    let start_reg = translate_arguments(program, referenced_tables, args, resolver)?;
    emit_call(program, call, start_reg, target_register);
    Ok(())
}

/// Emits the NOT NULL and CHECK tests of `domain` on the value in `value_reg`. The checks are
/// bound at prepare time, so they read the catalog as it is then.
fn translate_domain_checks(
    program: &mut ProgramBuilder,
    domain: ast::TypeId,
    value: ast::ValueType,
    value_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if program.open_domains.iter().any(|(open, _)| *open == domain) {
        // FIXME(pg-fmgr-sql): a domain check that converts to its own domain makes the
        // inliner recurse at compile time. PostgreSQL fails with 54001 at run time.
        return Err(LimboError::NotSupported(
            "a check of a domain that converts a value to the same domain is not supported"
                .to_string(),
        ));
    }
    let constraints = resolver.catalog.typer().domain_constraints(domain)?;
    let boolean = ast::ValueType {
        ty: ast::DialectType::plain(resolver.catalog.typer().boolean_type()),
        collation: ast::CollationId::NONE,
    };
    if constraints.not_null {
        emit_domain_test(
            program,
            NodeOp::DomainNotNull { domain },
            value,
            value_reg,
            resolver,
        )?;
    }
    program.open_domains.push((domain, value_reg));
    let checked = constraints.checks.into_iter().try_for_each(|check| {
        let mut condition = check.expr;
        crate::translate::expr::bind_domain_check(&mut condition, true, resolver)?;
        let result_reg = program.alloc_register();
        translate_expr_no_constant_opt(
            program,
            None,
            &condition,
            result_reg,
            resolver,
            NoConstantOptReason::RegisterReuse,
        )?;
        emit_domain_test(
            program,
            NodeOp::DomainCheck {
                domain,
                constraint: check.name,
            },
            boolean,
            result_reg,
            resolver,
        )
    });
    program.open_domains.pop();
    checked
}

/// Emits a call of a domain constraint test on the value in `arg_reg`. The result is not read.
fn emit_domain_test(
    program: &mut ProgramBuilder,
    node: NodeOp,
    arg: ast::ValueType,
    arg_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let call = Arc::new(DialectCall {
        site: CallSite {
            function: None,
            arguments: vec![arg],
            result: arg,
            input_collation: ast::CollationId::NONE,
        },
        func: resolver
            .catalog
            .typer()
            .scalar_func(ScalarRequest::Node(node))?,
        strict: false,
    });
    let unused_reg = program.alloc_register();
    emit_call(program, call, arg_reg, unused_reg);
    Ok(())
}

/// Emits a call of a sequence function that core runs itself, such as `nextval('s')`.
fn translate_sequence_call(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    function: ast::FunctionId,
    args: &[ast::Expr],
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    let typer = resolver.catalog.typer();
    let code = typer
        .function_info(function)
        .sequence
        .expect("the caller checked that the function is a function of a sequence");
    let [sequence, values @ ..] = args else {
        unreachable!("a function of a sequence names the sequence in its first argument")
    };
    let constant = match sequence {
        ast::Expr::Typed(typed) => match typed.as_ref() {
            ast::Typed::Const { value, .. } => Some(value),
            _ => None,
        },
        _ => None,
    };
    let Some(value) = constant else {
        // FIXME(pg-sequence-functions): PostgreSQL finds the sequence at run time. Core must know
        // it at prepare time. Finding it at run time would replace this refusal.
        return Err(LimboError::NotSupported(
            "a call of a sequence function whose sequence is not a constant is not supported"
                .to_string(),
        ));
    };
    // The functions are strict.
    if matches!(value, ast::Datum::Null) {
        program.emit_null(target_register, None);
        return Ok(());
    }
    // FIXME(pg-sequence-rollback): a rollback of an exclusive transaction undoes nextval and
    // setval, and PostgreSQL never does. An inner concurrent transaction would fix it (E-132).
    let (namespace, name) = typer.sequence_of(value)?;
    let func = match code {
        crate::dialect::SequenceFunction::NextVal => ScalarFunc::NextVal,
        crate::dialect::SequenceFunction::SetVal => ScalarFunc::SetVal,
    };
    crate::translate::roles::check_sequence_change(
        resolver,
        namespace,
        &name,
        func == ScalarFunc::NextVal,
    )?;
    let written = name.clone();
    let sequence = SequenceTarget::find(resolver, namespace, name, &written)?;

    // The setval handler reads the sequence name from the first register.
    let start_reg = program.alloc_registers(args.len());
    program.emit_insn(Insn::String8 {
        value: resolver.runtime_sequence_name(namespace, &written),
        dest: start_reg,
    });
    let null_label = (!values.is_empty()).then(|| program.allocate_label());
    for (index, value) in values.iter().enumerate() {
        let reg = start_reg + 1 + index;
        translate_expr(program, referenced_tables, value, reg, resolver)?;
        program.emit_insn(Insn::IsNull {
            reg,
            target_pc: null_label.expect("a call with values has the label"),
        });
    }
    let func_ctx = FuncCtx {
        func: Func::Scalar(func),
        arg_count: crate::vdbe::insn::to_u32(args.len()),
        collation: CollationSeq::BINARY,
        pure_call: None,
    };
    emit_sequence_function(
        program,
        resolver,
        &sequence,
        func_ctx,
        start_reg,
        true,
        target_register,
    )?;
    let Some(null_label) = null_label else {
        return Ok(());
    };
    let end_label = program.allocate_label();
    program.emit_insn(Insn::Goto {
        target_pc: end_label,
    });
    program.preassign_label_to_next_insn(null_label);
    program.emit_null(target_register, None);
    program.preassign_label_to_next_insn(end_label);
    Ok(())
}

/// Runs `emit` with `register` as the register that [ast::Typed::CaseTest] reads.
pub(crate) fn with_case_test<T>(
    program: &mut ProgramBuilder,
    register: Option<usize>,
    emit: impl FnOnce(&mut ProgramBuilder) -> Result<T>,
) -> Result<T> {
    let outer = std::mem::replace(&mut program.case_test_register, register);
    let result = emit(program);
    program.case_test_register = outer;
    result
}

/// Labels where the probe of [emit_in_subquery_scan] jumps.
pub(super) struct InScanTargets {
    pub(super) found: BranchOffset,
    pub(super) null: BranchOffset,
    pub(super) not_found: BranchOffset,
}

/// Emits the probe of a typed `lhs IN (subquery)` that calls the function of `test` on the
/// value in `lhs_reg` and each value in the ephemeral index `cursor_id`. It jumps to `found` at
/// the first true result, else to `null` after a NULL result, else to `not_found`. Example:
/// `1.5::float8 IN (SELECT 1.5::float4)` calls `float84eq`, which no index search can run.
// FIXME(pg-opfamily): SLOW. This reads the values of the subquery again for each left value, so
// 3000 rows against 3000 values is up to 9 million calls. Search the temporary index with
// PostgreSQL's comparison function for the two types instead, such as `btfloat84cmp`.
// See https://github.com/tursodatabase/turso/issues/14119
pub(super) fn emit_in_subquery_scan(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
    (lhs, lhs_reg): (&ast::Expr, usize),
    (cursor_id, test): (CursorID, &ast::InSubqueryColumnTest),
    targets: InScanTargets,
) -> Result<()> {
    let call = function_call(
        test.function,
        argument_types([lhs, &test.value].into_iter(), referenced_tables, resolver)?,
        result_of(test.function, resolver),
        test.input_collation,
        resolver,
    )?;
    let args = program.alloc_registers(2);
    program.emit_insn(Insn::Copy {
        src_reg: lhs_reg,
        dst_reg: args,
        extra_amount: 0,
    });
    let [saw_null, result] = [program.alloc_register(), program.alloc_register()];
    program.emit_int(0, saw_null);
    let [next_value, done] = std::array::from_fn(|_| program.allocate_label());
    program.emit_insn(Insn::Rewind {
        cursor_id,
        pc_if_empty: done,
    });
    let loop_start = program.allocate_label();
    program.preassign_label_to_next_insn(loop_start);
    program.emit_insn(Insn::Column {
        cursor_id,
        column: 0,
        dest: args + 1,
        default: None,
    });
    emit_call(program, call, args, result);
    program.emit_insn(Insn::If {
        reg: result,
        target_pc: targets.found,
        jump_if_null: false,
    });
    program.emit_insn(Insn::IfNot {
        reg: result,
        target_pc: next_value,
        jump_if_null: false,
    });
    program.emit_int(1, saw_null);
    program.preassign_label_to_next_insn(next_value);
    program.emit_insn(Insn::Next {
        cursor_id,
        pc_if_next: loop_start,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(done);
    program.emit_insn(Insn::If {
        reg: saw_null,
        target_pc: targets.null,
        jump_if_null: false,
    });
    program.emit_insn(Insn::Goto {
        target_pc: targets.not_found,
    });
    Ok(())
}

/// Converts the values that a constraint error reports to text with each column's output
/// function. Emit it right before the error, so only failing rows run the output functions.
pub(crate) fn emit_typed_constraint_values_output(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &BTreeTable,
    info: &mut ConstraintInfo,
    row_names: &[&str],
) -> Result<()> {
    if !resolver.catalog.dialect.constraint_errors_show_values() {
        return Ok(());
    }
    let names = if info.row_values {
        either::Either::Left(row_names.iter().copied())
    } else {
        either::Either::Right(info.column_names.iter().map(ast::Name::as_str))
    };
    for (i, name) in names.enumerate() {
        let Some((_, column)) = table.get_column(name) else {
            continue;
        };
        // SQLite tables have no dialect types. Their values are shown as stored.
        let Some(ty) = column.value_type() else {
            continue;
        };
        let (output, text) = resolver.catalog.typer().output_function(ty.ty.id);
        let plain = ast::ValueType {
            ty: ast::DialectType::plain(ty.ty.id),
            collation: ast::CollationId::NONE,
        };
        let call = function_call(output, vec![plain], text, ast::CollationId::NONE, resolver)?;
        let value_reg = info.violation_regs[i] as usize;
        let output_reg = program.alloc_register();
        let is_null = program.allocate_label();
        program.emit_null(output_reg, None);
        program.emit_insn(Insn::IsNull {
            reg: value_reg,
            target_pc: is_null,
        });
        emit_call(program, call, value_reg, output_reg);
        program.preassign_label_to_next_insn(is_null);
        info.violation_regs[i] =
            u32::try_from(output_reg).expect("a register index fits in 32 bits");
    }
    Ok(())
}

/// Returns a [DialectCall] of `function` with the dialect's implementation of it.
fn function_call(
    function: ast::FunctionId,
    arguments: Vec<ast::ValueType>,
    result: ast::ValueType,
    input_collation: ast::CollationId,
    resolver: &Resolver,
) -> Result<Arc<DialectCall>> {
    let typer = resolver.catalog.typer();
    Ok(Arc::new(DialectCall {
        site: CallSite {
            function: Some(function),
            arguments,
            result,
            input_collation,
        },
        func: typer.scalar_func(ScalarRequest::Function(function))?,
        strict: typer.function_info(function).strict,
    }))
}

/// The result type of `function`, for a call whose node has another type.
fn result_of(function: ast::FunctionId, resolver: &Resolver) -> ast::ValueType {
    ast::ValueType {
        ty: resolver.catalog.typer().function_info(function).result,
        collation: ast::CollationId::NONE,
    }
}

/// Translates `args` into consecutive new registers, and returns the first one.
fn translate_arguments<'a>(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    args: impl Iterator<Item = &'a ast::Expr>,
    resolver: &Resolver,
) -> Result<usize> {
    let args: Vec<&ast::Expr> = args.collect();
    let start_reg = program.alloc_registers(args.len().max(1));
    for (index, arg) in args.into_iter().enumerate() {
        translate_expr(program, referenced_tables, arg, start_reg + index, resolver)?;
    }
    Ok(start_reg)
}

fn argument_types<'a>(
    args: impl Iterator<Item = &'a ast::Expr>,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<Vec<ast::ValueType>> {
    args.map(|arg| value_type(arg, referenced_tables, resolver))
        .collect()
}

/// The type of a bound expression.
fn value_type(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<ast::ValueType> {
    resolver
        .typing
        .typer()
        .bound_value_type(expr, referenced_tables, resolver.self_table())
}

fn emit_call(program: &mut ProgramBuilder, call: Arc<DialectCall>, start_reg: usize, dest: usize) {
    program.emit_insn(Insn::DialectCall {
        call,
        start_reg,
        dest,
    });
}

fn emit_datum(program: &mut ProgramBuilder, value: &ast::Datum, dest: usize) -> Result<()> {
    match value {
        ast::Datum::Null => program.emit_null(dest, None),
        ast::Datum::Integer(value) => program.emit_insn(Insn::Integer {
            value: *value,
            dest,
        }),
        ast::Datum::Float(bits) => program.emit_insn(Insn::Real {
            value: f64::from_bits(*bits),
            dest,
        }),
        ast::Datum::Text(value) => program.emit_insn(Insn::String8 {
            value: value.clone(),
            dest,
        }),
        ast::Datum::Blob(value) => program.emit_insn(Insn::Blob {
            value: crate::types::value_blob_from_slice(value)?,
            dest,
        }),
    }
    Ok(())
}
