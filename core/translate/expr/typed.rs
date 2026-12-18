//! Code for the expression nodes of a dialect that types.
//!
//! The engine computes no value of such a dialect with a rule of its own.
//! Each value comes from code that the dialect gives
//! ([crate::dialect::code]). What this file does on its own is structure: it
//! moves a value, tests it for NULL, branches on a boolean, and computes
//! `AND`, `OR` and `NOT` on booleans. PostgreSQL's execExpr.c and
//! execExprInterp.c say what each node does when it runs.

use super::*;
use crate::dialect::{CallSite, DialectArray, DialectCall, NodeCode, ScalarRequest};

/// Panics when `expr` is a node that the typer of a statement must replace:
/// the engine has a rule for it, and no rule of the engine computes a value
/// of a statement with a typer. Only [crate::translate::typing::Typing]
/// calls this, for such a statement.
pub(crate) fn assert_no_engine_code(expr: &ast::Expr) {
    match expr {
        // AND, OR and NOT have three truth values in each dialect.
        ast::Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
        | ast::Expr::Unary(UnaryOperator::Not, _) => {}
        // The engine writes a NULL where a statement gives no value, as for
        // a column with no DEFAULT. The NULL of each type is the same
        // stored value, so this decides nothing about a value.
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
        | ast::Expr::FieldAccess { .. }
        | ast::Expr::Array { .. }
        | ast::Expr::InTable { .. }
        | ast::Expr::MergedColumn(_)
        | ast::Expr::Parenthesized(_)
        | ast::Expr::Raise(..)
        | ast::Expr::Default
        // Name binding and the planner replace these before the code
        // generator reads the expression.
        | ast::Expr::Id(_)
        | ast::Expr::Name(_)
        | ast::Expr::Qualified(..)
        | ast::Expr::DoublyQualified(..)
        | ast::Expr::Exists(_)
        | ast::Expr::InSelect { .. }
        | ast::Expr::Subquery(_)
        | ast::Expr::Unresolved(_) => {
            engine_rule_on_dialect_node("code generation rules", expr.into())
        }
        // The code of these is structure: it runs the code of a typed node,
        // reads a column, a row id or a value that the statement computed
        // before, or tests a value for NULL.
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

/// The code of `typed`, the node `expr` that the typer of the statement
/// wrote.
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
            emit_parameter(program, parameter, target_register);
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
            // ExecEvalDistinct: two NULLs are not distinct, one NULL is
            // distinct from a value, and two values are distinct when the
            // equality function does not say that they are equal.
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
            // ExecEvalNullIf: the value of the left operand, or NULL when
            // both operands are not NULL and the equality function says that
            // they are equal.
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
        // Two binary-compatible types whose stored forms differ: the dialect
        // converts the value.
        ast::Typed::Relabel { arg, ty, .. } if typer.relabel_changes_stored_form(ty.id) => {
            translate_node_call(
                program,
                referenced_tables,
                NodeCode::Relabel { ty: ty.id },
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
            // ExecEvalCoerceViaIO: the output function runs on a value that
            // is not NULL. The input function then runs on the text, also
            // on a NULL text when it is not strict.
            let input_regs = program.alloc_registers(1 + io.input_arguments.len());
            // ExecInitExprRec gives neither function a collation.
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
            // ExecEvalArrayCoerce: NULL for a NULL array, and else an array
            // with the same dimensions, whose elements are the values of
            // `element` for the elements of the source. `element` runs for a
            // NULL element too.
            let source = value_type(arg, referenced_tables, resolver)?;
            let array = Arc::new(DialectArray {
                site: CallSite {
                    function: None,
                    arguments: vec![source],
                    result: typed.value_type(boolean),
                    input_collation: ast::CollationId::NONE,
                },
                code: typer.array_code(source)?,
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
            // The CASE of ExecInitExprRec: `arg` is computed one time, each
            // condition reads it as a CaseTest, and only the result of the
            // first true condition is computed.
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
                // A condition and a result run only when the conditions
                // before them are not true, so their constants stay in
                // place.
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
            let node = NodeCode::Array {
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
            let node = NodeCode::Subscript {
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
        // The subquery builds the array (ExecScanSubPlan for ARRAY_SUBLINK).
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
            NodeCode::Row { ty: *ty },
            args.iter(),
            typed.value_type(boolean),
            target_register,
            resolver,
        )?,
        ast::Typed::RowNullTest { arg, is_null } => translate_node_call(
            program,
            referenced_tables,
            NodeCode::RowNullTest { is_null: *is_null },
            std::iter::once(arg),
            typed.value_type(boolean),
            target_register,
            resolver,
        )?,
        ast::Typed::SqlValueFunction { function, ty } => translate_node_call(
            program,
            referenced_tables,
            NodeCode::SqlValue {
                function: *function,
                ty: *ty,
            },
            std::iter::empty(),
            typed.value_type(boolean),
            target_register,
            resolver,
        )?,
        ast::Typed::Coalesce { args, .. } => {
            // An argument runs only when the arguments before it are NULL.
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
            // ExecEvalMinMax: every argument is computed, a NULL argument
            // is skipped, and the comparison function of the type chooses
            // between the best value so far and each other argument.
            let value = ast::ValueType {
                ty: ast::DialectType::plain(*ty),
                collation: *collation,
            };
            // The comparison function returns an integer. The call has
            // the type of the function, not the type of the node: a
            // dialect can store the two types in other forms.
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
                // The best value so far is at the left of the comparison.
                // LEAST takes the argument when the best value is greater,
                // and GREATEST when it is less.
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
            // (the value for NULL, whether a value that is not NULL is
            // inverted)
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
            // The query that computes the aggregate keeps its value in a
            // register. An aggregate that no query computed is misused, as
            // an aggregate in WHERE.
            let Some(src_reg) = resolver.resolve_aggregate_of_query_reg(expr, *levels_up) else {
                crate::bail_parse_error!("aggregate functions are not allowed in this clause");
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

/// `scalar operator ANY (array)` or `scalar operator ALL (array)`, as
/// ExecEvalScalarArrayOp computes it:
///
/// - A NULL array gives NULL.
/// - An array with no element gives false for ANY and true for ALL, also
///   when the scalar is NULL.
/// - A NULL scalar gives NULL when the function is strict.
/// - ANY is true at the first element for which the function is true, and
///   ALL is false at the first element for which it is false. The function
///   does not run for the elements after it.
/// - Else the result is NULL when the function gave NULL for an element (a
///   strict function gives NULL for a NULL element, with no call), and else
///   false for ANY and true for ALL.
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
    let array_code = typer.array_code(array_type)?;
    // The function runs on the scalar and on one element.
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
        code: array_code,
    });

    // The scalar and the element are the two arguments of the function.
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
    // An array with no element keeps the result that the line before set.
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

/// `lhs AND rhs` or `lhs OR rhs` as a value, with the three truth values of
/// SQL. As the BoolExpr steps of PostgreSQL, the right operand does not run
/// when the left operand decides the result: a false left operand of `AND`,
/// or a true left operand of `OR`.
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
    let decided = program.allocate_label();
    let done = program.allocate_label();
    translate_expr(program, referenced_tables, lhs, lhs_reg, resolver)?;
    program.emit_insn(if is_and {
        Insn::IfNot {
            reg: lhs_reg,
            target_pc: decided,
            jump_if_null: false,
        }
    } else {
        Insn::If {
            reg: lhs_reg,
            target_pc: decided,
            jump_if_null: false,
        }
    });
    translate_expr_no_constant_opt(
        program,
        referenced_tables,
        rhs,
        rhs_reg,
        resolver,
        NoConstantOptReason::RegisterReuse,
    )?;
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
    program.emit_insn(Insn::Goto { target_pc: done });
    program.preassign_label_to_next_insn(decided);
    program.emit_int(i64::from(!is_and), target_register);
    program.preassign_label_to_next_insn(done);
    Ok(target_register)
}

/// Emits the count of rows of `count`, the expression of the clause `clause`
/// (LIMIT or OFFSET), into `target_register`: an integer that is not
/// negative, or NULL. The dialect refuses a wrong count.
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
        NodeCode::RowCount { clause },
        std::iter::once(count),
        value_type(count, None, resolver)?,
        target_register,
        resolver,
    )
}

/// Translates the node `node`, whose code the dialect gives, on `args`.
fn translate_node_call<'a>(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    node: NodeCode,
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
        code: resolver
            .catalog
            .typer()
            .scalar_code(ScalarRequest::Node(node))?,
        // The code of a node gets every argument, also a NULL one: the node
        // has the rule for it.
        strict: false,
    });
    let start_reg = translate_arguments(program, referenced_tables, args, resolver)?;
    emit_call(program, call, start_reg, target_register);
    Ok(())
}

/// The code of the constraints of the domain `domain` on the value in
/// `value_reg`, whose type is `value` (ExecInitCoerceToDomain): the NOT NULL
/// constraint first, then each CHECK constraint. The engine binds and types
/// each check here, from the text that the dialect stores, so a statement
/// sees the functions and the types that the catalog has when it is
/// prepared.
fn translate_domain_checks(
    program: &mut ProgramBuilder,
    domain: ast::TypeId,
    value: ast::ValueType,
    value_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    if program.open_domains.iter().any(|(open, _)| *open == domain) {
        // FIXME(pg-fmgr-sql): a check of the domain calls an SQL function
        // that converts a value to the same domain, and the engine inlines
        // each call. PostgreSQL recurses until it fails with SQLSTATE 54001
        // (stack depth limit exceeded) when the statement runs. The engine
        // would recurse while it compiles the statement, so it refuses it.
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
            NodeCode::DomainNotNull { domain },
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
            NodeCode::DomainCheck {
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

/// Emits the call of the code of `node`, a test of a constraint of a domain,
/// on the value in `arg_reg`, whose type is `arg`. The result of the call is
/// not read.
fn emit_domain_test(
    program: &mut ProgramBuilder,
    node: NodeCode,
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
        code: resolver
            .catalog
            .typer()
            .scalar_code(ScalarRequest::Node(node))?,
        // The code of a node gets every argument, also a NULL one.
        strict: false,
    });
    let unused_reg = program.alloc_register();
    emit_call(program, call, arg_reg, unused_reg);
    Ok(())
}

/// Translates the call of `function`, a function of a sequence that the
/// engine runs ([crate::dialect::FunctionProperties::sequence]), on `args`.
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
        // FIXME(pg-sequence-functions): PostgreSQL finds the sequence from
        // the regclass value of each call when it runs (nextval_oid). The
        // engine writes the read and the write of the state of one sequence
        // into the statement, so it must know the sequence when it prepares
        // the statement. Code that finds the sequence when the call runs
        // would replace this refusal.
        return Err(LimboError::NotSupported(
            "a call of a sequence function whose sequence is not a constant is not supported"
                .to_string(),
        ));
    };
    // The functions are strict: a NULL argument gives NULL and does
    // nothing.
    if matches!(value, ast::Datum::Null) {
        program.emit_null(target_register, None);
        return Ok(());
    }
    // FIXME(pg-sequence-rollback): PostgreSQL writes the state of a
    // sequence outside the transaction, so no rollback undoes nextval or
    // setval. The engine writes it in an inner transaction of its own only
    // when the transaction of the statement is concurrent. In an exclusive
    // transaction (a statement outside BEGIN, or a transaction after a
    // schema change) the write is part of that transaction, and a failed
    // statement or a ROLLBACK undoes it. Two fixes are possible: run a
    // statement that calls a sequence function in a concurrent transaction,
    // or write the advance of the sequence again after the rollback. Gap
    // E-132 has the tests.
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

    // The first register holds the name of the sequence, which the handler
    // of setval reads (see [emit_sequence_function]).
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

/// Runs `emit` with `register` as the register that a [ast::Typed::CaseTest]
/// node reads. PostgreSQL keeps the same thing in innermost_caseval while it
/// compiles the conditions of a CASE.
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

/// Writes the values that a constraint error reports as the output function
/// of the type of each column writes them, as ExecBuildSlotValueDescription
/// and BuildIndexValueDescription in PostgreSQL do. The registers of `info`
/// then hold the text.
///
/// Emit this right before the instruction that raises the error, so only rows
/// that fail the constraint run the output functions.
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
        // A table of the engine, which the dialect keeps for itself, has
        // columns with no type of the dialect. Its values are shown as the
        // engine stores them.
        let Some(ty) = column.value_type() else {
            continue;
        };
        let (output, text) = resolver.catalog.typer().output_function(ty.ty.id);
        let plain = ast::ValueType {
            ty: ast::DialectType::plain(ty.ty.id),
            collation: ast::CollationId::NONE,
        };
        // The output function gets no collation and no type modifier, and
        // runs only on a value that is not NULL (OutputFunctionCall and
        // ExecBuildSlotValueDescription in PostgreSQL).
        let call = function_call(output, vec![plain], text, ast::CollationId::NONE, resolver)?;
        let value_reg = info.violation_regs[i];
        let output_reg = program.alloc_register();
        let is_null = program.allocate_label();
        program.emit_null(output_reg, None);
        program.emit_insn(Insn::IsNull {
            reg: value_reg,
            target_pc: is_null,
        });
        emit_call(program, call, value_reg, output_reg);
        program.preassign_label_to_next_insn(is_null);
        info.violation_regs[i] = output_reg;
    }
    Ok(())
}

/// The call of `function` at a place with these types, with the code that
/// the dialect has for the function.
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
        code: typer.scalar_code(ScalarRequest::Function(function))?,
        strict: typer.function_info(function).strict,
    }))
}

/// The type of the result of `function`, with no collation, for a call
/// whose node has another type, such as the comparison function of
/// GREATEST.
fn result_of(function: ast::FunctionId, resolver: &Resolver) -> ast::ValueType {
    ast::ValueType {
        ty: resolver.catalog.typer().function_info(function).result,
        collation: ast::CollationId::NONE,
    }
}

/// Translates `args` into new registers that are next to each other, and
/// returns the first one.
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

/// The type of `expr`, a bound expression of a dialect that types.
fn value_type(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<ast::ValueType> {
    resolver
        .typing
        .typed()
        .bound_value_type(expr, referenced_tables, resolver.self_table())
}

fn emit_call(program: &mut ProgramBuilder, call: Arc<DialectCall>, start_reg: usize, dest: usize) {
    program.emit_insn(Insn::DialectCall {
        call,
        start_reg,
        dest,
    });
}

/// Loads `value`, which is in the stored form of its type, into `dest`.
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
