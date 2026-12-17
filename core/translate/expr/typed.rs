//! Code for the expression nodes of a dialect that types.
//!
//! The engine computes no value of such a dialect with a rule of its own.
//! Each value comes from code that the dialect gives
//! ([crate::dialect::code]). What this file does on its own is structure: it
//! moves a value, tests it for NULL, branches on a boolean, and computes
//! `AND`, `OR` and `NOT` on booleans. PostgreSQL's execExpr.c and
//! execExprInterp.c say what each node does when it runs.

use super::*;
use crate::dialect::CallSite;
use crate::dialect::DialectCall;
use crate::dialect::NodeCode;
use crate::dialect::ScalarRequest;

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

/// Writes the values that a constraint error reports as the output function
/// of the type of each column writes them, as ExecBuildSlotValueDescription
/// and BuildIndexValueDescription in PostgreSQL do. The registers of `info`
/// then hold the text.
///
/// Emit this right before the instruction that raises the error, so only rows
/// that fail the constraint run the output functions.
pub(super) fn emit_typed_constraint_values_output(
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
        strict: typer.function(function).strict,
    }))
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
