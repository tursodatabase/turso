use super::*;
use crate::function::Deterministic;

pub enum WalkControl {
    Continue,     // Visit children
    SkipChildren, // Skip children but continue walking siblings
}

/// Defines `walk_expr` and `walk_expr_mut` from one body, so that both visit
/// the same sub-expressions in the same order. `$($mut)?` is empty for
/// `walk_expr` and `mut` for `walk_expr_mut`; `$iter` is `iter` or `iter_mut`.
macro_rules! define_walk_expr {
    (
        $(#[$attr:meta])*
        $name:ident(&'a $($mut:tt)?), $iter:ident,
        $typed_children:ident, $unresolved_children:ident, F: $($bound:tt)+
    ) => {
        $(#[$attr])*
        pub fn $name<'a, F>(expr: &'a $($mut)? ast::Expr, func: &mut F) -> Result<WalkControl>
        where
            F: $($bound)+,
        {
            enum WalkItem<'a> {
                Expr(&'a $($mut)? ast::Expr),
                FrameBound(&'a $($mut)? ast::FrameBound),
            }

            type Stack<'a> = smallvec::SmallVec<[WalkItem<'a>; 4]>;

            fn push_over_clause_walk_items<'a>(
                stack: &mut Stack<'a>,
                over_clause: &'a $($mut)? ast::Over,
            ) {
                if let ast::Over::Window(window) = over_clause {
                    if let Some(frame_clause) = &$($mut)? window.frame_clause {
                        if let Some(end_bound) = &$($mut)? frame_clause.end {
                            stack.push(WalkItem::FrameBound(end_bound));
                        }
                        stack.push(WalkItem::FrameBound(&$($mut)? frame_clause.start));
                    }
                    for sort_col in window.order_by.$iter().rev() {
                        stack.push(WalkItem::Expr(&$($mut)? sort_col.expr));
                    }
                    for part_expr in window.partition_by.$iter().rev() {
                        stack.push(WalkItem::Expr(part_expr));
                    }
                }
            }

            let mut stack: Stack<'a> = smallvec::smallvec![WalkItem::Expr(expr)];
            while let Some(item) = stack.pop() {
                match item {
                    WalkItem::Expr(expr) => {
                        if matches!(func(expr)?, WalkControl::SkipChildren) {
                            continue;
                        }
                        match expr {
                            ast::Expr::SubqueryResult { lhs, .. } => {
                                if let Some(lhs) = lhs {
                                    stack.push(WalkItem::Expr(lhs));
                                }
                            }
                            ast::Expr::Between {
                                lhs, start, end, ..
                            } => {
                                stack.push(WalkItem::Expr(end));
                                stack.push(WalkItem::Expr(start));
                                stack.push(WalkItem::Expr(lhs));
                            }
                            ast::Expr::Binary(lhs, _, rhs) => {
                                stack.push(WalkItem::Expr(rhs));
                                stack.push(WalkItem::Expr(lhs));
                            }
                            ast::Expr::Case {
                                base,
                                when_then_pairs,
                                else_expr,
                            } => {
                                if let Some(else_expr) = else_expr {
                                    stack.push(WalkItem::Expr(else_expr));
                                }
                                for (when_expr, then_expr) in when_then_pairs.$iter().rev() {
                                    stack.push(WalkItem::Expr(then_expr));
                                    stack.push(WalkItem::Expr(when_expr));
                                }
                                if let Some(base_expr) = base {
                                    stack.push(WalkItem::Expr(base_expr));
                                }
                            }
                            ast::Expr::Cast { expr, .. } | ast::Expr::Collate(expr, _) => {
                                stack.push(WalkItem::Expr(expr));
                            }
                            ast::Expr::Exists(_) | ast::Expr::Subquery(_) => {
                                // TODO: Walk through select statements if needed
                            }
                            ast::Expr::FunctionCall {
                                args,
                                order_by,
                                within_group,
                                filter_over,
                                ..
                            } => {
                                if let Some(over_clause) = &$($mut)? filter_over.over_clause {
                                    push_over_clause_walk_items(&mut stack, over_clause);
                                }
                                if let Some(filter_clause) = &$($mut)? filter_over.filter_clause {
                                    stack.push(WalkItem::Expr(filter_clause));
                                }
                                for sort_col in within_group.$iter().rev() {
                                    stack.push(WalkItem::Expr(&$($mut)? sort_col.expr));
                                }
                                for sort_col in order_by.$iter().rev() {
                                    stack.push(WalkItem::Expr(&$($mut)? sort_col.expr));
                                }
                                for arg in args.$iter().rev() {
                                    stack.push(WalkItem::Expr(arg));
                                }
                            }
                            ast::Expr::TypedCall { args, .. } => {
                                for arg in args.$iter().rev() {
                                    stack.push(WalkItem::Expr(arg));
                                }
                            }
                            ast::Expr::Typed(typed) => {
                                let first = stack.len();
                                $typed_children(typed, &mut |child| {
                                    stack.push(WalkItem::Expr(child))
                                });
                                stack[first..].reverse();
                            }
                            ast::Expr::Unresolved(unresolved) => {
                                let first = stack.len();
                                $unresolved_children(unresolved, &mut |child| {
                                    stack.push(WalkItem::Expr(child))
                                });
                                stack[first..].reverse();
                            }
                            ast::Expr::FunctionCallStar { filter_over, .. } => {
                                if let Some(over_clause) = &$($mut)? filter_over.over_clause {
                                    push_over_clause_walk_items(&mut stack, over_clause);
                                }
                                if let Some(filter_clause) = &$($mut)? filter_over.filter_clause {
                                    stack.push(WalkItem::Expr(filter_clause));
                                }
                            }
                            ast::Expr::MergedColumn(columns) => {
                                for column in columns.$iter().rev() {
                                    stack.push(WalkItem::Expr(column));
                                }
                            }
                            ast::Expr::InList { lhs, rhs, .. } => {
                                for expr in rhs.$iter().rev() {
                                    stack.push(WalkItem::Expr(expr));
                                }
                                stack.push(WalkItem::Expr(lhs));
                            }
                            ast::Expr::InSelect { lhs, rhs: _, .. } => {
                                stack.push(WalkItem::Expr(lhs));
                                // TODO: Walk through select statements if needed
                            }
                            ast::Expr::InTable { lhs, args, .. } => {
                                for expr in args.$iter().rev() {
                                    stack.push(WalkItem::Expr(expr));
                                }
                                stack.push(WalkItem::Expr(lhs));
                            }
                            ast::Expr::IsNull(expr) | ast::Expr::NotNull(expr) => {
                                stack.push(WalkItem::Expr(expr));
                            }
                            ast::Expr::Like {
                                lhs, rhs, escape, ..
                            } => {
                                if let Some(esc_expr) = escape {
                                    stack.push(WalkItem::Expr(esc_expr));
                                }
                                stack.push(WalkItem::Expr(rhs));
                                stack.push(WalkItem::Expr(lhs));
                            }
                            ast::Expr::Parenthesized(exprs) => {
                                for expr in exprs.$iter().rev() {
                                    stack.push(WalkItem::Expr(expr));
                                }
                            }
                            ast::Expr::Raise(_, expr) => {
                                if let Some(raise_expr) = expr {
                                    stack.push(WalkItem::Expr(raise_expr));
                                }
                            }
                            ast::Expr::Unary(_, expr) => {
                                stack.push(WalkItem::Expr(expr));
                            }
                            ast::Expr::Array { .. } | ast::Expr::Subscript { .. } => {
                                unreachable!(
                                    "Array and Subscript are desugared into function calls \
                                     by the parser"
                                )
                            }
                            ast::Expr::Id(_)
                            | ast::Expr::Column { .. }
                            | ast::Expr::RowId { .. }
                            | ast::Expr::Literal(_)
                            | ast::Expr::TypedConst { .. }
                            | ast::Expr::DoublyQualified(..)
                            | ast::Expr::Name(_)
                            | ast::Expr::Qualified(..)
                            | ast::Expr::Parameter(_)
                            | ast::Expr::Register { .. }
                            | ast::Expr::AggregateOfEnclosingQuery { .. }
                            | ast::Expr::Default => {}
                            ast::Expr::FieldAccess { base, .. } => {
                                stack.push(WalkItem::Expr(base));
                            }
                        }
                    }
                    WalkItem::FrameBound(bound) => match bound {
                        ast::FrameBound::Following(expr) | ast::FrameBound::Preceding(expr) => {
                            stack.push(WalkItem::Expr(expr));
                        }
                        ast::FrameBound::CurrentRow
                        | ast::FrameBound::UnboundedFollowing
                        | ast::FrameBound::UnboundedPreceding => {}
                    },
                }
            }
            Ok(WalkControl::Continue)
        }
    };
}

define_walk_expr! {
    /// Recursively walks an immutable expression, applying a function to each sub-expression.
    walk_expr(&'a), iter, typed_children, unresolved_children,
    F: FnMut(&'a ast::Expr) -> Result<WalkControl>
}

define_walk_expr! {
    /// Walks a mutable expression, applying a function to each sub-expression.
    walk_expr_mut(&'a mut), iter_mut, typed_children_mut, unresolved_children_mut,
    F: FnMut(&mut ast::Expr) -> Result<WalkControl>
}

fn typed_children<'a>(typed: &'a ast::Typed, visit: &mut dyn FnMut(&'a ast::Expr)) {
    typed.for_each_child(visit)
}

fn typed_children_mut<'a>(typed: &'a mut ast::Typed, visit: &mut dyn FnMut(&'a mut ast::Expr)) {
    let visited: std::result::Result<(), std::convert::Infallible> =
        typed.for_each_child_mut(&mut |child| {
            visit(child);
            Ok(())
        });
    match visited {
        Ok(()) => {}
    }
}

fn unresolved_children<'a>(unresolved: &'a ast::Unresolved, visit: &mut dyn FnMut(&'a ast::Expr)) {
    unresolved.for_each_child(visit)
}

fn unresolved_children_mut<'a>(
    unresolved: &'a mut ast::Unresolved,
    visit: &mut dyn FnMut(&'a mut ast::Expr),
) {
    let visited: std::result::Result<(), std::convert::Infallible> =
        unresolved.for_each_child_mut(&mut |child| {
            visit(child);
            Ok(())
        });
    match visited {
        Ok(()) => {}
    }
}

/// Walks a mutable expression with each sub-expression before the expression
/// that holds it, so that `func` sees its children after it changed them.
#[turso_macros::trace_stack]
pub fn walk_expr_mut_post<F>(expr: &mut ast::Expr, func: &mut F) -> Result<()>
where
    F: FnMut(&mut ast::Expr) -> Result<()>,
{
    for_each_child_mut(expr, &mut |child| walk_expr_mut_post(child, func))?;
    func(expr)
}

/// Calls `visit` on each direct sub-expression of `expr`, in the order that
/// [walk_expr_mut] visits them.
pub(crate) fn for_each_child_mut(
    expr: &mut ast::Expr,
    visit: &mut dyn FnMut(&mut ast::Expr) -> Result<()>,
) -> Result<()> {
    fn over_clause(
        over: &mut ast::Over,
        visit: &mut dyn FnMut(&mut ast::Expr) -> Result<()>,
    ) -> Result<()> {
        let ast::Over::Window(window) = over else {
            return Ok(());
        };
        for part_expr in window.partition_by.iter_mut() {
            visit(part_expr)?;
        }
        for sort_col in window.order_by.iter_mut() {
            visit(&mut sort_col.expr)?;
        }
        if let Some(frame_clause) = &mut window.frame_clause {
            frame_bound(&mut frame_clause.start, visit)?;
            if let Some(end_bound) = &mut frame_clause.end {
                frame_bound(end_bound, visit)?;
            }
        }
        Ok(())
    }

    fn frame_bound(
        bound: &mut ast::FrameBound,
        visit: &mut dyn FnMut(&mut ast::Expr) -> Result<()>,
    ) -> Result<()> {
        match bound {
            ast::FrameBound::Following(expr) | ast::FrameBound::Preceding(expr) => visit(expr),
            ast::FrameBound::CurrentRow
            | ast::FrameBound::UnboundedFollowing
            | ast::FrameBound::UnboundedPreceding => Ok(()),
        }
    }

    match expr {
        ast::Expr::SubqueryResult { lhs, .. } => {
            if let Some(lhs) = lhs {
                visit(lhs)?;
            }
        }
        ast::Expr::Between {
            lhs, start, end, ..
        } => {
            visit(lhs)?;
            visit(start)?;
            visit(end)?;
        }
        ast::Expr::Binary(lhs, _, rhs) => {
            visit(lhs)?;
            visit(rhs)?;
        }
        ast::Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(base_expr) = base {
                visit(base_expr)?;
            }
            for (when_expr, then_expr) in when_then_pairs.iter_mut() {
                visit(when_expr)?;
                visit(then_expr)?;
            }
            if let Some(else_expr) = else_expr {
                visit(else_expr)?;
            }
        }
        ast::Expr::Cast { expr, .. } | ast::Expr::Collate(expr, _) => visit(expr)?,
        ast::Expr::Exists(_) | ast::Expr::Subquery(_) => {}
        ast::Expr::FunctionCall {
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => {
            for arg in args.iter_mut() {
                visit(arg)?;
            }
            for sort_col in order_by.iter_mut() {
                visit(&mut sort_col.expr)?;
            }
            for sort_col in within_group.iter_mut() {
                visit(&mut sort_col.expr)?;
            }
            if let Some(filter_clause) = &mut filter_over.filter_clause {
                visit(filter_clause)?;
            }
            if let Some(over) = &mut filter_over.over_clause {
                over_clause(over, visit)?;
            }
        }
        ast::Expr::TypedCall { args, .. } => {
            for arg in args.iter_mut() {
                visit(arg)?;
            }
        }
        ast::Expr::Typed(typed) => typed.for_each_child_mut(&mut |child| visit(child))?,
        ast::Expr::Unresolved(unresolved) => {
            unresolved.for_each_child_mut(&mut |child| visit(child))?
        }
        ast::Expr::FunctionCallStar { filter_over, .. } => {
            if let Some(filter_clause) = &mut filter_over.filter_clause {
                visit(filter_clause)?;
            }
            if let Some(over) = &mut filter_over.over_clause {
                over_clause(over, visit)?;
            }
        }
        ast::Expr::MergedColumn(columns) => {
            for column in columns.iter_mut() {
                visit(column)?;
            }
        }
        ast::Expr::InList { lhs, rhs, .. } => {
            visit(lhs)?;
            for expr in rhs.iter_mut() {
                visit(expr)?;
            }
        }
        ast::Expr::InSelect { lhs, .. } => visit(lhs)?,
        ast::Expr::InTable { lhs, args, .. } => {
            visit(lhs)?;
            for expr in args.iter_mut() {
                visit(expr)?;
            }
        }
        ast::Expr::IsNull(expr) | ast::Expr::NotNull(expr) | ast::Expr::Unary(_, expr) => {
            visit(expr)?
        }
        ast::Expr::Like {
            lhs, rhs, escape, ..
        } => {
            visit(lhs)?;
            visit(rhs)?;
            if let Some(esc_expr) = escape {
                visit(esc_expr)?;
            }
        }
        ast::Expr::Parenthesized(exprs) => {
            for expr in exprs.iter_mut() {
                visit(expr)?;
            }
        }
        ast::Expr::Raise(_, expr) => {
            if let Some(raise_expr) = expr {
                visit(raise_expr)?;
            }
        }
        ast::Expr::FieldAccess { base, .. } => visit(base)?,
        ast::Expr::Array { .. } | ast::Expr::Subscript { .. } => {
            unreachable!("Array and Subscript are desugared into function calls by the parser")
        }
        ast::Expr::Id(_)
        | ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Literal(_)
        | ast::Expr::TypedConst { .. }
        | ast::Expr::DoublyQualified(..)
        | ast::Expr::Name(_)
        | ast::Expr::Qualified(..)
        | ast::Expr::Parameter(_)
        | ast::Expr::Register { .. }
        | ast::Expr::AggregateOfEnclosingQuery { .. }
        | ast::Expr::Default => {}
    }
    Ok(())
}

pub fn expr_references_subquery_id(expr: &ast::Expr, subquery_id: TableInternalId) -> bool {
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::SubqueryResult {
            subquery_id: sid, ..
        } = e
        {
            if *sid == subquery_id {
                found = true;
                return Ok(WalkControl::SkipChildren);
            }
        }
        Ok(WalkControl::Continue)
    });
    found
}

pub fn expr_references_any_subquery(expr: &ast::Expr) -> bool {
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if matches!(e, ast::Expr::SubqueryResult { .. }) {
            found = true;
            return Ok(WalkControl::SkipChildren);
        }
        Ok(WalkControl::Continue)
    });
    found
}

pub fn expr_references_outer_query(expr: &ast::Expr, table_references: &TableReferences) -> bool {
    let mut has_outer_ref = false;
    walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } = expr {
            has_outer_ref |= table_references
                .find_outer_query_ref_by_internal_id(*table)
                .is_some();
        }
        Ok(if has_outer_ref {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    })
    .expect("walking an expression cannot fail");
    has_outer_ref
}

/// Return whether evaluating an expression may fail for a particular input.
///
/// This is deliberately conservative. Extension functions can fail, `LIKE`
/// can call a user-defined function, JSON or array operators can reject
/// their input, and a CAST can reject its operand, such as `'abc'::int` in
/// PostgreSQL. Callers use this when an optimization would evaluate an
/// expression for other rows than the original plan: more rows, or fewer
/// rows when it stops at the first match.
///
/// An operator can fail when a custom type's function runs it: `date + 1`
/// rejects text that is not a date. `env` gives the operands' types.
pub(crate) fn expression_can_fail_on_input(expr: &ast::Expr, env: &TypeEnv) -> bool {
    let mut can_fail = false;
    walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        can_fail |= runs_custom_type_function(expr, env);
        if let ast::Expr::Typed(typed) = expr {
            can_fail |= typed_node_can_fail(typed, env.typer());
        }
        if let ast::Expr::TypedCall { function, .. } = expr {
            can_fail |= !env.dialect().typing().function(*function).leakproof;
        }
        // A CAST without a type name is SQLite's cast to NUMERIC, which
        // cannot fail.
        if let ast::Expr::Cast {
            expr: operand,
            type_name: Some(type_name),
        } = expr
        {
            can_fail |= super::translator::cast_can_fail(operand, type_name, env);
        }
        if let ast::Expr::Column { table, column, .. } = expr {
            can_fail |= virtual_column_read_can_fail(*table, *column, env);
        }
        if matches!(
            expr,
            ast::Expr::FunctionCall { .. }
                | ast::Expr::FunctionCallStar { .. }
                | ast::Expr::Like { .. }
                | ast::Expr::Raise(_, _)
                | ast::Expr::Binary(
                    _,
                    ast::Operator::ArrowRight
                        | ast::Operator::ArrowRightShift
                        | ast::Operator::ArrayContains
                        | ast::Operator::ArrayOverlap,
                    _
                )
        ) {
            can_fail = true;
        }
        Ok(if can_fail {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    })
    .expect("walking an expression cannot fail");
    can_fail
}

/// Return whether reading a column can fail. A virtual generated column
/// computes its expression on each read. In a STRICT table the read then also
/// converts the value to the type of the column and runs the ENCODE of a
/// custom type, which can fail.
fn virtual_column_read_can_fail(
    table_id: ast::TableInternalId,
    column: usize,
    env: &TypeEnv,
) -> bool {
    let can_fail = |table: &BTreeTable| {
        let column = table
            .columns()
            .get(column)
            .expect("a column reference names a column of its table");
        if !column.is_virtual_generated() {
            return false;
        }
        let expr = column
            .bound_generated_expr()
            .expect("a virtual column is generated");
        // The expression reads the other columns of the table as SELF_TABLE.
        let column_env = TypeEnv::over_table(table, env.schema(), env.syms(), env.dialect());
        table.is_strict || expression_can_fail_on_input(expr, &column_env)
    };
    match env {
        TypeEnv::Statement { tables, resolver } => {
            if let Some((_, Table::BTree(table))) =
                tables.and_then(|tables| tables.find_table_by_internal_id(table_id))
            {
                return can_fail(table);
            }
            table_id.is_self_table() && resolver.self_table().is_some_and(|table| can_fail(&table))
        }
        TypeEnv::Table { table, .. } => table_id.is_self_table() && can_fail(table),
    }
}

/// Whether the typed node `typed` can fail for some values of its
/// sub-expressions. The sub-expressions are checked apart.
fn typed_node_can_fail(typed: &ast::Typed, typer: &dyn crate::dialect::DialectTyper) -> bool {
    match typed {
        // The input function of the target type refuses text that is not a
        // value of the type.
        ast::Typed::CoerceViaIo { .. } | ast::Typed::ArrayCoerce { .. } => true,
        // The constraints of the domain refuse some values.
        ast::Typed::CoerceToDomain { .. } => true,
        // The sub-arrays must have the same dimensions.
        ast::Typed::Array { multidims, .. } => *multidims,
        // The rows that are arrays must have the same dimensions.
        ast::Typed::ArraySubLink { .. } => true,
        // The body of an SQL function can be each expression. The bind puts
        // the body in place of this node before the planner asks.
        ast::Typed::InlinableCall { .. } => true,
        // A call fails for some values when its function is not leakproof.
        ast::Typed::Func { .. }
        | ast::Typed::Op { .. }
        | ast::Typed::DistinctFrom { .. }
        | ast::Typed::NullIf { .. }
        | ast::Typed::ScalarArrayOp { .. }
        | ast::Typed::Aggregate { .. }
        | ast::Typed::MinMax { .. } => typed
            .function()
            .is_some_and(|function| !typer.function_info(function).leakproof),
        // These nodes give, move, choose or test values and call no
        // function.
        ast::Typed::Const { .. }
        | ast::Typed::Param { .. }
        | ast::Typed::ExecParam { .. }
        | ast::Typed::Relabel { .. }
        | ast::Typed::Collate { .. }
        | ast::Typed::Case { .. }
        | ast::Typed::CaseTest { .. }
        | ast::Typed::CoerceToDomainValue { .. }
        | ast::Typed::Row { .. }
        | ast::Typed::Coalesce { .. }
        | ast::Typed::BooleanTest { .. }
        | ast::Typed::RowNullTest { .. }
        | ast::Typed::SqlValueFunction { .. }
        | ast::Typed::SubscriptingRef { .. } => false,
    }
}

/// Whether `expr` is nondeterministic: it calls a scalar function that is not
/// deterministic, so two evaluations of `expr` can give different values, in
/// one statement or in two. A stable function counts here, and does not for
/// [expr_is_volatile].
///
/// This is used when deciding whether two repeated window expressions can use
/// one `WindowFunction` entry. For example, two copies of `sum(x) OVER w` can
/// use one entry. Two copies of
/// `sum(x) FILTER (WHERE random() % 2 = 0) OVER w` cannot share the filter
/// value, because SQLite runs `random()` separately at each place it appears.
///
pub fn expr_is_nondeterministic(expr: &ast::Expr, resolver: &Resolver<'_>) -> Result<bool> {
    expr_contains_function(
        expr,
        &resolver.catalog,
        is_nondeterministic_scalar_like_function,
        |typed| {
            typed_node_volatility(typed, resolver.catalog.typer())
                != crate::dialect::FunctionVolatility::Immutable
        },
    )
}

/// Whether `expr` is volatile: it calls a volatile scalar function, one that
/// can give a different value each time it runs within one statement, such as
/// `random()`.
///
/// Unlike [expr_is_nondeterministic], a stable function does not count: a date
/// and time function, which like SQLite's SQLITE_FUNC_SLOCHNG functions gives
/// the same value for the whole statement, or a function that the dialect says
/// is stable.
pub fn expr_is_volatile(expr: &ast::Expr, resolver: &Resolver<'_>) -> Result<bool> {
    expr_contains_function(
        expr,
        &resolver.catalog,
        |func| is_volatile_function(func, resolver.catalog.dialect.as_ref()),
        |typed| {
            typed_node_volatility(typed, resolver.catalog.typer())
                == crate::dialect::FunctionVolatility::Volatile
        },
    )
}

/// Whether `func` is volatile: two calls of it with the same arguments within
/// one statement can return different values, as for `random()`. A
/// deterministic function, an aggregate, a window function, a date and time
/// function and a function that `dialect` says is stable are not volatile.
pub(crate) fn is_volatile_function(func: &Func, dialect: &dyn crate::dialect::Dialect) -> bool {
    is_nondeterministic_scalar_like_function(func)
        && !matches!(func, Func::Scalar(f) if f.is_date_time_function())
        && !dialect.is_stable_function(func)
}

fn is_nondeterministic_scalar_like_function(func: &Func) -> bool {
    match func {
        // Aggregate and window function calls themselves are not flagged
        // at any nesting depth — their outputs are deterministic given the
        // same input rows. The walker still descends into their args,
        // FILTER, and OVER subexprs, so nondet scalars buried inside
        // (e.g. `sum(random())`) are still caught. Note also that
        // `AggFunc::is_deterministic` returns `false`, so the catch-all
        // below would otherwise flag every aggregate call.
        Func::Agg(_) | Func::Window(_) => false,

        // User-defined scalar functions can do anything, so treat them
        // like `random()`. User-defined aggregates are treated like
        // built-in aggregates: two copies of `myagg(x) OVER w` should
        // share one window entry when `x` and the FILTER/OVER clauses are
        // stable.
        Func::External(external) if external.func.is_aggregate() => false,

        _ => !func.is_deterministic(),
    }
}

/// Returns true if this expression calls a function for which
/// `matches_function` returns true, or has a typed node for which
/// `matches_typed` returns true. `catalog` resolves the names.
pub(crate) fn expr_contains_function(
    expr: &ast::Expr,
    catalog: &crate::translate::catalog::CatalogContext<'_>,
    matches_function: impl Fn(&Func) -> bool,
    matches_typed: impl Fn(&ast::Typed) -> bool,
) -> Result<bool> {
    let mut found = false;
    crate::util::walk_expr_with_subqueries(expr, &mut |e| -> Result<WalkControl> {
        if found {
            return Ok(WalkControl::SkipChildren);
        }

        let func = match e {
            ast::Expr::FunctionCall {
                name,
                args,
                distinctness: _distinctness,
                order_by: _order_by,
                within_group: _within_group,
                filter_over: _filter_over,
                schema_expr: _schema_expr,
            } => catalog.resolve_function(name.as_str(), args.len())?,
            ast::Expr::FunctionCallStar {
                name,
                filter_over: _filter_over,
                schema_expr: _schema_expr,
            } => catalog.resolve_function(name.as_str(), 0)?,
            ast::Expr::Typed(typed) => {
                if matches_typed(typed) {
                    found = true;
                    return Ok(WalkControl::SkipChildren);
                }
                None
            }
            ast::Expr::TypedCall {
                function,
                args,
                result: _result,
                comparison: _comparison,
            } => Some(catalog.resolve_function_id(*function, args.len())?),
            _ => None,
        };

        // If the name is unknown here, leave the error to the normal resolver.
        if func.as_ref().is_some_and(&matches_function) {
            found = true;
            return Ok(WalkControl::SkipChildren);
        }

        Ok(WalkControl::Continue)
    })?;

    Ok(found)
}

/// The volatility of what the typed node `typed` runs on its
/// sub-expressions. The sub-expressions are checked apart.
pub(crate) fn typed_node_volatility(
    typed: &ast::Typed,
    typer: &dyn crate::dialect::DialectTyper,
) -> crate::dialect::FunctionVolatility {
    use crate::dialect::FunctionVolatility;
    match typed {
        // The keyword functions read the clock or the session, and keep one
        // value for the statement. PostgreSQL's contain_mutable_functions
        // counts them as stable.
        ast::Typed::SqlValueFunction { .. } => FunctionVolatility::Stable,
        // PostgreSQL's contain_mutable_functions reads the volatility of both
        // functions of a CoerceViaIO.
        ast::Typed::CoerceViaIo { source, ty, .. } => {
            let io = typer.io_coercion(*source, *ty);
            less_constant(
                typer.function_info(io.output).volatility,
                typer.function_info(io.input).volatility,
            )
        }
        ast::Typed::Func { function, .. }
        | ast::Typed::Op { function, .. }
        | ast::Typed::DistinctFrom { function, .. }
        | ast::Typed::NullIf { function, .. }
        | ast::Typed::Aggregate { function, .. }
        | ast::Typed::ScalarArrayOp { function, .. }
        | ast::Typed::MinMax {
            compare: function, ..
        } => typer.function_info(*function).volatility,
        // These nodes run no function of their own. The conversion that an
        // ArrayCoerce runs on each element is one of its sub-expressions.
        // PostgreSQL's contain_mutable_functions does not read the checks of
        // a domain, so a CoerceToDomain counts as immutable there too.
        ast::Typed::Const { .. }
        | ast::Typed::CoerceToDomain { .. }
        | ast::Typed::CoerceToDomainValue { .. }
        | ast::Typed::Param { .. }
        | ast::Typed::ExecParam { .. }
        | ast::Typed::Relabel { .. }
        | ast::Typed::ArrayCoerce { .. }
        | ast::Typed::Collate { .. }
        | ast::Typed::Case { .. }
        | ast::Typed::CaseTest { .. }
        | ast::Typed::Array { .. }
        | ast::Typed::Row { .. }
        | ast::Typed::Coalesce { .. }
        | ast::Typed::BooleanTest { .. }
        | ast::Typed::RowNullTest { .. }
        | ast::Typed::SubscriptingRef { .. }
        | ast::Typed::ArraySubLink { .. }
        // The body, which is the sub-expression of the node, runs the code.
        | ast::Typed::InlinableCall { .. } => FunctionVolatility::Immutable,
    }
}

/// The volatility of an expression that runs a function of volatility `left`
/// and one of volatility `right`.
fn less_constant(
    left: crate::dialect::FunctionVolatility,
    right: crate::dialect::FunctionVolatility,
) -> crate::dialect::FunctionVolatility {
    use crate::dialect::FunctionVolatility::*;
    match (left, right) {
        (Volatile, _) | (_, Volatile) => Volatile,
        (Stable, _) | (_, Stable) => Stable,
        (Immutable, Immutable) => Immutable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(name: &str) -> ast::Expr {
        ast::Expr::Id(ast::Name::exact(name.to_string()))
    }

    fn call(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
        ast::Expr::FunctionCall {
            name: ast::Name::exact(name.to_string()),
            distinctness: None,
            args: args.into_iter().map(Box::new).collect(),
            order_by: vec![],
            within_group: vec![],
            filter_over: ast::FunctionTail {
                filter_clause: None,
                over_clause: None,
            },
            schema_expr: Default::default(),
        }
    }

    fn sample() -> ast::Expr {
        ast::Expr::Binary(
            Box::new(call("f", vec![call("g", vec![id("a")]), id("b")])),
            ast::Operator::Add,
            Box::new(id("c")),
        )
    }

    fn label(expr: &ast::Expr) -> String {
        match expr {
            ast::Expr::Id(name) => name.as_str().to_string(),
            ast::Expr::FunctionCall { name, .. } => format!("{}()", name.as_str()),
            ast::Expr::Binary(..) => "+".to_string(),
            other => unreachable!("{other:?}"),
        }
    }

    #[test]
    fn the_post_order_walk_visits_the_arguments_of_a_call_before_the_call() {
        let mut expr = sample();
        let mut post = vec![];
        walk_expr_mut_post(&mut expr, &mut |expr| {
            post.push(label(expr));
            Ok(())
        })
        .unwrap();
        assert_eq!(post, ["a", "g()", "b", "f()", "c", "+"]);
    }

    #[test]
    fn the_post_order_walk_visits_the_nodes_that_the_walk_visits() {
        let mut expr = sample();
        let mut pre = vec![];
        walk_expr_mut(&mut expr, &mut |expr| {
            pre.push(label(expr));
            Ok(WalkControl::Continue)
        })
        .unwrap();
        let mut post = vec![];
        walk_expr_mut_post(&mut expr, &mut |expr| {
            post.push(label(expr));
            Ok(())
        })
        .unwrap();
        pre.sort();
        post.sort();
        assert_eq!(pre, post);
    }

    /// The rule of a cast through text ([typed_node_volatility]): it is as
    /// constant as the less constant of its output function and its input
    /// function.
    #[test]
    fn a_cast_through_text_is_as_constant_as_its_functions() {
        use crate::dialect::FunctionVolatility::*;
        assert_eq!(less_constant(Immutable, Immutable), Immutable);
        assert_eq!(less_constant(Stable, Immutable), Stable);
        assert_eq!(less_constant(Immutable, Stable), Stable);
        assert_eq!(less_constant(Stable, Volatile), Volatile);
        assert_eq!(less_constant(Volatile, Immutable), Volatile);
    }
}
