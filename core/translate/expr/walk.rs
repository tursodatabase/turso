use super::*;
use crate::function::Deterministic;
pub use turso_binder::WalkControl;

/// Recursively walks an immutable expression, applying a function to each sub-expression.
pub fn walk_expr<'a, F>(expr: &'a ast::Expr, func: &mut F) -> Result<WalkControl>
where
    F: FnMut(&'a ast::Expr) -> Result<WalkControl>,
{
    turso_binder::walk_expr(expr, func)
}

/// Walks a mutable expression, applying a function to each sub-expression.
pub fn walk_expr_mut<F>(expr: &mut ast::Expr, func: &mut F) -> Result<WalkControl>
where
    F: FnMut(&mut ast::Expr) -> Result<WalkControl>,
{
    turso_binder::walk_expr_mut(expr, func)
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
fn for_each_child_mut(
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
/// can call a user-defined function, and JSON or array operators can reject
/// their input. Callers use this when an optimization would evaluate an
/// expression for more rows than the original plan.
///
/// An operator can fail when a custom type's function runs it: `date + 1`
/// rejects text that is not a date. `env` gives the operands' types.
pub(crate) fn expression_can_fail_on_input(expr: &ast::Expr, env: &TypeEnv) -> bool {
    let mut can_fail = false;
    walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        can_fail |= runs_custom_type_function(expr, env);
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

/// Returns true if this expression calls a scalar function whose result can
/// change between calls.
///
/// This is used when deciding whether two repeated window expressions can use
/// one `WindowFunction` entry. For example, two copies of `sum(x) OVER w` can
/// use one entry. Two copies of
/// `sum(x) FILTER (WHERE random() % 2 = 0) OVER w` cannot share the filter
/// value, because SQLite runs `random()` separately at each place it appears.
///
pub fn expr_contains_nondeterministic_scalar_function(
    expr: &ast::Expr,
    resolver: &Resolver<'_>,
) -> Result<bool> {
    expr_contains_function(expr, resolver, is_nondeterministic_scalar_like_function)
}

/// Returns true if this expression calls a scalar function that can give a
/// different value each time it runs within one statement, such as `random()`.
///
/// Unlike [expr_contains_nondeterministic_scalar_function], the date and time
/// functions do not count. Like SQLite's SQLITE_FUNC_SLOCHNG functions, they
/// give the same value for the whole statement.
pub fn expr_contains_function_that_changes_within_statement(
    expr: &ast::Expr,
    resolver: &Resolver<'_>,
) -> Result<bool> {
    expr_contains_function(expr, resolver, |func| {
        is_nondeterministic_scalar_like_function(func)
            && !matches!(func, Func::Scalar(f) if f.is_date_time_function())
    })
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
/// `matches_function` returns true.
pub(super) fn expr_contains_function(
    expr: &ast::Expr,
    resolver: &Resolver<'_>,
    matches_function: impl Fn(&Func) -> bool,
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
            } => resolver.resolve_function(name.as_str(), args.len())?,
            ast::Expr::FunctionCallStar {
                name,
                filter_over: _filter_over,
                schema_expr: _schema_expr,
            } => resolver.resolve_function(name.as_str(), 0)?,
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
}
