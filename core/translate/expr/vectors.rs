use super::*;

/// Get the number of values returned by an expression
pub fn expr_vector_size(expr: &Expr) -> Result<usize> {
    Ok(match unwrap_parens(expr)? {
        Expr::Between {
            lhs, start, end, ..
        } => {
            let evs_left = expr_vector_size(lhs)?;
            let evs_start = expr_vector_size(start)?;
            let evs_end = expr_vector_size(end)?;
            if evs_left != evs_start || evs_left != evs_end {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Binary(expr, operator, expr1) => {
            let evs_left = expr_vector_size(expr)?;
            let evs_right = expr_vector_size(expr1)?;
            if evs_left != evs_right {
                crate::bail_parse_error!("row value misused");
            }
            if evs_left > 1 && !supports_row_value_binary_comparison(operator) {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Register { .. } | Expr::AggregateOfEnclosingQuery { .. } => 1,
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(base) = base {
                let evs_base = expr_vector_size(base)?;
                if evs_base != 1 {
                    crate::bail_parse_error!("row value misused");
                }
            }
            for (when, then) in when_then_pairs {
                let evs_when = expr_vector_size(when)?;
                if evs_when != 1 {
                    crate::bail_parse_error!("row value misused");
                }
                let evs_then = expr_vector_size(then)?;
                if evs_then != 1 {
                    crate::bail_parse_error!("row value misused");
                }
            }
            if let Some(else_expr) = else_expr {
                let evs_else_expr = expr_vector_size(else_expr)?;
                if evs_else_expr != 1 {
                    crate::bail_parse_error!("row value misused");
                }
            }
            1
        }
        Expr::Cast { expr, .. } => {
            let evs_expr = expr_vector_size(expr)?;
            if evs_expr != 1 {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Collate(expr, _) => {
            let evs_expr = expr_vector_size(expr)?;
            if evs_expr != 1 {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::DoublyQualified(..) => 1,
        Expr::Exists(_) => 1, // EXISTS returns a single boolean value (0 or 1)
        // The typer already rejected a row where one value is needed, so the parts are not checked.
        Expr::Typed(typed) => match typed.as_ref() {
            ast::Typed::Row { args, .. } => args.len(),
            _ => 1,
        },
        Expr::Unresolved(unresolved) => match unresolved.as_ref() {
            ast::Unresolved::Row(args) => args.len(),
            _ => 1,
        },
        Expr::FunctionCall { args, .. } => {
            for arg in args.iter() {
                let evs_arg = expr_vector_size(arg)?;
                if evs_arg != 1 {
                    crate::bail_parse_error!("row value misused");
                }
            }
            1
        }
        Expr::MergedColumn(columns) => {
            // A merged USING column holds plain table columns, so it is never a row value.
            for column in columns {
                turso_assert!(
                    expr_vector_size(column)? == 1,
                    "a merged column must hold single values"
                );
            }
            1
        }
        Expr::FunctionCallStar { .. } => 1,
        Expr::Id(_) => 1,
        Expr::Column { .. } => 1,
        Expr::RowId { .. } => 1,
        Expr::InList { lhs, rhs, .. } => {
            let evs_lhs = expr_vector_size(lhs)?;
            for rhs in rhs.iter() {
                let evs_rhs = expr_vector_size(rhs)?;
                if evs_lhs != evs_rhs {
                    // SQLite reports "row value misused" for a scalar LHS, but a
                    // dedicated arity error when the LHS is a row value.
                    if evs_lhs == 1 {
                        crate::bail_parse_error!("row value misused");
                    }
                    crate::bail_parse_error!(
                        "IN(...) element has {evs_rhs} term{} - expected {evs_lhs}",
                        if evs_rhs == 1 { "" } else { "s" }
                    );
                }
            }
            1
        }
        Expr::InSelect { .. } => {
            crate::bail_parse_error!("InSelect is not supported in this position")
        }
        Expr::InTable { .. } => {
            crate::bail_parse_error!("InTable is not supported in this position")
        }
        Expr::IsNull(expr) => {
            let evs_expr = expr_vector_size(expr)?;
            if evs_expr != 1 {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Like { lhs, rhs, op, .. } => {
            let evs_lhs = expr_vector_size(lhs)?;
            // MATCH allows multi-column LHS: (col1, col2) MATCH 'query'
            if evs_lhs != 1 && *op != ast::LikeOperator::Match {
                crate::bail_parse_error!("row value misused");
            }
            let evs_rhs = expr_vector_size(rhs)?;
            if evs_rhs != 1 {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Literal(_) => 1,
        Expr::Name(_) => 1,
        Expr::NotNull(expr) => {
            let evs_expr = expr_vector_size(expr)?;
            if evs_expr != 1 {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Parenthesized(exprs) => exprs.len(),
        Expr::Qualified(..) => 1,
        Expr::Raise(..) => 1,
        Expr::Subquery(_) => {
            crate::bail_parse_error!("Scalar subquery is not supported in this context")
        }
        Expr::Unary(_, expr) => {
            let evs_expr = expr_vector_size(expr)?;
            if evs_expr != 1 {
                crate::bail_parse_error!("row value misused");
            }
            1
        }
        Expr::Parameter(_) => 1,
        Expr::SubqueryResult { query_type, .. } => match query_type {
            SubqueryType::Exists { .. } => 1,
            SubqueryType::In { .. } | SubqueryType::Array { .. } => 1,
            SubqueryType::RowValue { num_regs, .. } => *num_regs,
        },
        Expr::Default => 1,
    })
}

/// Whether a comparison or a BETWEEN of `expr`, outside its subqueries, has
/// operands with different numbers of values, as resolveExprStep finds them.
/// As sqlite3ExprVectorSize, it counts the values of a row value or of a
/// subquery, and 1 for any other operand.
pub(crate) fn compares_row_values_of_different_sizes(expr: &Expr) -> bool {
    let size = |operand: &Expr| match unwrap_parens(operand) {
        Ok(Expr::Parenthesized(values)) => values.len(),
        Ok(Expr::SubqueryResult {
            subquery_id: _subquery_id,
            lhs: _lhs,
            not_in: _not_in,
            query_type: SubqueryType::RowValue { num_regs, .. },
        }) => *num_regs,
        _ => 1,
    };
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        found |= match e {
            Expr::Binary(lhs, operator, rhs) if supports_row_value_binary_comparison(operator) => {
                size(lhs) != size(rhs)
            }
            Expr::Between {
                lhs,
                not: _not,
                start,
                end,
            } => size(lhs) != size(start) || size(lhs) != size(end),
            _ => false,
        };
        Ok(if found {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    });
    found
}
