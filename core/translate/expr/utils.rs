use super::*;

pub fn maybe_apply_affinity(col_type: Type, target_register: usize, program: &mut ProgramBuilder) {
    if col_type == Type::Real {
        program.emit_insn(Insn::RealAffinity {
            register: target_register,
        })
    }
}

/// Sanitizes a string literal by removing single quote at front and back
/// and escaping double single quotes
pub fn sanitize_string(input: &str) -> String {
    let inner = &input[1..input.len() - 1];

    // Fast path, avoid replacing.
    if !inner.contains("''") {
        return inner.to_string();
    }

    inner.replace("''", "'")
}

/// The NULL that [as_binary_components] gives as the right-hand side of a
/// null test.
static NULL_LITERAL: ast::Expr = ast::Expr::Literal(ast::Literal::Null);

/// Returns the components of a binary expression
/// e.g. t.x = 5 -> Some((t.x, =, 5))
/// A null test is `x IS NULL` or `x IS NOT NULL`, which SQLite's planner
/// also uses as a constraint (WO_ISNULL).
pub fn as_binary_components(
    expr: &ast::Expr,
) -> Result<Option<(&ast::Expr, ConstraintOperator, &ast::Expr)>> {
    match unwrap_parens(expr)? {
        ast::Expr::IsNull(operand) => null_test_components(operand, ast::Operator::Is),
        ast::Expr::NotNull(operand) => null_test_components(operand, ast::Operator::IsNot),
        ast::Expr::Binary(lhs, operator, rhs)
            if matches!(
                operator,
                ast::Operator::Equals
                    | ast::Operator::NotEquals
                    | ast::Operator::Greater
                    | ast::Operator::Less
                    | ast::Operator::GreaterEquals
                    | ast::Operator::LessEquals
                    | ast::Operator::Is
                    | ast::Operator::IsNot
            ) =>
        {
            // Row-valued binary comparisons are translated directly in expression codegen.
            // They are not safe to expose as scalar binary constraints in optimizer paths.
            if expr_vector_size(lhs)? > 1 || expr_vector_size(rhs)? > 1 {
                return Ok(None);
            }
            Ok(Some((lhs.as_ref(), (*operator).into(), rhs.as_ref())))
        }
        ast::Expr::Like {
            lhs,
            not,
            rhs,
            op: _op,
            escape: _escape,
        } => Ok(Some((
            lhs.as_ref(),
            ConstraintOperator::Like { not: *not },
            rhs.as_ref(),
        ))),
        other => {
            Ok(typed_comparison(other).map(|(lhs, operator, rhs)| (lhs, operator.into(), rhs)))
        }
    }
}

/// `operand IS NULL` or `operand IS NOT NULL` as binary components. A row
/// value has none, as in [as_binary_components].
fn null_test_components(
    operand: &ast::Expr,
    operator: ast::Operator,
) -> Result<Option<(&ast::Expr, ConstraintOperator, &ast::Expr)>> {
    if expr_vector_size(operand)? > 1 {
        return Ok(None);
    }
    Ok(Some((operand, operator.into(), &NULL_LITERAL)))
}

/// The operands and the operator of the comparison `expr`: a binary
/// comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`, IS, IS NOT), or a typed call
/// that gives the same result as one. Each optimizer pass that reads a
/// comparison reads it here, so that it sees both forms.
pub fn as_comparison(expr: &ast::Expr) -> Option<(&ast::Expr, ast::Operator, &ast::Expr)> {
    match expr {
        ast::Expr::Binary(lhs, operator, rhs) if operator.is_comparison() => {
            Some((lhs.as_ref(), *operator, rhs.as_ref()))
        }
        _ => typed_comparison(expr),
    }
}

/// The arguments and the comparison of a typed call that records one.
fn typed_comparison(expr: &ast::Expr) -> Option<(&ast::Expr, ast::Operator, &ast::Expr)> {
    let ast::Expr::TypedCall {
        function: _function,
        args,
        result: _result,
        comparison: Some(operator),
    } = expr
    else {
        return None;
    };
    let [lhs, rhs] = args.as_slice() else {
        unreachable!("a typed call with a comparison has two arguments");
    };
    Some((lhs.as_ref(), *operator, rhs.as_ref()))
}

/// Recursively unwrap parentheses from an expression
/// e.g. (((t.x > 5))) -> t.x > 5
pub fn unwrap_parens(expr: &ast::Expr) -> Result<&ast::Expr> {
    match expr {
        ast::Expr::Column {
            database: _database,
            table: _table,
            column: _column,
            is_rowid_alias: _is_rowid_alias,
        } => Ok(expr),
        ast::Expr::Parenthesized(exprs) => match exprs.len() {
            1 => unwrap_parens(exprs.first().unwrap()),
            _ => Ok(expr), // If the expression is e.g. (x, y), as used in e.g. (x, y) IN (SELECT ...), return as is.
        },
        _ => Ok(expr),
    }
}

/// The name, as written, of `expr` if it is a column reference: `X` in
/// `t.X`, `(X)` or `X COLLATE nocase`.
pub(crate) fn column_reference_name(expr: &ast::Expr) -> Option<&ast::Name> {
    match skip_parens_and_collate(expr) {
        ast::Expr::Id(name)
        | ast::Expr::Qualified(_, name)
        | ast::Expr::DoublyQualified(_, _, name) => Some(name),
        _ => None,
    }
}

/// Returns `(x, not, value)` for `x IS [NOT] TRUE` and `x IS [NOT] FALSE`.
/// `value` is true for TRUE.
pub fn truth_test(expr: &ast::Expr) -> Option<(&ast::Expr, bool, bool)> {
    match expr {
        ast::Expr::BooleanTest {
            expr: operand,
            not,
            value: ast::TruthValue::True,
        } => Some((operand.as_ref(), *not, true)),
        ast::Expr::BooleanTest {
            expr: operand,
            not,
            value: ast::TruthValue::False,
        } => Some((operand.as_ref(), *not, false)),
        _ => None,
    }
}

/// Returns `(x, true)` for `x IS NULL` and `(x, false)` for `x IS NOT NULL`.
/// The parsers write them as IsNull and NotNull. `x IS [NOT] UNKNOWN` is
/// `x IS [NOT] NULL`.
pub fn null_test(expr: &ast::Expr) -> Option<(&ast::Expr, bool)> {
    match unwrap_parens(expr).unwrap_or(expr) {
        ast::Expr::IsNull(operand) => Some((operand.as_ref(), true)),
        ast::Expr::NotNull(operand) => Some((operand.as_ref(), false)),
        // UNKNOWN is the NULL boolean.
        ast::Expr::BooleanTest {
            expr: operand,
            not,
            value: ast::TruthValue::Unknown,
        } => Some((operand.as_ref(), !*not)),
        _ => None,
    }
}

/// Skip parentheses and COLLATE around an expression. SQLite's parser keeps
/// no node for parentheses, and SQLite's sqlite3ExprSkipCollate() skips
/// COLLATE, so `(t.x) COLLATE nocase` names a column like `t.x` does.
pub fn skip_parens_and_collate(mut expr: &ast::Expr) -> &ast::Expr {
    loop {
        match expr {
            ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => expr = &exprs[0],
            ast::Expr::Collate(inner, _) => expr = inner,
            _ => return expr,
        }
    }
}

/// Recursively unwrap parentheses from an owned Expr.
/// Returns how many pairs of parentheses were removed.
pub fn unwrap_parens_owned(expr: ast::Expr) -> Result<(ast::Expr, usize)> {
    let mut paren_count = 0;
    match expr {
        ast::Expr::Parenthesized(mut exprs) => match exprs.len() {
            1 => {
                paren_count += 1;
                let (expr, count) = unwrap_parens_owned(*exprs.pop().unwrap())?;
                paren_count += count;
                Ok((expr, paren_count))
            }
            _ => crate::bail_parse_error!("expected single expression in parentheses"),
        },
        _ => Ok((expr, paren_count)),
    }
}
