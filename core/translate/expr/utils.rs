use super::*;

/// Converts an integer that was read from `column` into `target_register` to
/// a real, when the column has the REAL type of SQLite. A column with a type
/// of a dialect that types keeps the value as it is stored: only code of the
/// dialect converts it.
pub fn maybe_apply_affinity(column: &Column, target_register: usize, program: &mut ProgramBuilder) {
    if column.value_type().is_none() && column.ty() == Type::Real {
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

/// Returns the components of a binary expression
/// e.g. t.x = 5 -> Some((t.x, =, 5))
pub fn as_binary_components(
    expr: &ast::Expr,
) -> Result<Option<(&ast::Expr, ConstraintOperator, &ast::Expr)>> {
    match unwrap_parens(expr)? {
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

/// The operator, the two operands and the collation that the function of the
/// operator uses, when `expr` is a call of a binary operator of a dialect
/// that types.
pub(crate) fn as_typed_operator(
    expr: &ast::Expr,
) -> Option<(ast::OperatorId, &ast::Expr, &ast::Expr, ast::CollationId)> {
    let ast::Expr::Typed(typed) = expr else {
        return None;
    };
    match typed.as_ref() {
        ast::Typed::Op {
            operator,
            args,
            input_collation,
            ..
        } => match args.as_slice() {
            [lhs, rhs] => Some((*operator, lhs, rhs, *input_collation)),
            _ => None,
        },
        _ => None,
    }
}

/// `scalar operator ANY (ARRAY[element, ...])` of a dialect that types, which
/// is how such a dialect writes `scalar IN (element, ...)`.
pub(crate) struct TypedAnyOfList<'a> {
    pub(super) operator: ast::OperatorId,
    pub(super) scalar: &'a ast::Expr,
    pub(super) elements: &'a [ast::Expr],
    /// The collation that the function of the operator uses.
    pub(super) input_collation: ast::CollationId,
}

/// The parts of `expr` when it is `scalar operator ANY (ARRAY[element, ...])`
/// with an array of one dimension.
pub(crate) fn as_typed_any_of_list(expr: &ast::Expr) -> Option<TypedAnyOfList<'_>> {
    let ast::Expr::Typed(typed) = expr else {
        return None;
    };
    let ast::Typed::ScalarArrayOp {
        operator,
        any: true,
        scalar,
        array: ast::Expr::Typed(array),
        input_collation,
        ..
    } = typed.as_ref()
    else {
        return None;
    };
    match array.as_ref() {
        ast::Typed::Array {
            elements,
            multidims: false,
            ..
        } => Some(TypedAnyOfList {
            operator: *operator,
            scalar,
            elements,
            input_collation: *input_collation,
        }),
        _ => None,
    }
}

/// The left operand and the values of `expr` when it is an IN list: the
/// `x IN (value, ...)` of the engine, or the form that
/// [as_typed_any_of_list] reads.
pub(crate) fn in_list_operands(expr: &ast::Expr) -> Option<(&ast::Expr, Vec<&ast::Expr>)> {
    match expr {
        // The caller reads NOT from its constraint.
        ast::Expr::InList {
            lhs,
            not: _not,
            rhs,
        } => Some((
            lhs.as_ref(),
            rhs.iter().map(|value| value.as_ref()).collect(),
        )),
        _ => as_typed_any_of_list(expr).map(|list| (list.scalar, list.elements.iter().collect())),
    }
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

/// If the right-hand side of `IS` / `IS NOT` is the TRUE or FALSE keyword —
/// possibly inside parentheses or under COLLATE — return its boolean value.
/// `x IS TRUE` and friends then test the truth of x instead of comparing
/// values. SQLite behaves the same way: it resolves the keyword after
/// skipping COLLATE, and its grammar collapses parentheses (resolve.c,
/// `sqlite3ExprSkipCollateAndLikely`). A unary `+` blocks the keyword there
/// too, so `x IS +TRUE` stays an ordinary comparison with 1.
///
/// Every place that decides "is this a truth test?" — the expression
/// evaluator, the condition emitter, and the index-seek guard in the
/// optimizer — must call this one function, so they cannot drift apart.
pub fn truth_test_rhs(expr: &ast::Expr) -> Option<bool> {
    match skip_parens_and_collate(expr) {
        ast::Expr::Literal(ast::Literal::True) => Some(true),
        ast::Expr::Literal(ast::Literal::False) => Some(false),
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
