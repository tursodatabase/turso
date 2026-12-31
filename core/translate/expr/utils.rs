use super::*;

/// Converts an integer read from `column` to a real when the column has SQLite's REAL type. A
/// typed dialect column keeps the stored value, because only the dialect's functions convert it.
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
        _ => Ok(None),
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
        _ => None,
    }
}

/// The operator, operands and collation of `expr`, when it is a typed dialect's binary
/// operator call.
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

/// `scalar op ANY (ARRAY[element, ...])`, which is how a typed dialect writes `scalar IN (element,
/// ...)`.
pub(crate) struct TypedAnyOfList<'a> {
    pub(super) operator: ast::OperatorId,
    pub(super) scalar: &'a ast::Expr,
    pub(super) elements: &'a [ast::Expr],
    /// The collation that the operator's function uses.
    pub(super) input_collation: ast::CollationId,
}

/// The parts of `expr` when it is `scalar op ANY (ARRAY[element, ...])` with a 1-D array.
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

/// The left operand and the values of an IN list: SQLite's `x IN (value, ...)`, or the form that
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

/// Returns the fields of the left side of `lhs IN (subquery)`, or `lhs` alone.
/// Example: `a` and `b` for `(a, b)`, or for the typed row node of `ROW(a, b)`.
pub(crate) fn in_operand_columns(lhs: &ast::Expr) -> Result<Vec<&ast::Expr>> {
    Ok(match unwrap_parens(lhs)? {
        ast::Expr::Parenthesized(exprs) => exprs.iter().map(|e| e.as_ref()).collect(),
        ast::Expr::Typed(node) => match node.as_ref() {
            ast::Typed::Row { args, .. } => args.iter().collect(),
            _ => vec![lhs],
        },
        expr => vec![expr],
    })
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

/// A test of the truth of a value, such as `x IS NOT TRUE`.
pub(super) struct TruthTest<'e> {
    pub(super) operand: &'e ast::Expr,
    pub(super) result_when_true: bool,
    pub(super) result_when_null: bool,
}

/// `None` if `expr` is not a truth test. The PostgreSQL frontend has a node of
/// its own for truth tests.
pub(super) fn truth_test(expr: &ast::Expr) -> Option<TruthTest<'_>> {
    use ast::BooleanTest::*;
    let (operand, is_not, value) = match expr {
        ast::Expr::Binary(operand, op @ (ast::Operator::Is | ast::Operator::IsNot), literal) => {
            let is_not = *op == ast::Operator::IsNot;
            (operand.as_ref(), is_not, truth_test_rhs(literal)?)
        }
        ast::Expr::Typed(typed) => match typed.as_ref() {
            ast::Typed::BooleanTest { arg, test } => match test {
                IsTrue => (arg, false, true),
                IsNotTrue => (arg, true, true),
                IsFalse => (arg, false, false),
                IsNotFalse => (arg, true, false),
                IsUnknown | IsNotUnknown => return None,
            },
            _ => return None,
        },
        _ => return None,
    };
    Some(TruthTest {
        operand,
        result_when_true: value != is_not,
        result_when_null: is_not,
    })
}

/// If the right-hand side of `IS` / `IS NOT` is the TRUE or FALSE keyword —
/// possibly inside parentheses or under COLLATE — return its boolean value.
/// `x IS TRUE` and friends then test the truth of x instead of comparing
/// values. SQLite behaves the same way: it resolves the keyword after
/// skipping COLLATE, and its grammar collapses parentheses (resolve.c,
/// `sqlite3ExprSkipCollateAndLikely`). A unary `+` blocks the keyword there
/// too, so `x IS +TRUE` stays an ordinary comparison with 1.
///
/// The FALSE or TRUE of `f(a) IN ()` is no keyword for SQLite: its parser
/// keeps an operand that calls a function and builds `false AND f(a)`, so
/// `x IS (f(a) IN ())` compares x with 0.
///
/// Every place that decides "is this a truth test?" — the expression
/// evaluator, the condition emitter, and the index-seek guard in the
/// optimizer — must call this one function, so they cannot drift apart.
pub fn truth_test_rhs(expr: &ast::Expr) -> Option<bool> {
    match skip_parens_and_collate(expr) {
        ast::Expr::Literal(ast::Literal::True(spelling) | ast::Literal::False(spelling))
            if spelling.sqlite_keeps_operand() =>
        {
            None
        }
        ast::Expr::Literal(ast::Literal::True(_)) => Some(true),
        ast::Expr::Literal(ast::Literal::False(_)) => Some(false),
        _ => None,
    }
}

/// `default`, a column DEFAULT, as a statement computes it for a row. SQLite
/// does not resolve the names of a DEFAULT, so there no IS tests the truth of
/// a value (see [truth_test_rhs]): in `DEFAULT (2 IS TRUE)`, IS compares 2
/// with TRUE, which is 1. So a TRUE or a FALSE on the right of IS or IS NOT,
/// as a word or as the constant of `x IN ()`, is the number 1 or 0 here, as
/// in SQLite.
pub(crate) fn default_for_row(default: &ast::Expr) -> Result<std::borrow::Cow<'_, ast::Expr>> {
    let mut compares_true_or_false = false;
    walk_expr(default, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Binary(_, ast::Operator::Is | ast::Operator::IsNot, rhs) = expr {
            compares_true_or_false |= matches!(
                skip_parens_and_collate(rhs),
                ast::Expr::Literal(ast::Literal::True(_) | ast::Literal::False(_))
            );
        }
        Ok(WalkControl::Continue)
    })?;
    if !compares_true_or_false {
        return Ok(std::borrow::Cow::Borrowed(default));
    }
    let mut default = default.clone();
    walk_expr_mut(
        &mut default,
        &mut |expr: &mut ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::Binary(_, ast::Operator::Is | ast::Operator::IsNot, rhs) = expr {
                let literal = skip_parens_and_collate_mut(rhs);
                let number = match literal {
                    ast::Expr::Literal(ast::Literal::True(_)) => "1",
                    ast::Expr::Literal(ast::Literal::False(_)) => "0",
                    _ => return Ok(WalkControl::Continue),
                };
                *literal = ast::Expr::Literal(ast::Literal::Numeric(number.to_string()));
            }
            Ok(WalkControl::Continue)
        },
    )?;
    Ok(std::borrow::Cow::Owned(default))
}

/// [skip_parens_and_collate] of a mutable expression.
fn skip_parens_and_collate_mut(expr: &mut ast::Expr) -> &mut ast::Expr {
    let skips = match expr {
        ast::Expr::Parenthesized(exprs) => exprs.len() == 1,
        ast::Expr::Collate(..) => true,
        _ => false,
    };
    if !skips {
        return expr;
    }
    match expr {
        ast::Expr::Parenthesized(exprs) => skip_parens_and_collate_mut(&mut exprs[0]),
        ast::Expr::Collate(inner, _) => skip_parens_and_collate_mut(inner),
        _ => unreachable!("only parentheses with one expression and COLLATE are skipped"),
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
