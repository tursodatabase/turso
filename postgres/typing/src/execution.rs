use turso_ast::{self as ast, DialectType, FunctionId, TypeId, TypeMod, TypingContext};

use crate::catalog::Catalog;
use crate::resolve::{self, ResolveError};
use crate::{analyze_expr, Inputs, Kind, TypedExpr};

/// Why the typer didn't type an expression: it lacks a PostgreSQL rule. It
/// never means PostgreSQL rejects the expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unsupported {
    Resolution(resolve::Reason),
    /// A node kind the typer has no rule for: the name of the kind of
    /// expression, operator or constant.
    Node(&'static str),
    /// A column the engine has no type for.
    ColumnType,
    /// A type name with no pg_type row, or with a modifier or array dimensions.
    TypeName,
    /// A cast pg_cast doesn't list, or whose function takes more than one
    /// argument.
    Cast,
    /// The engine can't run the function PostgreSQL picked.
    NotImplemented,
    /// A call of a function. The typer checks that a row of pg_proc takes the
    /// arguments, and the engine runs the call by its name.
    Call,
}

/// Why the typer gave no type to an expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The typer lacks a PostgreSQL rule.
    Unsupported(Unsupported),
    /// PostgreSQL raises this error while it analyzes the expression.
    Rejected(ResolveError),
}

impl From<Unsupported> for Error {
    fn from(unsupported: Unsupported) -> Self {
        Error::Unsupported(unsupported)
    }
}

/// Compatibility entry point for the execution frontend. Analysis alone
/// uses [analyze_expr] or [crate::Typer]. Only rewrite nodes the existing
/// engine can run with the selected PostgreSQL types.
pub fn type_expr(
    expr: &ast::Expr,
    catalog: &dyn Catalog,
    context: &dyn TypingContext,
) -> Result<(ast::Expr, DialectType), Error> {
    // Execution translation can already have lowered a resolved function.
    // Its inputs can contain engine names that have no pg_proc entry.
    if let ast::Expr::TypedCall { result, .. } = expr {
        return Ok((expr.clone(), type_of_oid(result.0)));
    }
    let engine = Lowering { catalog, context };
    engine.check_shape(expr, false)?;
    let typed = analyze_expr(
        expr,
        catalog,
        Inputs {
            bound: Some(context),
            ..Default::default()
        },
    );
    match typed {
        Ok(tree) => Ok((engine.lower(expr, &tree)?, tree.ty)),
        Err(Error::Rejected(
            e @ (ResolveError::NoMatch { .. } | ResolveError::Ambiguous { .. }),
        )) => Err(Error::Rejected(e)),
        // Leave the legacy diagnostics for non-executable operators and casts.
        Err(Error::Rejected(_)) => Err(Unsupported::Cast.into()),
        Err(e) => Err(e),
    }
}

/// The contexts in which PostgreSQL converts a value to another type
/// (CoercionContext in primnodes.h).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Coercion {
    /// Without a written cast, as an operand or a column of a UNION.
    Implicit,
    /// To the type of the column that the value is stored in.
    Assignment,
    /// A written CAST.
    Explicit,
}

/// The common type of inputs of types `inputs`, as PostgreSQL chooses it for a
/// column of a UNION or a VALUES list (select_common_type in
/// parse_coerce.c). None when PostgreSQL finds none; it then raises an error,
/// which the typer leaves to the engine's rules.
pub fn common_type(inputs: &[DialectType], catalog: &dyn Catalog) -> Option<DialectType> {
    let ids = inputs.iter().map(|t| i64::from(t.id.0)).collect::<Vec<_>>();
    let oid = resolve::generic::common_oid(catalog, &ids).ok()??;
    if inputs
        .iter()
        .all(|t| t == &inputs[0] && i64::from(t.id.0) == oid)
    {
        Some(inputs[0])
    } else {
        Some(type_of_oid(oid as u32))
    }
}

struct Lowering<'a> {
    catalog: &'a dyn Catalog,
    context: &'a dyn TypingContext,
}
impl Lowering<'_> {
    /// Keep the frontend's old rewrite boundary. In particular, user SQL
    /// functions are inlined after binding and their rows are absent from
    /// the catalog supplied by the execution hook.
    fn check_shape(&self, expr: &ast::Expr, argument: bool) -> Result<(), Unsupported> {
        use ast::Expr;
        match expr {
            Expr::TypedConst { .. } | Expr::TypedCall { .. } | Expr::Column { .. } => Ok(()),
            Expr::Literal(ast::Literal::Numeric(n)) if n.parse::<i64>().is_ok() => Ok(()),
            Expr::Literal(
                ast::Literal::String(_)
                | ast::Literal::Null
                | ast::Literal::True
                | ast::Literal::False,
            ) if argument => Ok(()),
            Expr::Literal(l) => Err(Unsupported::Node(l.into())),
            Expr::Parenthesized(items) if items.len() == 1 => self.check_shape(&items[0], argument),
            Expr::Unary(op, e) if prefix_operator_name(op).is_some() => self.check_shape(e, false),
            Expr::Binary(l, op, r) if binary_operator_name(op).is_some() => {
                self.check_shape(l, false)?;
                self.check_shape(r, false)
            }
            Expr::Unary(op, _) => Err(Unsupported::Node(op.into())),
            Expr::Binary(_, op, _) => Err(Unsupported::Node(op.into())),
            Expr::Cast {
                binding: _,
                expr,
                type_name: Some(t),
            } => {
                if t.size.is_some() || t.is_array() || self.catalog.type_oid(&t.name).is_none() {
                    return Err(Unsupported::TypeName);
                }
                self.check_shape(expr, argument)
            }
            Expr::FunctionCall {
                name,
                args,
                distinctness: None,
                order_by,
                within_group,
                filter_over,
                ..
            } if !argument
                && order_by.is_empty()
                && within_group.is_empty()
                && filter_over.filter_clause.is_none()
                && filter_over.over_clause.is_none() =>
            {
                if self.catalog.pg_proc(name.as_str()).is_empty()
                    || self.context.is_sql_function_call(name.as_str(), args.len())
                {
                    return Err(Unsupported::Call);
                }
                for e in args {
                    self.check_shape(e, true)?
                }
                Ok(())
            }
            _ => Err(Unsupported::Node(expr.into())),
        }
    }

    fn lower(&self, expr: &ast::Expr, node: &TypedExpr) -> Result<ast::Expr, Unsupported> {
        use ast::Expr;
        match expr {
            Expr::Column { .. } | Expr::TypedConst { .. } | Expr::TypedCall { .. } => {
                Ok(expr.clone())
            }
            Expr::Parenthesized(items) => self.lower(&items[0], node),
            Expr::Literal(value) => Ok(Expr::TypedConst {
                value: value.clone(),
                ty: node.ty,
            }),
            Expr::Cast {
                binding: _,
                expr,
                type_name: Some(name),
            } => {
                if self.catalog.type_oid(&name.name) != Some(node.ty.id.0) {
                    return Err(Unsupported::Cast);
                }
                if matches!(node.kind, Kind::Coerce(_)) {
                    let input = &node.children[0];
                    let operand = self.lower(expr, input)?;
                    coerce(
                        operand,
                        input.ty,
                        node.ty,
                        Coercion::Explicit,
                        self.catalog,
                        self.context,
                    )
                } else {
                    self.lower(expr, node)
                }
            }
            Expr::Unary(..) | Expr::Binary(..) => {
                let Kind::Operator { oid, function, .. } = node.kind else {
                    return Err(Unsupported::Node("operator"));
                };
                let inputs = match expr {
                    Expr::Binary(l, _, r) => vec![l, r],
                    Expr::Unary(_, e) => vec![e],
                    _ => unreachable!(),
                };
                let mut args = vec![];
                for (e, child) in inputs.into_iter().zip(&node.children) {
                    let mut operand = e.as_ref();
                    while let Expr::Parenthesized(items) = operand {
                        operand = &items[0];
                    }
                    if matches!(child.kind, Kind::Coerce(_))
                        && !matches!(operand, Expr::Cast { .. })
                    {
                        return Err(Unsupported::Cast);
                    }
                    args.push(self.lower(e, child)?);
                }
                call(
                    function,
                    args,
                    node.ty.id.0,
                    self.catalog.comparison(oid),
                    self.context,
                )
            }
            _ => Err(Unsupported::Call),
        }
    }
}

/// `expr`, of type `from`, converted to `to` as PostgreSQL does in `context`
/// (coerce_type in parse_coerce.c). A conversion to the type of the value
/// changes nothing. Other conversions run the function of their pg_cast row,
/// when `context` allows the row and the function returns `to`.
// FIXME(pg-catalog): a cast to a type with a modifier, a binary-compatible
// cast (castmethod b), a cast through the input and output functions
// (castmethod i), a function that also takes the type modifier
// (build_coercion_expression), and a function whose result coerce_type
// relabels as `to` (such as int4(int2) for int2 to oid) are not supported.
pub fn coerce(
    expr: ast::Expr,
    from: DialectType,
    to: DialectType,
    context: Coercion,
    catalog: &dyn Catalog,
    engine: &dyn TypingContext,
) -> Result<ast::Expr, Unsupported> {
    if from == to {
        return Ok(expr);
    }
    if to.modifier != TypeMod::NONE {
        return Err(Unsupported::Cast);
    }
    if from.id == to.id {
        return Ok(expr);
    }
    let row = catalog
        .pg_cast(i64::from(from.id.0), i64::from(to.id.0))
        .filter(|row| context >= row.context)
        .ok_or(Unsupported::Cast)?;
    let resolve::CastMethod::Function(oid) = row.method else {
        return Err(Unsupported::Cast);
    };
    let oid = oid as u32;
    if !catalog
        .function(oid)
        .is_some_and(|f| f.arg_count == 1 && f.result == to.id.0)
    {
        return Err(Unsupported::Cast);
    }
    // A CASE or a register can have no annotation of its own after
    // lowering. Its source OID was checked against pg_cast above.
    let function = FunctionId(oid);
    if !engine.has_function(function, 1) {
        return Err(Unsupported::NotImplemented);
    }
    Ok(ast::Expr::typed_call(
        function,
        vec![Box::new(expr)],
        to.id,
        None,
    ))
}

/// A call of pg_proc row `function`, when the engine runs it. `comparison`
/// is the engine's comparison operator that gives the same result.
fn call(
    function: u32,
    args: Vec<ast::Expr>,
    result: u32,
    comparison: Option<ast::Operator>,
    engine: &dyn TypingContext,
) -> Result<ast::Expr, Unsupported> {
    let function = FunctionId(function);
    if !engine.has_function(function, args.len()) {
        return Err(Unsupported::NotImplemented);
    }
    assert!(
        args.iter().all(|arg| matches!(
            arg,
            ast::Expr::TypedConst { .. }
                | ast::Expr::Cast {
                    binding: Some(_),
                    ..
                }
                | ast::Expr::TypedCall { .. }
                | ast::Expr::Column { .. }
                | ast::Expr::Register { .. }
                | ast::Expr::FunctionCall {
                    schema_expr: ast::CallBinding {
                        result: Some(_),
                        ..
                    },
                    ..
                }
                | ast::Expr::FunctionCallStar {
                    schema_expr: ast::CallBinding {
                        result: Some(_),
                        ..
                    },
                    ..
                }
        )),
        "an operator has an untyped argument"
    );
    Ok(ast::Expr::typed_call(
        function,
        args.into_iter().map(Box::new).collect(),
        TypeId(result),
        comparison,
    ))
}

/// The PostgreSQL name of a Turso AST operator.
pub(crate) fn binary_operator_name(op: &ast::Operator) -> Option<&'static str> {
    use ast::Operator;
    Some(match op {
        Operator::Add => "+",
        Operator::Subtract => "-",
        Operator::Multiply => "*",
        Operator::Divide => "/",
        Operator::Modulus => "%",
        Operator::BitwiseAnd => "&",
        Operator::BitwiseOr => "|",
        Operator::LeftShift => "<<",
        Operator::RightShift => ">>",
        Operator::Equals => "=",
        Operator::NotEquals => "<>",
        Operator::Less => "<",
        Operator::LessEquals => "<=",
        Operator::Greater => ">",
        Operator::GreaterEquals => ">=",
        _ => return None,
    })
}

pub(crate) fn prefix_operator_name(op: &ast::UnaryOperator) -> Option<&'static str> {
    match op {
        ast::UnaryOperator::Negative => Some("-"),
        ast::UnaryOperator::Positive => Some("+"),
        ast::UnaryOperator::BitwiseNot => Some("~"),
        ast::UnaryOperator::Not | ast::UnaryOperator::TruthTest { .. } => None,
    }
}

fn type_of_oid(oid: u32) -> DialectType {
    DialectType {
        id: TypeId(oid),
        modifier: TypeMod::NONE,
    }
}
