use turso_ast::{self as ast, DialectType, FunctionId, TypeId, TypeMod, TypingContext};

use crate::catalog::{Catalog, Rejection};
use crate::operator::{self, UNKNOWN};

/// Why the typer didn't type an expression: it lacks a PostgreSQL rule. It
/// never means PostgreSQL rejects the expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unsupported {
    /// A node kind the typer has no rule for: the name of the kind of
    /// expression, operator or constant.
    Node(&'static str),
    /// A column the engine has no type for.
    ColumnType,
    /// A type name with no pg_type row, or with a modifier or array dimensions.
    TypeName,
    /// The typer cannot choose among the operators `name` for the operand
    /// types: PostgreSQL picks among candidates (oper_select_candidate), and
    /// the typer lacks the coercion rules that the types or a candidate need.
    NoCandidate { name: &'static str },
    /// The candidates for operator `name` are ambiguous. PostgreSQL then
    /// raises an error that names the types, which the typer leaves to the
    /// engine's rules.
    Ambiguous { name: &'static str },
    /// A string literal that the typer cannot read as the type that PostgreSQL
    /// gives it.
    Constant,
    /// A cast pg_cast doesn't list, or whose function takes more than one
    /// argument.
    Cast,
    /// The engine can't run the function PostgreSQL picked.
    NotImplemented,
}

/// Why the typer did not type an expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The typer lacks a rule for the expression.
    Unsupported(Unsupported),
    /// PostgreSQL raises an error for the expression while it analyzes it.
    Rejected(Rejection),
}

impl From<Unsupported> for Error {
    fn from(unsupported: Unsupported) -> Self {
        Error::Unsupported(unsupported)
    }
}

/// Types the bound expression `expr` by the PostgreSQL 18 rules (transformExpr
/// in parse_expr.c). Returns the typed expression and its type. Constants
/// become TypedConst; operators and casts become TypedCall of the function
/// PostgreSQL runs. A string literal has the type unknown, which the operator
/// that holds it converts to the type of its operand. If any node is
/// unsupported, so is the whole expression.
pub fn type_expr(
    expr: &ast::Expr,
    catalog: &dyn Catalog,
    context: &dyn TypingContext,
) -> Result<(ast::Expr, DialectType), Error> {
    let typer = Typer { catalog, context };
    typer.typed(expr)
}

/// The contexts in which PostgreSQL converts a value to another type
/// (CoercionContext in primnodes.h).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
// FIXME(pg-catalog): an input of type unknown, a domain and a polymorphic
// type are not handled. The typer gives no such types.
pub fn common_type(inputs: &[DialectType], catalog: &dyn Catalog) -> Option<DialectType> {
    let (first, rest) = inputs.split_first()?;
    if rest.iter().all(|ty| ty == first) {
        return Some(*first);
    }
    let mut common = first.id;
    let (mut category, mut preferred) = catalog.type_category(common.0)?;
    for ty in rest {
        if ty.id == common {
            continue;
        }
        let (next_category, next_preferred) = catalog.type_category(ty.id.0)?;
        if next_category != category {
            return None;
        }
        if !preferred
            && can_coerce_implicitly(common, ty.id, catalog)
            && !can_coerce_implicitly(ty.id, common, catalog)
        {
            common = ty.id;
            category = next_category;
            preferred = next_preferred;
        }
    }
    // Inputs of different types give no type modifier (select_common_typmod).
    Some(type_of_oid(common.0))
}

struct Typer<'a> {
    catalog: &'a dyn Catalog,
    context: &'a dyn TypingContext,
}

impl Typer<'_> {
    fn typed(&self, expr: &ast::Expr) -> Result<(ast::Expr, DialectType), Error> {
        match expr {
            // A node that the typer wrote keeps its type.
            ast::Expr::TypedConst { ty, .. } => Ok((expr.clone(), *ty)),
            ast::Expr::TypedCall { result, .. } => Ok((expr.clone(), type_of_oid(result.0))),
            ast::Expr::Literal(ast::Literal::Numeric(text)) => {
                let ty = self.builtin(integer_constant_type(text)?)?;
                let value = ast::Literal::Numeric(text.clone());
                Ok((ast::Expr::TypedConst { value, ty }, ty))
            }
            ast::Expr::Column { table, column, .. } => {
                let ty = self
                    .context
                    .column_type(*table, *column)
                    .ok_or(Unsupported::ColumnType)?;
                Ok((expr.clone(), ty))
            }
            // PostgreSQL has no node for parentheses.
            ast::Expr::Parenthesized(items) if items.len() == 1 => self.typed(&items[0]),
            ast::Expr::Binary(left, op, right) => {
                let name = binary_operator_name(op).ok_or_else(|| Unsupported::Node(op.into()))?;
                let left = self.typed(left)?;
                let right = self.typed(right)?;
                self.operator(name, Some(left), right)
            }
            ast::Expr::Unary(op, operand) => {
                let name = prefix_operator_name(op).ok_or_else(|| Unsupported::Node(op.into()))?;
                let operand = self.typed(operand)?;
                self.operator(name, None, operand)
            }
            ast::Expr::Cast {
                expr: operand,
                type_name: Some(type_name),
            } => {
                let target = self.named_type(type_name)?;
                let operand = self.typed(operand)?;
                self.cast(operand, target)
            }
            ast::Expr::Literal(ast::Literal::String(_) | ast::Literal::Null) => {
                Ok((expr.clone(), type_of_oid(UNKNOWN)))
            }
            ast::Expr::Literal(literal) => Err(Unsupported::Node(literal.into()).into()),
            _ => Err(Unsupported::Node(expr.into()).into()),
        }
    }

    /// The operator `name` that PostgreSQL chooses for the operand types (oper
    /// and left_oper in parse_oper.c), as a call of its function with the
    /// operands converted to the types of its row (make_op).
    fn operator(
        &self,
        name: &'static str,
        left: Option<(ast::Expr, DialectType)>,
        right: (ast::Expr, DialectType),
    ) -> Result<(ast::Expr, DialectType), Error> {
        let left_type = left.as_ref().map(|(_, ty)| ty.id.0);
        let row = operator::choose(name, left_type, right.1.id.0, self.catalog)?;
        let args = left
            .into_iter()
            .chain([right])
            .zip(row.left.into_iter().chain([row.right]))
            .map(|((expr, ty), wanted)| self.operand(expr, ty, wanted))
            .collect::<Result<Vec<_>, _>>()?;
        let call = call(
            row.function,
            args,
            row.result,
            self.catalog.comparison(row.oid),
            self.context,
        )?;
        Ok((call, type_of_oid(row.result)))
    }

    /// An operand `expr` of type `ty`, converted to the type `wanted` that a
    /// function takes (coerce_type).
    fn operand(&self, expr: ast::Expr, ty: DialectType, wanted: u32) -> Result<ast::Expr, Error> {
        coerce(
            expr,
            ty,
            type_of_oid(wanted),
            Coercion::Implicit,
            self.catalog,
            self.context,
        )
    }

    /// A CAST of `operand` to `target`.
    fn cast(
        &self,
        operand: (ast::Expr, DialectType),
        target: DialectType,
    ) -> Result<(ast::Expr, DialectType), Error> {
        let expr = coerce(
            operand.0,
            operand.1,
            target,
            Coercion::Explicit,
            self.catalog,
            self.context,
        )?;
        Ok((expr, target))
    }

    /// The type that a written type name stands for, as the catalog finds it.
    fn named_type(&self, type_name: &ast::Type) -> Result<DialectType, Unsupported> {
        if type_name.size.is_some() || type_name.array_dimensions > 0 {
            return Err(Unsupported::TypeName);
        }
        self.builtin(&type_name.name)
    }

    fn builtin(&self, name: &str) -> Result<DialectType, Unsupported> {
        type_named(name, self.catalog).ok_or(Unsupported::TypeName)
    }
}

/// The type named `name` (without a modifier), as `catalog` finds it.
fn type_named(name: &str, catalog: &dyn Catalog) -> Option<DialectType> {
    catalog.type_oid(name).map(type_of_oid)
}

/// Whether PostgreSQL converts a value of type `from` to `to` without a
/// written cast (can_coerce_type with COERCION_IMPLICIT).
// FIXME(pg-catalog): for the base types that the typer gives, a pg_cast row
// decides. Domains, arrays and polymorphic types need the other rules of
// find_coercion_pathway.
pub(crate) fn can_coerce_implicitly(from: TypeId, to: TypeId, catalog: &dyn Catalog) -> bool {
    catalog
        .cast(from.0, to.0)
        .is_some_and(|row| row.context == 'i')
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
) -> Result<ast::Expr, Error> {
    if from == to {
        return Ok(expr);
    }
    if to.modifier != TypeMod::NONE {
        return Err(Unsupported::Cast.into());
    }
    if from.id == to.id {
        return Ok(expr);
    }
    if from.id.0 == UNKNOWN {
        return constant(expr, to, catalog);
    }
    let allowed: &[char] = match context {
        Coercion::Implicit => &['i'],
        Coercion::Assignment => &['i', 'a'],
        Coercion::Explicit => &['i', 'a', 'e'],
    };
    let row = catalog
        .cast(from.id.0, to.id.0)
        .filter(|row| allowed.contains(&row.context))
        .filter(|row| row.method == 'f')
        .filter(|row| {
            catalog
                .function(row.function)
                .is_some_and(|f| f.arg_count == 1 && f.result == to.id.0)
        })
        .ok_or(Unsupported::Cast)?;
    Ok(call(row.function, vec![expr], to.id.0, None, engine)?)
}

/// A constant of unknown type, a string literal or NULL, as a constant of the
/// type `to` (the constant case of coerce_type): the input function of the
/// type reads the text of a string literal, and NULL is the null of the type.
fn constant(expr: ast::Expr, to: DialectType, catalog: &dyn Catalog) -> Result<ast::Expr, Error> {
    if catalog
        .type_category(to.id.0)
        .is_none_or(|(category, _)| category == 'P')
    {
        return Err(Unsupported::Constant.into());
    }
    let value = match &expr {
        ast::Expr::Literal(ast::Literal::Null) => ast::Literal::Null,
        ast::Expr::Literal(ast::Literal::String(quoted)) => {
            let text = unquote(quoted).ok_or(Unsupported::Constant)?;
            catalog
                .constant(to.id.0, &text)
                .map_err(Error::Rejected)?
                .ok_or(Unsupported::Constant)?
        }
        _ => return Err(Unsupported::Constant.into()),
    };
    Ok(ast::Expr::TypedConst { value, ty: to })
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
    Ok(ast::Expr::TypedCall {
        function,
        args: args.into_iter().map(Box::new).collect(),
        result: TypeId(result),
        comparison,
    })
}

/// The text of an engine string literal, which keeps its quotes.
pub fn unquote(quoted: &str) -> Option<String> {
    let inner = quoted.strip_prefix('\'')?.strip_suffix('\'')?;
    Some(inner.replace("''", "'"))
}

/// The type of an integer constant (make_const in parse_node.c): int4 if it
/// fits in 32 bits, else int8. Larger numbers are numeric, which the typer
/// doesn't support yet.
fn integer_constant_type(text: &str) -> Result<&'static str, Unsupported> {
    match text.parse::<i64>() {
        Ok(value) if i32::try_from(value).is_ok() => Ok("int4"),
        Ok(_) => Ok("int8"),
        Err(_) => Err(Unsupported::Node("Numeric")),
    }
}

/// The PostgreSQL name of a Turso AST operator.
fn binary_operator_name(op: &ast::Operator) -> Option<&'static str> {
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

fn prefix_operator_name(op: &ast::UnaryOperator) -> Option<&'static str> {
    match op {
        ast::UnaryOperator::Negative => Some("-"),
        ast::UnaryOperator::Positive => Some("+"),
        ast::UnaryOperator::BitwiseNot => Some("~"),
        ast::UnaryOperator::Not | ast::UnaryOperator::StripAffinity => None,
    }
}

fn type_of_oid(oid: u32) -> DialectType {
    DialectType {
        id: TypeId(oid),
        modifier: TypeMod::NONE,
    }
}
