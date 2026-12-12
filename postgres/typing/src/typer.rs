use std::cell::RefCell;
use std::num::NonZeroU32;

use turso_ast::{self as ast, DialectType, FunctionId, TypeId, TypeMod, TypingContext};

use crate::catalog::Catalog;
use crate::resolve::{self, ArgType, Resolution, ResolveError};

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
    /// No operator `name` matches the operand types `left` and `right` (pg_type
    /// oids) exactly. PostgreSQL then picks among candidates
    /// (oper_select_candidate); the typer doesn't yet.
    NoExactOperator {
        name: &'static str,
        left: Option<u32>,
        right: u32,
    },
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

/// Types the bound expression `expr` by the PostgreSQL 18 rules (transformExpr
/// in parse_expr.c). Returns the typed expression and its type. Constants
/// become TypedConst; operators and casts become TypedCall of the function
/// PostgreSQL runs. If any node is unsupported, so is the whole expression.
/// An expression that PostgreSQL rejects gives [Error::Rejected].
pub fn type_expr(
    expr: &ast::Expr,
    catalog: &dyn Catalog,
    context: &dyn TypingContext,
) -> Result<(ast::Expr, DialectType), Error> {
    let typer = Typer {
        catalog,
        context,
        declared: RefCell::default(),
    };
    let typed = typer.typed(expr)?;
    for (index, ty) in typer.declared.take() {
        context.declare_parameter(index, ty);
    }
    Ok(typed)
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

/// A typed expression and its type.
type Typed = (ast::Expr, DialectType);

struct Typer<'a> {
    catalog: &'a dyn Catalog,
    context: &'a dyn TypingContext,
    /// The types that this expression gave to parameters that no expression
    /// before it typed.
    declared: RefCell<Vec<(NonZeroU32, DialectType)>>,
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
            ast::Expr::Parameter(parameter) => {
                if let Some(ty) = self.first_type(parameter) {
                    return self.declare(expr, ty);
                }
                // FIXME(pg-catalog): PostgreSQL types a parameter wherever
                // it is coerced: an INSERT or UPDATE value, IN, COALESCE and
                // a function argument. The typer types only the operand of a
                // binary operator and the operand of a cast, and the engine
                // guesses the type of any other parameter from its text.
                let ty = parameter
                    .custom_type()
                    .ok_or(Unsupported::Node("Parameter"))?;
                Ok((expr.clone(), self.named_type(ty)?))
            }
            ast::Expr::Binary(left, op, right) => {
                let name = binary_operator_name(op).ok_or_else(|| Unsupported::Node(op.into()))?;
                let (left, right) = self.operands(left, right)?;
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
                if self.is_unknown(operand) {
                    return self.declare(operand, target);
                }
                let operand = self.typed(operand)?;
                self.cast(operand, target)
            }
            // An aggregate or a window call has its own rules: the engine runs it.
            ast::Expr::FunctionCall {
                name,
                distinctness: None,
                args,
                order_by,
                within_group,
                filter_over,
                ..
            } if order_by.is_empty()
                && within_group.is_empty()
                && filter_over.filter_clause.is_none()
                && filter_over.over_clause.is_none() =>
            {
                self.function_call(name.as_str(), args)?;
                Err(Unsupported::Call.into())
            }
            ast::Expr::Literal(literal) => Err(Unsupported::Node(literal.into()).into()),
            _ => Err(Unsupported::Node(expr.into()).into()),
        }
    }

    /// The two operands of a binary operator. An operand that is a parameter
    /// of unknown type is assumed to have the type of the other operand, as
    /// binary_oper_exact in parse_oper.c does. The operator lookup that
    /// follows decides whether PostgreSQL accepts the assumption.
    fn operands(&self, left: &ast::Expr, right: &ast::Expr) -> Result<(Typed, Typed), Error> {
        match (self.is_unknown(left), self.is_unknown(right)) {
            (false, false) => Ok((self.typed(left)?, self.typed(right)?)),
            (true, false) => {
                let right = self.typed(right)?;
                Ok((self.declare(left, right.1)?, right))
            }
            (false, true) => {
                let left = self.typed(left)?;
                Ok((left.clone(), self.declare(right, left.1)?))
            }
            (true, true) => Err(Unsupported::Node("Parameter").into()),
        }
    }

    /// The parameter `expr`, of unknown type, as a parameter of type `ty`
    /// (coerce_type in parse_coerce.c gives the type to a Param of unknown
    /// type, and the text of its value is read with the input function of the
    /// type).
    fn declare(
        &self,
        expr: &ast::Expr,
        ty: DialectType,
    ) -> Result<(ast::Expr, DialectType), Error> {
        let ast::Expr::Parameter(parameter) = expr else {
            unreachable!("is_unknown is true for a parameter only")
        };
        if ty.modifier != TypeMod::NONE {
            return Err(Unsupported::TypeName.into());
        }
        let name = self
            .catalog
            .type_name(ty.id.0)
            .ok_or(Unsupported::TypeName)?;
        let declared = ast::Type {
            name,
            size: None,
            array_dimensions: 0,
        };
        if self.first_type(parameter).is_none() {
            self.declared.borrow_mut().push((parameter.index, ty));
        }
        Ok((
            ast::Expr::Parameter(ast::Parameter::declared(parameter.index, declared)),
            ty,
        ))
    }

    /// The operator `name` whose operand types match exactly (binary_oper_exact
    /// and left_oper in parse_oper.c), as a call of its function (make_op).
    fn operator(
        &self,
        name: &'static str,
        left: Option<(ast::Expr, DialectType)>,
        right: (ast::Expr, DialectType),
    ) -> Result<(ast::Expr, DialectType), Error> {
        let left_type = left.as_ref().map(|(_, ty)| ty.id.0);
        let row = self.catalog.operator(name, left_type, right.1.id.0).ok_or(
            Unsupported::NoExactOperator {
                name,
                left: left_type,
                right: right.1.id.0,
            },
        )?;
        let args = left.into_iter().chain([right]).map(|(expr, _)| expr);
        let call = call(
            row.function,
            args.collect(),
            row.result,
            self.catalog.comparison(row.oid),
            self.context,
        )?;
        Ok((call, type_of_oid(row.result)))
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

    /// Fails with the error of PostgreSQL when pg_proc has a function `name` and
    /// no row of it takes `args` (ParseFuncOrColumn).
    fn function_call(&self, name: &str, args: &[Box<ast::Expr>]) -> Result<(), Error> {
        let resolver: &dyn resolve::Catalog = self.catalog;
        // FIXME(pg-proc-only): The engine runs functions that pg_proc does not
        // have, so a call of an unknown name is not refused. PostgreSQL refuses
        // it with 42883. A row of pg_proc for every function replaces this.
        if resolver.pg_proc(name).is_empty() {
            return Ok(());
        }
        // FIXME(pg-catalog): pg_proc has no row here for a function that a
        // user defined, and the engine chooses the function of such a call.
        // A row of pg_proc for each such function replaces this.
        if self.context.is_sql_function_call(name, args.len()) {
            return Ok(());
        }
        let mut types = Vec::with_capacity(args.len());
        for arg in args {
            types.push(self.argument_type(arg)?);
        }
        match resolve::resolve_function(resolver, resolve::FunctionName::built_in(name), &types) {
            Resolution::Error(error) => Err(Error::Rejected(error)),
            Resolution::Resolved(_) | Resolution::Unsupported(_) => Ok(()),
        }
    }

    /// The type of an argument as parse analysis gives it, without a rewrite of
    /// the argument. A string literal has no type yet.
    fn argument_type(&self, arg: &ast::Expr) -> Result<ArgType, Error> {
        match arg {
            ast::Expr::Parenthesized(items) if items.len() == 1 => self.argument_type(&items[0]),
            ast::Expr::Literal(ast::Literal::String(_) | ast::Literal::Null) => {
                Ok(ArgType::Unknown)
            }
            ast::Expr::Literal(ast::Literal::True | ast::Literal::False) => {
                Ok(ArgType::Known(i64::from(self.builtin("bool")?.id.0)))
            }
            ast::Expr::Cast {
                expr: operand,
                type_name: Some(type_name),
            } => {
                let target = self.named_type(type_name)?;
                match self.argument_type(operand)? {
                    ArgType::Unknown => Ok(ArgType::Known(i64::from(target.id.0))),
                    ArgType::Known(source)
                        if source == i64::from(target.id.0)
                            || u32::try_from(source).is_ok_and(|source| {
                                self.catalog.cast(source, target.id.0).is_some()
                            }) =>
                    {
                        Ok(ArgType::Known(i64::from(target.id.0)))
                    }
                    ArgType::Known(_) => Err(Unsupported::Cast.into()),
                }
            }
            arg => Ok(ArgType::Known(i64::from(self.typed(arg)?.1.id.0))),
        }
    }

    /// Whether `expr` is a parameter that has no type yet: no type is declared
    /// for it, and no earlier use of the same parameter gave it one.
    fn is_unknown(&self, expr: &ast::Expr) -> bool {
        matches!(expr, ast::Expr::Parameter(parameter)
            if parameter.has_no_type_yet() && self.first_type(parameter).is_none())
    }

    /// The type that the first use of `parameter` gave it, in this expression
    /// or an earlier one of the statement. PostgreSQL gives a parameter one
    /// type, and a later use converts a value of that type.
    fn first_type(&self, parameter: &ast::Parameter) -> Option<DialectType> {
        if !parameter.has_no_type_yet() {
            return None;
        }
        self.declared
            .borrow()
            .iter()
            .find(|(index, _)| *index == parameter.index)
            .map(|(_, ty)| *ty)
            .or_else(|| self.context.parameter_type(parameter.index))
    }

    /// The type that a written type name stands for, as the catalog finds it.
    fn named_type(&self, type_name: &ast::Type) -> Result<DialectType, Error> {
        if type_name.size.is_some() || type_name.array_dimensions > 0 {
            return Err(Unsupported::TypeName.into());
        }
        self.builtin(&type_name.name)
    }

    fn builtin(&self, name: &str) -> Result<DialectType, Error> {
        Ok(type_named(name, self.catalog).ok_or(Unsupported::TypeName)?)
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
fn can_coerce_implicitly(from: TypeId, to: TypeId, catalog: &dyn Catalog) -> bool {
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
    call(row.function, vec![expr], to.id.0, None, engine)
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
        ast::UnaryOperator::Not => None,
    }
}

fn type_of_oid(oid: u32) -> DialectType {
    DialectType {
        id: TypeId(oid),
        modifier: TypeMod::NONE,
    }
}
