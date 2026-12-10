use turso_ast::{self as ast, DialectType, FunctionId, TypeId, TypeMod, TypingContext};

use crate::catalog::Catalog;

/// Why the typer gives no type to an expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeError {
    /// The typer lacks the PostgreSQL rule.
    Unsupported(Unsupported),
    /// PostgreSQL raises 42804 (datatype_mismatch): an argument of
    /// `construct` (such as "AND" or "IS TRUE") has type `found`, which no
    /// implicit or assignment cast of pg_cast converts to boolean
    /// (coerce_to_boolean in parse_coerce.c).
    NotBoolean {
        construct: &'static str,
        found: DialectType,
    },
}

impl From<Unsupported> for TypeError {
    fn from(reason: Unsupported) -> Self {
        TypeError::Unsupported(reason)
    }
}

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
}

/// Types the bound expression `expr` by the PostgreSQL 18 rules (transformExpr
/// in parse_expr.c). Returns the typed expression and its type. Constants
/// become TypedConst; operators and casts become TypedCall of the function
/// PostgreSQL runs. If any node is unsupported, so is the whole expression.
pub fn type_expr(
    expr: &ast::Expr,
    catalog: &dyn Catalog,
    context: &dyn TypingContext,
) -> Result<(ast::Expr, DialectType), TypeError> {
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

impl Coercion {
    /// The values of pg_cast.castcontext that this context allows.
    fn allowed(self) -> &'static [char] {
        match self {
            Coercion::Implicit => &['i'],
            Coercion::Assignment => &['i', 'a'],
            Coercion::Explicit => &['i', 'a', 'e'],
        }
    }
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
            && can_coerce(common, ty.id, Coercion::Implicit, catalog)
            && !can_coerce(ty.id, common, Coercion::Implicit, catalog)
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
    fn typed(&self, expr: &ast::Expr) -> Result<(ast::Expr, DialectType), TypeError> {
        match expr {
            // A node that the typer wrote keeps its type.
            ast::Expr::TypedConst { .. } | ast::Expr::TypedCall { .. } => {
                Ok(self.with_type(expr.clone()))
            }
            ast::Expr::Literal(ast::Literal::Numeric(text)) => {
                let ty = self.builtin(integer_constant_type(text)?)?;
                let value = ast::Literal::Numeric(text.clone());
                Ok((ast::Expr::TypedConst { value, ty }, ty))
            }
            // PostgreSQL types `true` and `false` as constants of type bool
            // (make_const in parse_node.c).
            ast::Expr::Literal(value @ (ast::Literal::True | ast::Literal::False)) => {
                let ty = self.builtin("bool")?;
                let value = value.clone();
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
            // A CoalesceExpr (transformCoalesceExpr) converts each argument to
            // the common type of the arguments. The translator writes a
            // CoalesceExpr as a call named coalesce.
            // FIXME(pg-catalog): a quoted or qualified call such as
            // "coalesce"(1, 2) also has this form, but PostgreSQL has no
            // function coalesce and refuses it with 42883. A node for
            // CoalesceExpr in the AST would keep the two apart.
            ast::Expr::FunctionCall {
                name,
                distinctness: None,
                args,
                order_by,
                within_group,
                filter_over:
                    ast::FunctionTail {
                        filter_clause: None,
                        over_clause: None,
                    },
                schema_expr,
            } if is_coalesce(name) && order_by.is_empty() && within_group.is_empty() => {
                let typed = args
                    .iter()
                    .map(|arg| self.typed(arg))
                    .collect::<Result<Vec<_>, _>>()?;
                let types: Vec<DialectType> = typed.iter().map(|(_, ty)| *ty).collect();
                let common =
                    common_type(&types, self.catalog).ok_or(Unsupported::NotImplemented)?;
                let args = typed
                    .into_iter()
                    .map(|(arg, ty)| {
                        coerce(
                            arg,
                            ty,
                            common,
                            Coercion::Implicit,
                            self.catalog,
                            self.context,
                        )
                        .map(Box::new)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(self.with_type(ast::Expr::FunctionCall {
                    name: name.clone(),
                    distinctness: None,
                    args,
                    order_by: Vec::new(),
                    within_group: Vec::new(),
                    filter_over: ast::FunctionTail {
                        filter_clause: None,
                        over_clause: None,
                    },
                    schema_expr: *schema_expr,
                }))
            }
            // A NullTest (transformExprRecurse) takes an argument of any type.
            // The engine's IS NULL gives the same result for a value that is
            // not a row, and the typer types no row.
            ast::Expr::IsNull(operand) => {
                let (operand, _) = self.typed(operand)?;
                Ok(self.with_type(ast::Expr::IsNull(Box::new(operand))))
            }
            ast::Expr::NotNull(operand) => {
                let (operand, _) = self.typed(operand)?;
                Ok(self.with_type(ast::Expr::NotNull(Box::new(operand))))
            }
            // A BooleanTest (transformBooleanTest) takes a boolean argument.
            ast::Expr::BooleanTest {
                expr: operand,
                not,
                value,
            } => {
                let operand = self.boolean(operand, boolean_test_name(*not, *value))?;
                let expr = ast::Expr::BooleanTest {
                    expr: Box::new(operand),
                    not: *not,
                    value: *value,
                };
                Ok(self.with_type(expr))
            }
            // A BoolExpr (transformBoolExpr) takes boolean arguments. The
            // engine's AND, OR and NOT give the same three-valued result for
            // the values true (1), false (0) and NULL.
            ast::Expr::Binary(left, op @ (ast::Operator::And | ast::Operator::Or), right) => {
                let construct = if *op == ast::Operator::And {
                    "AND"
                } else {
                    "OR"
                };
                // PostgreSQL raises the error of the first argument that is
                // not boolean. An argument that the typer can't type may be
                // boolean, so the error of the other argument comes first.
                // FIXME(pg-catalog): when the untyped argument is not boolean
                // either, PostgreSQL raises its error instead, such as 22P02
                // for `'abc' AND 1`. Typing every argument removes this.
                let (left, right) = match (
                    self.boolean(left, construct),
                    self.boolean(right, construct),
                ) {
                    (Ok(left), Ok(right)) => (left, right),
                    (Err(error @ TypeError::NotBoolean { .. }), _)
                    | (_, Err(error @ TypeError::NotBoolean { .. }))
                    | (Err(error), _)
                    | (_, Err(error)) => return Err(error),
                };
                let expr = ast::Expr::Binary(Box::new(left), *op, Box::new(right));
                Ok(self.with_type(expr))
            }
            ast::Expr::Unary(ast::UnaryOperator::Not, operand) => {
                let operand = self.boolean(operand, "NOT")?;
                let expr = ast::Expr::Unary(ast::UnaryOperator::Not, Box::new(operand));
                Ok(self.with_type(expr))
            }
            // A DistinctExpr (make_distinct_op in parse_oper.c) runs the `=`
            // of the operand types, and is true when both operands are NULL.
            // The engine's IS is its `=` with the same rule for NULL, so it
            // gives the same result when that `=` is the engine's `=`.
            ast::Expr::Binary(left, op @ (ast::Operator::Is | ast::Operator::IsNot), right) => {
                let (left, left_type) = self.typed(left)?;
                let (right, right_type) = self.typed(right)?;
                let equals = self
                    .catalog
                    .operator("=", Some(left_type.id.0), right_type.id.0)
                    .ok_or(Unsupported::NoExactOperator {
                        name: "=",
                        left: Some(left_type.id.0),
                        right: right_type.id.0,
                    })?;
                // FIXME(pg-catalog): the engine's IS gives the result of
                // DistinctExpr only when the `=` of the operand types is the
                // engine's `=`, which holds for the integer types. Before
                // the typer accepts a type whose `=` differs, such as text
                // with a collation, replace the binary IS with a typed node
                // that keeps the `=` function (DistinctExpr.opfuncid), and
                // teach the optimizer to read that node as it reads IS.
                if self.catalog.comparison(equals.oid) != Some(ast::Operator::Equals) {
                    return Err(Unsupported::NotImplemented.into());
                }
                let expr = ast::Expr::Binary(Box::new(left), *op, Box::new(right));
                Ok(self.with_type(expr))
            }
            ast::Expr::Binary(left, op, right) => {
                let name = binary_operator_name(op).ok_or_else(|| Unsupported::Node(op.into()))?;
                let left = self.typed(left)?;
                let right = self.typed(right)?;
                Ok(self.operator(name, Some(left), right)?)
            }
            ast::Expr::Unary(op, operand) => {
                let name = prefix_operator_name(op).ok_or_else(|| Unsupported::Node(op.into()))?;
                let operand = self.typed(operand)?;
                Ok(self.operator(name, None, operand)?)
            }
            ast::Expr::Cast {
                expr: operand,
                type_name: Some(type_name),
            } => {
                let target = self.named_type(type_name)?;
                let operand = self.typed(operand)?;
                Ok(self.cast(operand, target)?)
            }
            ast::Expr::Literal(literal) => Err(Unsupported::Node(literal.into()).into()),
            _ => Err(Unsupported::Node(expr.into()).into()),
        }
    }

    /// The operator `name` whose operand types match exactly (binary_oper_exact
    /// and left_oper in parse_oper.c), as a call of its function (make_op).
    fn operator(
        &self,
        name: &'static str,
        left: Option<(ast::Expr, DialectType)>,
        right: (ast::Expr, DialectType),
    ) -> Result<(ast::Expr, DialectType), Unsupported> {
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

    /// `expr` typed as an argument of a BoolExpr or a BooleanTest, which must
    /// be boolean.
    fn boolean(&self, expr: &ast::Expr, construct: &'static str) -> Result<ast::Expr, TypeError> {
        let (expr, ty) = self.typed(expr)?;
        let boolean = self.builtin("bool")?;
        if ty.id == boolean.id {
            return Ok(expr);
        }
        if !can_coerce(ty.id, boolean.id, Coercion::Assignment, self.catalog) {
            return Err(TypeError::NotBoolean {
                construct,
                found: ty,
            });
        }
        Ok(coerce(
            expr,
            ty,
            boolean,
            Coercion::Assignment,
            self.catalog,
            self.context,
        )?)
    }

    /// A CAST of `operand` to `target`.
    fn cast(
        &self,
        operand: (ast::Expr, DialectType),
        target: DialectType,
    ) -> Result<(ast::Expr, DialectType), Unsupported> {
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

    /// `expr` with its type, which a typed node holds or its kind decides.
    /// `expr` is a node that the typer wrote, and expr_type reads the type of
    /// each such node.
    fn with_type(&self, expr: ast::Expr) -> (ast::Expr, DialectType) {
        let ty = expr_type(&expr, self.catalog, self.context)
            .expect("expr_type reads the type of each node that the typer writes");
        (expr, ty)
    }

    fn builtin(&self, name: &str) -> Result<DialectType, Unsupported> {
        type_named(name, self.catalog).ok_or(Unsupported::TypeName)
    }
}

/// The name of a boolean test as PostgreSQL writes it in an error.
fn boolean_test_name(not: bool, value: ast::TruthValue) -> &'static str {
    match (not, value) {
        (false, ast::TruthValue::True) => "IS TRUE",
        (true, ast::TruthValue::True) => "IS NOT TRUE",
        (false, ast::TruthValue::False) => "IS FALSE",
        (true, ast::TruthValue::False) => "IS NOT FALSE",
        (false, ast::TruthValue::Unknown) => "IS UNKNOWN",
        (true, ast::TruthValue::Unknown) => "IS NOT UNKNOWN",
    }
}

/// The type of the bound expression `expr` (exprType in nodeFuncs.c), or None
/// when it is not known. A typed constant and a typed call hold their type,
/// and `context` knows the type of a column. A NullTest, a BooleanTest, a
/// DistinctExpr (binary IS) and a BoolExpr (NOT, AND, OR) are boolean by
/// their kind. The typer converts each argument of a COALESCE to the common
/// type, so a COALESCE whose arguments have one type has that type, with
/// the modifier that exprTypmod gives. In an
/// expression that the typer did not type, the arguments can have different
/// types. Then this function gives None, and core chooses the type.
pub fn expr_type(
    expr: &ast::Expr,
    catalog: &dyn Catalog,
    context: &dyn TypingContext,
) -> Option<DialectType> {
    match expr {
        ast::Expr::TypedConst { value: _value, ty } => Some(*ty),
        ast::Expr::TypedCall {
            function: _function,
            args: _args,
            result,
            comparison: _comparison,
        } => Some(type_of_oid(result.0)),
        ast::Expr::Column {
            database: _database,
            table,
            column,
            is_rowid_alias: _is_rowid_alias,
        } => context.column_type(*table, *column),
        ast::Expr::Parenthesized(items) if items.len() == 1 => {
            expr_type(&items[0], catalog, context)
        }
        ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_)
        | ast::Expr::BooleanTest { .. }
        | ast::Expr::Unary(ast::UnaryOperator::Not, _)
        | ast::Expr::Binary(
            _,
            ast::Operator::And | ast::Operator::Or | ast::Operator::Is | ast::Operator::IsNot,
            _,
        ) => type_named("bool", catalog),
        ast::Expr::FunctionCall {
            name,
            args,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } if is_coalesce(name) => {
            // FIXME(pg-catalog): PostgreSQL's CoalesceExpr stores its type
            // (coalescetype). This finds it again from the arguments, so it
            // needs the type of each argument where it is asked, such as a
            // column of SELF_TABLE during a write. A COALESCE node that stores
            // its type replaces this.
            // exprTypmod gives a CoalesceExpr the modifier of its arguments
            // when they all have one modifier, and no modifier otherwise.
            let types = args
                .iter()
                .map(|arg| expr_type(arg, catalog, context))
                .collect::<Option<Vec<_>>>()?;
            let (first, rest) = types.split_first()?;
            if rest.iter().any(|ty| ty.id != first.id) {
                return None;
            }
            let modifier = if rest.iter().all(|ty| ty.modifier == first.modifier) {
                first.modifier
            } else {
                TypeMod::NONE
            };
            Some(DialectType {
                id: first.id,
                modifier,
            })
        }
        _ => None,
    }
}

/// Whether a call named `name` is COALESCE.
fn is_coalesce(name: &ast::Name) -> bool {
    name.as_str().eq_ignore_ascii_case("coalesce")
}

/// The type named `name` (without a modifier), as `catalog` finds it.
fn type_named(name: &str, catalog: &dyn Catalog) -> Option<DialectType> {
    catalog.type_oid(name).map(type_of_oid)
}

/// Whether PostgreSQL converts a value of type `from` to `to` in `context`
/// (can_coerce_type).
// FIXME(pg-catalog): for the base types that the typer gives, a pg_cast row
// decides. Domains, arrays and polymorphic types need the other rules of
// find_coercion_pathway.
fn can_coerce(from: TypeId, to: TypeId, context: Coercion, catalog: &dyn Catalog) -> bool {
    catalog
        .cast(from.0, to.0)
        .is_some_and(|row| context.allowed().contains(&row.context))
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
        .cast(from.id.0, to.id.0)
        .filter(|row| context.allowed().contains(&row.context))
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
