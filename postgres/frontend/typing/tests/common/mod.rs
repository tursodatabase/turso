//! Harness for the typer tests.
//!
//! A test builds the bound AST of some SQL by hand and calls the typer hooks in the binder's
//! order. The harness prints what the hooks return and compares it with PostgreSQL's answer for
//! the same SQL in `expected/pg18.tsv`, which `expected/generate.py` writes from a live server.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::Arc;

use crate::functions::{oid_function_call, FixedSession, Site};
use crate::typing::{
    Builtins, Catalog, Environment, ForeignKeyOperators, SearchPath, StatementTyperState,
    TyperState,
};
use turso_ast::typed::{
    AssignKind, AssignTarget, BooleanTest, CallKind, ExprClauseKind, ResultListUse,
    SqlValueFunction, UnifyKind,
};
use turso_ast::{
    self as ast, CoercionForm, CollationId, ColumnTypes, Datum, DialectType, Distinctness, Expr,
    FunctionTail, Literal, Name, Operator, OperatorName, Parameter, SortOrder, SortedColumn,
    SubqueryType, TableInternalId, TypeId, TypeMod, Typed, UnaryOperator, Unresolved, ValueType,
};
use turso_core::alloc::{TursoFromIterator, ALLOC_ERR_MSG};
use turso_core::{DialectError, LimboError, Numeric, Value, ValueBlob};
use turso_pg_catalog::PgProc;

/// The columns of test table `t`: name, type, typmod, collation.
/// `expected/generate.py` creates the same table, and [T::new] checks that they match.
const COLUMNS: &[(&str, u32, i32, u32)] = &[
    ("i2", 21, -1, 0),
    ("i4", 23, -1, 0),
    ("i8", 20, -1, 0),
    ("n", 1700, -1, 0),
    ("n2", 1700, 655366, 0),
    ("f4", 700, -1, 0),
    ("f8", 701, -1, 0),
    ("t", 25, -1, 100),
    ("vc", 1043, 9, 100),
    ("bc", 1042, 9, 100),
    ("b", 16, -1, 0),
    ("d", 1082, -1, 0),
    ("ts", 1114, -1, 0),
    ("tz", 1184, -1, 0),
    ("iv", 1186, -1, 0),
    ("ia", 1007, -1, 0),
    ("ta", 1009, -1, 100),
    ("tc", 25, -1, 950),
    ("tp", 25, -1, 951),
    ("nm", 19, -1, 950),
    ("o", 26, -1, 0),
    ("j", 3802, -1, 0),
    ("by", 17, -1, 0),
    ("tm", 1083, -1, 0),
    ("u", 2950, -1, 0),
    ("vcu", 1043, -1, 100),
];

/// The function that [Env] says has no implementation: `pg_catalog.md5(text)`.
const NOT_IMPLEMENTED: u32 = 2311;

/// The `cstring` type, the element type of a typmodin function's argument.
const CSTRINGOID: u32 = 2275;

/// `array_in`.
const F_ARRAY_IN: u32 = 750;

/// The functions that parse analysis calls. Input, typmodin and typmodout functions are the
/// production ports in `crate::functions`, so a constant's value and its errors are theirs.
struct Env;

impl Environment for Env {
    /// The input functions of the tests look up no name.
    fn searching(&self, _path: &SearchPath) -> Arc<dyn Environment> {
        Arc::new(Env)
    }

    fn input(
        &self,
        input_function: u32,
        text: &str,
        ioparam: u32,
        typmod: i32,
    ) -> Result<Datum, LimboError> {
        let row = PgProc::by_oid(input_function)
            .unwrap_or_else(|| panic!("pg_type names the input function {input_function}"));
        let text = Value::build_text(text.to_string());
        let ioparam = Value::from_i64(i64::from(ioparam));
        let typmod = Value::from_i64(i64::from(typmod));
        // An input function reads only its first arguments: text, element type, typmod.
        let args = match row.pronargs {
            1 => vec![text],
            2 => vec![text, ioparam],
            3 => vec![text, ioparam, typmod],
            other => panic!("the input function {} takes {other} arguments", row.proname),
        };
        Ok(datum_of_value(call_port(input_function, &args)?))
    }

    fn typmod_in(&self, typmodin: u32, modifiers: &[&str]) -> Result<i32, LimboError> {
        let array = call_port(
            F_ARRAY_IN,
            &[
                Value::build_text(format!("{{{}}}", modifiers.join(","))),
                Value::from_i64(i64::from(CSTRINGOID)),
                Value::from_i64(-1),
            ],
        )?;
        match call_port(typmodin, &[array])? {
            Value::Numeric(Numeric::Integer(typmod)) => {
                Ok(i32::try_from(typmod).expect("a typmod is an int4"))
            }
            other => panic!("the typmodin function {typmodin} returned {other:?}"),
        }
    }

    fn typmod_out(&self, typmodout: u32, typmod: i32) -> String {
        match call_port(typmodout, &[Value::from_i64(i64::from(typmod))]) {
            Ok(Value::Text(text)) => text.as_str().to_string(),
            other => panic!("the typmodout function {typmodout} returned {other:?}"),
        }
    }

    fn has_implementation(&self, function: u32) -> bool {
        function != NOT_IMPLEMENTED
    }

    /// The tests have no roles, so every lookup has USAGE.
    fn has_namespace_usage(&self, _namespace: u32) -> bool {
        true
    }
}

/// The typing context of the tests: the columns of table `t`, and the columns of the one
/// subquery that an `IN (subquery)` case reads.
struct Cx {
    subquery: Vec<ValueType>,
}

impl ColumnTypes for Cx {
    fn column_type(&self, _table: TableInternalId, column: usize) -> ValueType {
        column_type(column)
    }

    fn subquery_columns(&self, _subquery_id: TableInternalId) -> Vec<ValueType> {
        assert!(!self.subquery.is_empty(), "the case has no subquery");
        self.subquery.clone()
    }

    fn column_level(&self, _table: TableInternalId) -> usize {
        0
    }

    fn subquery_outer_tables(&self, _subquery_id: TableInternalId) -> Vec<TableInternalId> {
        Vec::new()
    }

    fn subquery_calls_volatile_function(&self, _subquery_id: TableInternalId) -> bool {
        false
    }
}

static CX: Cx = Cx {
    subquery: Vec::new(),
};

// Test AST builders, in the form that Turso's PostgreSQL parser writes.

/// An integer or a decimal constant.
pub(super) fn num(text: &str) -> Expr {
    Expr::Literal(Literal::Numeric(text.to_string()))
}

/// A string constant.
pub(super) fn s(text: &str) -> Expr {
    Expr::Literal(Literal::String(format!("'{}'", text.replace('\'', "''"))))
}

pub(super) fn null() -> Expr {
    Expr::Literal(Literal::Null)
}

pub(super) fn tru() -> Expr {
    Expr::Literal(Literal::True)
}

pub(super) fn fals() -> Expr {
    Expr::Literal(Literal::False)
}

/// A column of the table `t`, bound.
pub(super) fn col(name: &str) -> Expr {
    Expr::Column {
        database: None,
        table: TableInternalId::default(),
        column: column_index(name),
        is_rowid_alias: false,
    }
}

pub(super) fn param(index: u32) -> Expr {
    Expr::Parameter(Parameter::numbered(NonZeroU32::new(index).unwrap()))
}

/// A parameter that the statement declares with a type.
pub(super) fn declared(index: u32, ty: ast::Type) -> Expr {
    Expr::Parameter(Parameter::declared(NonZeroU32::new(index).unwrap(), ty))
}

fn unresolved(node: Unresolved) -> Expr {
    Expr::Unresolved(Box::new(node))
}

/// `left name right`.
pub(super) fn op(name: &str, left: Expr, right: Expr) -> Expr {
    unresolved(Unresolved::Operator {
        name: OperatorName::unqualified(name),
        left: Some(left),
        right,
    })
}

/// `name right`.
pub(super) fn prefix(name: &str, right: Expr) -> Expr {
    unresolved(Unresolved::Operator {
        name: OperatorName::unqualified(name),
        left: None,
        right,
    })
}

/// `left name ANY (right)`.
pub(super) fn any(name: &str, left: Expr, right: Expr) -> Expr {
    unresolved(Unresolved::Quantified {
        name: OperatorName::unqualified(name),
        all: false,
        left,
        right,
    })
}

/// `left name ALL (right)`.
pub(super) fn all(name: &str, left: Expr, right: Expr) -> Expr {
    unresolved(Unresolved::Quantified {
        name: OperatorName::unqualified(name),
        all: true,
        left,
        right,
    })
}

pub(super) fn and(left: Expr, right: Expr) -> Expr {
    Expr::Binary(Box::new(left), Operator::And, Box::new(right))
}

pub(super) fn or(left: Expr, right: Expr) -> Expr {
    Expr::Binary(Box::new(left), Operator::Or, Box::new(right))
}

pub(super) fn not(arg: Expr) -> Expr {
    Expr::Unary(UnaryOperator::Not, Box::new(arg))
}

pub(super) fn is_null(arg: Expr) -> Expr {
    Expr::IsNull(Box::new(arg))
}

pub(super) fn not_null(arg: Expr) -> Expr {
    Expr::NotNull(Box::new(arg))
}

/// `left IS DISTINCT FROM right`.
pub(super) fn distinct(left: Expr, right: Expr) -> Expr {
    Expr::Binary(Box::new(left), Operator::IsNot, Box::new(right))
}

/// `left IS NOT DISTINCT FROM right`.
pub(super) fn not_distinct(left: Expr, right: Expr) -> Expr {
    Expr::Binary(Box::new(left), Operator::Is, Box::new(right))
}

pub(super) fn bool_test(arg: Expr, test: BooleanTest) -> Expr {
    unresolved(Unresolved::BooleanTest { arg, test })
}

pub(super) fn nullif(left: Expr, right: Expr) -> Expr {
    unresolved(Unresolved::NullIf { left, right })
}

pub(super) fn coalesce(args: Vec<Expr>) -> Expr {
    unresolved(Unresolved::Coalesce(args))
}

pub(super) fn greatest(args: Vec<Expr>) -> Expr {
    unresolved(Unresolved::MinMax {
        greatest: true,
        args,
    })
}

pub(super) fn least(args: Vec<Expr>) -> Expr {
    unresolved(Unresolved::MinMax {
        greatest: false,
        args,
    })
}

pub(super) fn row(args: Vec<Expr>) -> Expr {
    unresolved(Unresolved::Row(args))
}

/// A bit-string constant as PostgreSQL's scanner passes it: `b101` for `B'101'`.
pub(super) fn bits(text: &str) -> Expr {
    unresolved(Unresolved::BitString(text.to_string()))
}

pub(super) fn sql_value(function: SqlValueFunction, precision: Option<i32>) -> Expr {
    unresolved(Unresolved::SqlValueFunction {
        function,
        precision,
    })
}

pub(super) fn array(elements: Vec<Expr>) -> Expr {
    unresolved(Unresolved::Array(elements))
}

pub(super) fn in_list(lhs: Expr, rhs: Vec<Expr>) -> Expr {
    Expr::InList {
        lhs: Box::new(lhs),
        not: false,
        rhs: rhs.into_iter().map(Box::new).collect(),
    }
}

pub(super) fn not_in_list(lhs: Expr, rhs: Vec<Expr>) -> Expr {
    Expr::InList {
        lhs: Box::new(lhs),
        not: true,
        rhs: rhs.into_iter().map(Box::new).collect(),
    }
}

pub(super) fn between(lhs: Expr, start: Expr, end: Expr) -> Expr {
    Expr::Between {
        lhs: Box::new(lhs),
        not: false,
        start: Box::new(start),
        end: Box::new(end),
    }
}

pub(super) fn not_between(lhs: Expr, start: Expr, end: Expr) -> Expr {
    Expr::Between {
        lhs: Box::new(lhs),
        not: true,
        start: Box::new(start),
        end: Box::new(end),
    }
}

pub(super) fn between_symmetric(lhs: Expr, start: Expr, end: Expr) -> Expr {
    unresolved(Unresolved::BetweenSymmetric {
        lhs,
        not: false,
        start,
        end,
    })
}

/// `CASE base WHEN .. THEN .. ELSE otherwise END`.
pub(super) fn case(base: Option<Expr>, whens: Vec<(Expr, Expr)>, otherwise: Option<Expr>) -> Expr {
    Expr::Case {
        base: base.map(Box::new),
        when_then_pairs: whens
            .into_iter()
            .map(|(when, then)| (Box::new(when), Box::new(then)))
            .collect(),
        else_expr: otherwise.map(Box::new),
    }
}

/// A type name with no modifier.
pub(super) fn ty(name: &str) -> ast::Type {
    ast::Type {
        namespace: None,
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// A type name with one modifier.
pub(super) fn ty1(name: &str, modifier: i32) -> ast::Type {
    ast::Type {
        namespace: None,
        name: name.to_string(),
        size: Some(ast::TypeSize::MaxSize(Box::new(num(&modifier.to_string())))),
        array_dimensions: 0,
    }
}

/// A type name with two modifiers.
pub(super) fn ty2(name: &str, first: i32, second: i32) -> ast::Type {
    ast::Type {
        namespace: None,
        name: name.to_string(),
        size: Some(ast::TypeSize::TypeSize(
            Box::new(num(&first.to_string())),
            Box::new(num(&second.to_string())),
        )),
        array_dimensions: 0,
    }
}

/// The array type over `element`.
pub(super) fn array_of(mut element: ast::Type) -> ast::Type {
    element.array_dimensions = 1;
    element
}

pub(super) fn cast(expr: Expr, type_name: ast::Type) -> Expr {
    Expr::Cast {
        expr: Box::new(expr),
        type_name: Some(type_name),
    }
}

pub(super) fn collate(arg: Expr, collation: &str) -> Expr {
    Expr::Collate(Box::new(arg), Name::exact(collation.to_string()))
}

/// The parts of a call besides its name and its arguments.
#[derive(Default)]
pub(super) struct CallParts {
    pub(super) distinct: bool,
    pub(super) order_by: Vec<(Expr, bool)>,
    pub(super) within_group: Vec<(Expr, bool)>,
    pub(super) filter: Option<Expr>,
}

fn sorted(terms: Vec<(Expr, bool)>) -> Vec<SortedColumn> {
    terms
        .into_iter()
        .map(|(expr, descending)| SortedColumn {
            expr: Box::new(expr),
            order: descending.then_some(SortOrder::Desc),
            nulls: None,
        })
        .collect()
}

/// `name(args)`.
pub(super) fn call(name: &str, args: Vec<Expr>) -> Expr {
    call_with(name, args, CallParts::default())
}

/// `name(args)` with DISTINCT, ORDER BY, WITHIN GROUP or FILTER.
pub(super) fn call_with(name: &str, args: Vec<Expr>, parts: CallParts) -> Expr {
    Expr::FunctionCall {
        name: Name::exact(name.to_string()),
        distinctness: parts.distinct.then_some(Distinctness::Distinct),
        args: args.into_iter().map(Box::new).collect(),
        order_by: sorted(parts.order_by),
        within_group: sorted(parts.within_group),
        filter_over: FunctionTail {
            filter_clause: parts.filter.map(Box::new),
            over_clause: None,
        },
        schema_expr: Default::default(),
    }
}

/// `name(*)`.
pub(super) fn call_star(name: &str, filter: Option<Expr>) -> Expr {
    Expr::FunctionCallStar {
        name: Name::exact(name.to_string()),
        filter_over: FunctionTail {
            filter_clause: filter.map(Box::new),
            over_clause: None,
        },
        schema_expr: Default::default(),
    }
}

// The walk of name binding.

/// Types `expr` bottom-up, as the binder does.
fn bind(typer: &mut StatementTyperState, expr: &mut Expr, cx: &Cx) -> Result<(), LimboError> {
    match expr {
        Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. } => {
            return bind_call(typer, expr, cx)
        }
        Expr::Cast { expr: operand, .. } => bind_cast_operand(typer, operand, cx)?,
        Expr::Unresolved(node) => node.for_each_child_mut(&mut |child| bind(typer, child, cx))?,
        Expr::Binary(left, _, right) => {
            bind(typer, left, cx)?;
            bind(typer, right, cx)?;
        }
        Expr::Unary(_, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) | Expr::Collate(arg, _) => {
            bind(typer, arg, cx)?
        }
        Expr::Between {
            lhs, start, end, ..
        } => {
            bind(typer, lhs, cx)?;
            bind(typer, start, cx)?;
            bind(typer, end, cx)?;
        }
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(base) = base {
                bind(typer, base, cx)?;
            }
            for (when, then) in when_then_pairs {
                bind(typer, when, cx)?;
                bind(typer, then, cx)?;
            }
            if let Some(else_expr) = else_expr {
                bind(typer, else_expr, cx)?;
            }
        }
        Expr::InList { lhs, rhs, .. } => {
            bind(typer, lhs, cx)?;
            for item in rhs {
                bind(typer, item, cx)?;
            }
        }
        Expr::Parenthesized(elements) => {
            for element in elements {
                bind(typer, element, cx)?;
            }
        }
        Expr::SubqueryResult { lhs: Some(lhs), .. } => bind(typer, lhs, cx)?,
        _ => {}
    }
    typer.type_node(expr, cx)
}

/// A cast operand. A cast `ARRAY[]` reaches the typer with typed elements and an untyped array.
fn bind_cast_operand(
    typer: &mut StatementTyperState,
    operand: &mut Expr,
    cx: &Cx,
) -> Result<(), LimboError> {
    if let Expr::Unresolved(node) = operand {
        if let Unresolved::Array(elements) = &mut **node {
            for element in elements {
                bind_cast_operand(typer, element, cx)?;
            }
            return Ok(());
        }
    }
    bind(typer, operand, cx)
}

/// A call: its parts, then the function choice, then the aggregate node.
fn bind_call(typer: &mut StatementTyperState, expr: &mut Expr, cx: &Cx) -> Result<(), LimboError> {
    let filter_over = match expr {
        Expr::FunctionCall {
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => {
            for arg in args.iter_mut() {
                bind(typer, arg, cx)?;
            }
            for term in order_by.iter_mut().chain(within_group.iter_mut()) {
                bind(typer, &mut term.expr, cx)?;
            }
            filter_over
        }
        Expr::FunctionCallStar { filter_over, .. } => filter_over,
        other => unreachable!("bind calls bind_call for a call, not {other:?}"),
    };
    if let Some(filter) = &mut filter_over.filter_clause {
        bind(typer, filter, cx)?;
        typer.finish_expr(filter, ExprClauseKind::Condition { clause: "FILTER" }, cx)?;
    }
    let chosen = typer.resolve_call(expr, cx)?;
    if chosen.kind != CallKind::Aggregate {
        return Ok(());
    }
    // Core writes the Aggregate node (bind_typed_aggregate at pull request #13887), and the
    // port's collation pass then reads it. The harness writes it the same way. Its star and
    // distinct flags are the call's syntax, so `render` does not print them.
    let (star, distinctness, args, order_by, within_group, filter_over) = match std::mem::take(expr)
    {
        Expr::FunctionCall {
            distinctness,
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => (
            false,
            distinctness,
            args,
            order_by,
            within_group,
            filter_over,
        ),
        Expr::FunctionCallStar { filter_over, .. } => {
            (true, None, vec![], vec![], vec![], filter_over)
        }
        other => panic!("the typer keeps the call node of an aggregate, not {other:?}"),
    };
    let is_within_group = !within_group.is_empty();
    let turso_ast::typed::CallTarget::Function(function) = chosen.target else {
        panic!("the typer resolves an aggregate call to a function");
    };
    *expr = Expr::Typed(Box::new(Typed::Aggregate {
        function,
        star,
        distinct: matches!(distinctness, Some(Distinctness::Distinct)),
        args: args.into_iter().map(|arg| *arg).collect(),
        order_by: if is_within_group {
            within_group
        } else {
            order_by
        },
        within_group: is_within_group,
        filter: filter_over.filter_clause.map(|filter| *filter),
        levels_up: 0,
        result: chosen.result.ty,
        collation: chosen.result.collation,
        input_collation: chosen.input_collation,
    }));
    Ok(())
}

// The typed tree as text.

fn render_list(exprs: &[Expr]) -> String {
    exprs
        .iter()
        .map(|expr| format!(" {}", render(expr)))
        .collect()
}

fn flatten<'a>(expr: &'a Expr, operator: Operator, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Binary(left, found, right) if *found == operator => {
            flatten(left, operator, out);
            flatten(right, operator, out);
        }
        other => out.push(other),
    }
}

/// A constant's text in double quotes, as `expected/generate.py` writes it.
fn quoted(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// PostgreSQL's number for a CoercionForm.
fn coercion_form(format: CoercionForm) -> u8 {
    match format {
        CoercionForm::ExplicitCall => 0,
        CoercionForm::ExplicitCast => 1,
        CoercionForm::ImplicitCast => 2,
        CoercionForm::SqlSyntax => 3,
    }
}

/// The tree in the format that `expected/generate.py` prints PostgreSQL's tree in.
fn render(expr: &Expr) -> String {
    match expr {
        Expr::Column { column, .. } => format!("(var {})", column + 1),
        Expr::Binary(_, operator @ (Operator::And | Operator::Or), _) => {
            let mut args = Vec::new();
            flatten(expr, *operator, &mut args);
            let name = if *operator == Operator::And {
                "and"
            } else {
                "or"
            };
            let args: String = args.iter().map(|arg| format!(" {}", render(arg))).collect();
            format!("({name}{args})")
        }
        Expr::Unary(UnaryOperator::Not, arg) => format!("(not {})", render(arg)),
        Expr::IsNull(arg) => format!("(isnull {})", render(arg)),
        Expr::NotNull(arg) => format!("(notnull {})", render(arg)),
        Expr::SubqueryResult {
            lhs: Some(lhs),
            query_type: SubqueryType::In {
                tests, row_test, ..
            },
            ..
        } => {
            let kind = if row_test.match_false { "all" } else { "in" };
            let pair = |test: &ast::InSubqueryColumnTest, left: &Expr| {
                format!(
                    "{} {} {} {}",
                    test.operator.0,
                    test.input_collation.0,
                    render(left),
                    render(&test.value)
                )
            };
            let row_fields = match lhs.as_ref() {
                Expr::Typed(node) => match node.as_ref() {
                    Typed::Row { args, .. } => Some(args),
                    _ => None,
                },
                _ => None,
            };
            match (tests.as_slice(), row_fields) {
                // PostgreSQL's test is the AND of one `=` per field: `(a, b) IN (SELECT x, y ..)`,
                // or the OR of one `<>` per field.
                (_, Some(args)) => {
                    let pairs: String = tests
                        .iter()
                        .zip(args)
                        .map(|(test, left)| format!(" ({})", pair(test, left)))
                        .collect();
                    let boolop = if row_test.any_column { "or" } else { "and" };
                    format!("({kind}_sublink_row {boolop}{pairs})")
                }
                ([test], _) => format!("({kind}_sublink {})", pair(test, lhs)),
                _ => unreachable!("a left side that is not a row has one column test"),
            }
        }
        Expr::Typed(node) => render_typed(node),
        other => {
            let name: &'static str = other.into();
            format!("<{name}>")
        }
    }
}

fn render_typed(node: &Typed) -> String {
    match node {
        Typed::Const {
            value,
            ty,
            collation,
        } => format!(
            "(const {} {} {} {})",
            ty.id.0,
            ty.modifier.0,
            collation.0,
            match value {
                Datum::Null => "null".to_string(),
                value => quoted(&output_text(value, ty.id.0)),
            }
        ),
        Typed::Param {
            parameter,
            ty,
            collation,
        } => format!(
            "(param {} {} {} {})",
            parameter.index, ty.id.0, ty.modifier.0, collation.0
        ),
        Typed::Func {
            function,
            args,
            result,
            collation,
            input_collation,
            format,
        } => format!(
            "(func {} {} {} {} {}{})",
            function.0,
            result.id.0,
            collation.0,
            input_collation.0,
            coercion_form(*format),
            render_list(args)
        ),
        Typed::Op {
            operator,
            function,
            args,
            result,
            collation,
            input_collation,
        } => format!(
            "(op {} {} {} {} {}{})",
            operator.0,
            function.0,
            result.0,
            collation.0,
            input_collation.0,
            render_list(args)
        ),
        Typed::DistinctFrom {
            operator,
            function,
            left,
            right,
            input_collation,
        } => format!(
            "(distinct {} {} {} {} {})",
            operator.0,
            function.0,
            input_collation.0,
            render(left),
            render(right)
        ),
        Typed::NullIf {
            operator,
            function,
            left,
            right,
            result,
            collation,
            input_collation,
        } => format!(
            "(nullif {} {} {} {} {} {} {})",
            operator.0,
            function.0,
            result.id.0,
            collation.0,
            input_collation.0,
            render(left),
            render(right)
        ),
        Typed::ScalarArrayOp {
            operator,
            function,
            any,
            scalar,
            array,
            input_collation,
        } => format!(
            "(saop {} {} {} {} {} {})",
            operator.0,
            function.0,
            if *any { "any" } else { "all" },
            input_collation.0,
            render(scalar),
            render(array)
        ),
        Typed::Relabel {
            arg,
            ty,
            collation,
            format,
        } => format!(
            "(relabel {} {} {} {} {})",
            ty.id.0,
            ty.modifier.0,
            collation.0,
            coercion_form(*format),
            render(arg)
        ),
        Typed::CoerceViaIo {
            arg,
            source: _,
            ty,
            collation,
            format,
        } => format!(
            "(viaio {} {} {} {})",
            ty.0,
            collation.0,
            coercion_form(*format),
            render(arg)
        ),
        Typed::ArrayCoerce {
            arg,
            element,
            ty,
            collation,
            format,
        } => format!(
            "(arraycoerce {} {} {} {} {} {})",
            ty.id.0,
            ty.modifier.0,
            collation.0,
            coercion_form(*format),
            render(arg),
            render(element)
        ),
        Typed::Collate { arg, collation, .. } => {
            format!("(collate {} {})", collation.0, render(arg))
        }
        Typed::Case {
            ty,
            collation,
            arg,
            whens,
            default,
        } => {
            let arg = arg.as_ref().map_or("-".to_string(), render);
            let whens: String = whens
                .iter()
                .map(|(when, then)| format!(" (when {} {})", render(when), render(then)))
                .collect();
            let default = default.as_ref().map_or("-".to_string(), render);
            format!("(case {} {} {arg}{whens} {default})", ty.0, collation.0)
        }
        Typed::CaseTest { ty, collation } => {
            format!("(casetest {} {} {})", ty.id.0, ty.modifier.0, collation.0)
        }
        Typed::Array {
            ty,
            element,
            elements,
            multidims,
            collation,
        } => format!(
            "(array {} {} {} {}{})",
            ty.0,
            element.0,
            multidims,
            collation.0,
            render_list(elements)
        ),
        Typed::Row { args, ty, format } => format!(
            "(row {} {}{})",
            ty.0,
            coercion_form(*format),
            render_list(args)
        ),
        Typed::Coalesce {
            ty,
            collation,
            args,
        } => format!("(coalesce {} {}{})", ty.0, collation.0, render_list(args)),
        Typed::MinMax {
            greatest,
            ty,
            compare,
            args,
            collation,
            input_collation,
        } => format!(
            "({} {} {} {} {}{})",
            if *greatest { "greatest" } else { "least" },
            ty.0,
            collation.0,
            input_collation.0,
            compare.0,
            render_list(args)
        ),
        Typed::BooleanTest { arg, test } => format!("(booltest {test:?} {})", render(arg)),
        Typed::RowNullTest { arg, is_null } => format!(
            "({} row {})",
            if *is_null { "isnull" } else { "notnull" },
            render(arg)
        ),
        // Prints the operator and collation of each pair. PostgreSQL's tree also lists btree
        // families, and the typed node holds their comparison functions in that place.
        Typed::RowCompare {
            strategy,
            operators,
            input_collations,
            left,
            right,
            compares: _,
        } => {
            let ids = |ids: Vec<u32>| ids.iter().map(u32::to_string).collect::<Vec<_>>().join(" ");
            format!(
                "(rowcompare {strategy:?} (ops {}) (colls {}) (left{}) (right{}))",
                ids(operators.iter().map(|id| id.0).collect()),
                ids(input_collations.iter().map(|id| id.0).collect()),
                render_list(left),
                render_list(right)
            )
        }
        Typed::SqlValueFunction { function, ty } => {
            format!("(sqlvalue {function:?} {} {})", ty.id.0, ty.modifier.0)
        }
        Typed::Aggregate {
            function,
            args,
            order_by,
            within_group,
            filter,
            result,
            collation,
            input_collation,
            ..
        } => {
            // The port computes no sort operator for an aggregate's ORDER BY (core picks it),
            // so the line has the sort keys and not their direction.
            let order: Vec<Expr> = order_by.iter().map(|term| (*term.expr).clone()).collect();
            // PostgreSQL keeps WITHIN GROUP's direct arguments apart. Its aggregated arguments
            // are the sort keys.
            let (direct, aggregated): (&[Expr], &[Expr]) = if *within_group {
                (args, &order)
            } else {
                (&[], args)
            };
            format!(
                "(agg {} {} {} {} (direct{}) (args{}) (order{}) {})",
                function.0,
                result.id.0,
                collation.0,
                input_collation.0,
                render_list(direct),
                render_list(aggregated),
                render_list(&order),
                filter.as_ref().map_or("-".to_string(), render)
            )
        }
        other => unreachable!("no test case makes the typed node {other:?}"),
    }
}

/// The SQLSTATE, message, detail and hint of a typer error.
pub(super) fn dialect_error(error: &LimboError) -> &DialectError {
    match error {
        LimboError::Dialect(error) => error,
        other => panic!("the typer failed with no SQLSTATE: {other}"),
    }
}

fn render_error(error: &LimboError) -> String {
    let error = dialect_error(error);
    let mut text = format!("ERROR {}: {}", error.code, error.message);
    if let Some(detail) = &error.detail {
        text.push_str(&format!(" | DETAIL: {detail}"));
    }
    if let Some(hint) = &error.hint {
        text.push_str(&format!(" | HINT: {hint}"));
    }
    text
}

fn render_value_type(ty: ValueType) -> String {
    format!("{} {} {}", ty.ty.id.0, ty.ty.modifier.0, ty.collation.0)
}

/// The key of a case in `expected/pg18.tsv`: kind, SQL, second SQL.
type Key = (String, String, String);

/// The cases of one test, and what PostgreSQL made of each of them.
pub(super) struct T {
    typer: TyperState,
    /// The test's name in `expected/pg18.tsv`.
    group: &'static str,
    expected: HashMap<Key, String>,
    compared: RefCell<HashSet<Key>>,
    failures: RefCell<Vec<String>>,
    /// Whether [T::done] ran. A test that forgets it fails in `drop`.
    done: Cell<bool>,
}

impl T {
    /// The cases of the test `group`: the lines of `expected/pg18.tsv` whose first field is
    /// `group`.
    pub(super) fn new(group: &'static str) -> Self {
        let mut expected = HashMap::new();
        let mut columns = None;
        let mut version = None;
        // The names of the tests, so that a line of a test that does not exist fails.
        let sources = [
            include_str!("../typer.rs"),
            include_str!("../foreign_keys.rs"),
        ];
        for line in include_str!("../expected/pg18.tsv").lines() {
            let fields: Vec<&str> = line.splitn(5, '\t').collect();
            let [line_group, kind, sql, sql2, result] = fields[..] else {
                panic!("a line of pg18.tsv has five fields: {line}");
            };
            match (line_group, kind) {
                ("", "columns") => columns = Some(result.to_string()),
                ("", "version") => version = Some(result.to_string()),
                ("", _) => panic!("pg18.tsv has an unknown line: {line}"),
                _ => assert!(
                    sources
                        .iter()
                        .any(|source| source.contains(&format!("T::new(\"{line_group}\")"))),
                    "pg18.tsv has a case of the test {line_group}, which does not exist: {line}"
                ),
            }
            if line_group == group {
                let key = (kind.to_string(), sql.to_string(), sql2.to_string());
                assert!(
                    expected.insert(key, result.to_string()).is_none(),
                    "pg18.tsv has a case twice: {line}"
                );
            }
        }
        assert!(
            version
                .as_deref()
                .is_some_and(|version| version.starts_with("18.")),
            "pg18.tsv comes from PostgreSQL 18, not {version:?}"
        );
        let wanted: Vec<String> = COLUMNS
            .iter()
            .map(|(name, ty, modifier, collation)| format!("{name} {ty} {modifier} {collation}"))
            .collect();
        assert_eq!(
            columns.as_deref(),
            Some(wanted.join(",").as_str()),
            "the columns of the table t of PostgreSQL"
        );
        Self {
            typer: TyperState::new(Arc::new(Builtins), Arc::new(Env), SearchPath::new(&[])),
            group,
            expected,
            compared: RefCell::default(),
            failures: RefCell::default(),
            done: Cell::new(false),
        }
    }

    fn compare(&self, kind: &str, sql: &str, sql2: &str, actual: Result<String, LimboError>) {
        let actual = actual.unwrap_or_else(|error| render_error(&error));
        let key = (kind.to_string(), sql.to_string(), sql2.to_string());
        let message = match self.expected.get(&key) {
            None => format!("{kind} {sql} {sql2}\n  no result of PostgreSQL: run expected/generate.py\n  typer:      {actual}"),
            Some(expected) if *expected != actual => {
                format!("{kind} {sql} {sql2}\n  PostgreSQL: {expected}\n  typer:      {actual}")
            }
            Some(_) => {
                self.compared.borrow_mut().insert(key);
                return;
            }
        };
        self.compared.borrow_mut().insert(key);
        self.failures.borrow_mut().push(message);
    }

    /// `SELECT sql FROM t`: the result column's typed tree and type.
    pub(super) fn expr(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
            typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
            let ty = typer.value_type(&expr, &CX)?;
            Ok(format!("{} :: {}", render(&expr), render_value_type(ty)))
        })();
        self.compare("expr", sql, "", result);
    }

    /// [T::expr] for a case where the typer must differ from PostgreSQL's parse analysis.
    /// The typer must give `typer_answer`, and PostgreSQL must give something else.
    pub(super) fn expr_differs(&self, sql: &str, mut expr: Expr, typer_answer: &str) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
            typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
            let ty = typer.value_type(&expr, &CX)?;
            Ok(format!("{} :: {}", render(&expr), render_value_type(ty)))
        })();
        let actual = result.unwrap_or_else(|error| render_error(&error));
        let key = ("expr".to_string(), sql.to_string(), String::new());
        let message = match self.expected.get(&key) {
            None => format!("expr {sql}\n  no result of PostgreSQL: run expected/generate.py"),
            Some(expected) if *expected == actual => {
                format!("expr {sql}\n  the typer no longer differs from PostgreSQL: {actual}")
            }
            Some(_) if actual != typer_answer => {
                format!("expr {sql}\n  wanted:     {typer_answer}\n  typer:      {actual}")
            }
            Some(_) => {
                self.compared.borrow_mut().insert(key);
                return;
            }
        };
        self.compared.borrow_mut().insert(key);
        self.failures.borrow_mut().push(message);
    }

    /// `CREATE PROCEDURE p(params) BEGIN ATOMIC SELECT sql FROM t; END`: the typed tree of
    /// `sql`, whose `$n` are the procedure's parameters.
    pub(super) fn atomic(&self, params: &str, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
            typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
            Ok(render(&expr))
        })();
        self.compare("atomic", params, sql, result);
    }

    /// `SELECT 1 FROM t WHERE sql`: the typed tree of the condition.
    pub(super) fn cond(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(
                &mut expr,
                ExprClauseKind::Condition { clause: "WHERE" },
                &CX,
            )?;
            Ok(render(&expr))
        })();
        self.compare("cond", sql, "", result);
    }

    /// `SELECT 1 FROM t LIMIT sql`: the typed tree of the row count.
    pub(super) fn limit(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(
                &mut expr,
                ExprClauseKind::LimitOffset { clause: "LIMIT" },
                &CX,
            )?;
            Ok(render(&expr))
        })();
        self.compare("limit", sql, "", result);
    }

    /// The query `sql`, whose first column has the values `inputs`.
    /// - `steps`: one kind for VALUES or JOIN USING. For a set operation, the kind of each
    ///   operation from the left, so `a UNION ALL b UNION c` is `[UnionAll, Union]`.
    ///
    /// A set operation and JOIN USING print only the column's type. PostgreSQL's planner, not
    /// its parse analysis, converts the arms of a set operation, and its merged USING column
    /// reads the subquery's output column, which the test has no node for.
    pub(super) fn query(&self, sql: &str, steps: &[UnifyKind], mut inputs: Vec<Expr>) {
        let mut typer = self.typer.statement();
        let result = (|| {
            for input in &mut inputs {
                bind(&mut typer, input, &CX)?;
            }
            match steps {
                [UnifyKind::Values] => {
                    // Core's unify_values_columns: unify, then finish each value.
                    let mut refs: Vec<&mut Expr> = inputs.iter_mut().collect();
                    let contexts: Vec<&dyn ColumnTypes> = refs.iter().map(|_| &CX as _).collect();
                    let ty = typer.unify(&mut refs, &contexts, UnifyKind::Values)?;
                    for input in &mut inputs {
                        typer.finish_expr(input, ExprClauseKind::ValuesRow, &CX)?;
                    }
                    Ok(format!(
                        "(values{}) :: {}",
                        render_list(&inputs),
                        render_value_type(ty)
                    ))
                }
                [UnifyKind::JoinUsing] => {
                    // PostgreSQL types the equality of the two columns before it merges them, so
                    // the equality's error comes first. Core's typed_using_equality at #13887 does
                    // the same.
                    let mut equality = op("=", inputs[0].clone(), inputs[1].clone());
                    typer.type_node(&mut equality, &CX)?;
                    let (left, right) = inputs.split_at_mut(1);
                    let ty = typer.unify(
                        &mut [&mut left[0], &mut right[0]],
                        &[&CX, &CX],
                        UnifyKind::JoinUsing,
                    )?;
                    Ok(render_value_type(ty))
                }
                steps => {
                    assert_eq!(steps.len() + 1, inputs.len(), "one kind per set operation");
                    // Core's unify_compound_columns: each operation unifies all arms to its left.
                    let mut ty = None;
                    for (index, step) in steps.iter().enumerate() {
                        let mut refs: Vec<&mut Expr> = inputs[..index + 2].iter_mut().collect();
                        let contexts: Vec<&dyn ColumnTypes> =
                            refs.iter().map(|_| &CX as _).collect();
                        ty = Some(typer.unify(&mut refs, &contexts, *step)?);
                    }
                    Ok(render_value_type(ty.expect("a set operation has two arms")))
                }
            }
        })();
        self.compare("query", sql, "", result);
    }

    /// `WITH RECURSIVE r(x) AS (SELECT first UNION ALL SELECT second FROM r) SELECT x FROM r`.
    /// `second` reads `t.stand_in` for `x`, so `stand_in` must have the type of `x`.
    pub(super) fn recursive(
        &self,
        first_sql: &str,
        second_sql: &str,
        mut first: Expr,
        stand_in: &str,
        mut second: Expr,
    ) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut first, &CX)?;
            typer.finish_expr(&mut first, ExprClauseKind::Result, &CX)?;
            typer.finish_result_list(&mut [&mut first], ResultListUse::SetOperationArm, &CX)?;
            let declared = typer.recursive_column_type(typer.value_type(&first, &CX)?);
            assert_eq!(
                declared,
                column_type(column_index(stand_in)),
                "the column {stand_in} cannot stand in for x of {first_sql}"
            );
            bind(&mut typer, &mut second, &CX)?;
            typer.finish_expr(&mut second, ExprClauseKind::Result, &CX)?;
            typer.finish_result_list(&mut [&mut second], ResultListUse::SetOperationArm, &CX)?;
            let overall = typer.unify(
                &mut [&mut first, &mut second],
                &[&CX, &CX],
                UnifyKind::UnionAll,
            )?;
            typer.check_recursive_column("r", 0, declared, overall)?;
            Ok(render_value_type(overall))
        })();
        self.compare("recursive", first_sql, second_sql, result);
    }

    /// `CREATE TABLE d (c column DEFAULT sql)`: the stored tree of the default.
    pub(super) fn default(&self, column: &str, sql: &str, column_type: ast::Type, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            let target = AssignTarget {
                column: "c",
                ty: self.typer.type_of_declaration(&column_type, None)?,
                kind: AssignKind::Default,
            };
            bind(&mut typer, &mut expr, &CX)?;
            typer.coerce_to_column(&mut expr, &target, &CX)?;
            typer.finish_expr(&mut expr, ExprClauseKind::Stored, &CX)?;
            Ok(render(&expr))
        })();
        self.compare("default", column, sql, result);
    }

    /// `INSERT INTO t (column) VALUES (sql)`: the tree that the column gets.
    pub(super) fn insert(&self, column: &str, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            self.assign_to(&mut typer, column, &mut expr)?;
            Ok(render(&expr))
        })();
        self.compare("insert", column, sql, result);
    }

    /// `PREPARE p AS INSERT INTO t (column) VALUES (sql)`: the parameter types.
    pub(super) fn insertparam(&self, column: &str, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            self.assign_to(&mut typer, column, &mut expr)?;
            let parameters = typer.finish_statement()?;
            Ok(format!("params={}", render_parameters(&parameters)))
        })();
        self.compare("insertparam", column, sql, result);
    }

    fn assign_to(
        &self,
        typer: &mut StatementTyperState,
        column: &str,
        expr: &mut Expr,
    ) -> Result<(), LimboError> {
        let target = AssignTarget {
            column,
            ty: column_type(column_index(column)),
            kind: AssignKind::Insert,
        };
        bind(typer, expr, &CX)?;
        typer.coerce_to_column(expr, &target, &CX)?;
        typer.finish_expr(expr, ExprClauseKind::Stored, &CX)
    }

    /// `PREPARE p AS SELECT sql FROM t`: the parameter types and the result column's type.
    /// PostgreSQL keeps no tree of a prepared statement that a query can read.
    pub(super) fn prepare(&self, sql: &str, expr: Expr) {
        let result = self.prepare_result(expr);
        self.compare("prepare", sql, "", result);
    }

    /// `PREPARE p (types) AS SELECT sql FROM t`.
    pub(super) fn prepared(&self, types: &str, sql: &str, expr: Expr) {
        let result = self.prepare_result(expr);
        self.compare("prepared", types, sql, result);
    }

    fn prepare_result(&self, mut expr: Expr) -> Result<String, LimboError> {
        let mut typer = self.typer.statement();
        bind(&mut typer, &mut expr, &CX)?;
        typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
        typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
        let parameters = typer.finish_statement()?;
        let result = typer.value_type(&expr, &CX)?;
        Ok(format!(
            "params={} result={}",
            render_parameters(&parameters),
            render_value_type(result)
        ))
    }

    /// `SELECT 1 FROM t WHERE sql`, where `sql` is `left IN (SELECT columns FROM t)`.
    pub(super) fn sublink(&self, sql: &str, left: Expr, columns: &[&str]) {
        self.sublink_case(sql, in_subquery(left), columns);
    }

    /// `SELECT 1 FROM t WHERE sql`, where `sql` is `left name ANY (SELECT columns FROM t)`, or ALL.
    pub(super) fn quantified_sublink(
        &self,
        sql: &str,
        name: &str,
        all: bool,
        left: Expr,
        columns: &[&str],
    ) {
        let expr = unresolved(Unresolved::QuantifiedSubLink {
            name: OperatorName::unqualified(name),
            all,
            left,
            subquery: row_value_subquery(),
        });
        self.sublink_case(sql, expr, columns);
    }

    fn sublink_case(&self, sql: &str, mut expr: Expr, columns: &[&str]) {
        let cx = Cx {
            subquery: columns
                .iter()
                .map(|name| column_type(column_index(name)))
                .collect(),
        };
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &cx)?;
            typer.finish_expr(
                &mut expr,
                ExprClauseKind::Condition { clause: "WHERE" },
                &cx,
            )?;
            Ok(render(&expr))
        })();
        self.compare("sublink", sql, "", result);
    }

    /// `SELECT 1 FROM t ORDER BY sql`: the key's tree, operators and whether it hashes.
    pub(super) fn orderby(&self, sql: &str, expr: Expr) {
        let result = self.sort_or_group(expr, turso_ast::typed::KeyRequirement::Order);
        self.compare("orderby", sql, "", result);
    }

    /// `SELECT 1 FROM t GROUP BY sql`.
    pub(super) fn groupby(&self, sql: &str, expr: Expr) {
        let result = self.sort_or_group(expr, turso_ast::typed::KeyRequirement::Equality);
        self.compare("groupby", sql, "", result);
    }

    fn sort_or_group(
        &self,
        mut expr: Expr,
        need: turso_ast::typed::KeyRequirement,
    ) -> Result<String, LimboError> {
        let mut typer = self.typer.statement();
        bind(&mut typer, &mut expr, &CX)?;
        typer.finish_expr(&mut expr, ExprClauseKind::SortOrGroup, &CX)?;
        let order = self.typer.key_order(typer.value_type(&expr, &CX)?, need)?;
        Ok(format!(
            "{} :: {} {} {}",
            render(&expr),
            order.equal.0,
            order.less.map_or(0, |less| less.0),
            order.hash.is_some()
        ))
    }

    /// `CREATE TABLE d (c sql)`: the column's type, typmod and collation.
    pub(super) fn coltype(&self, sql: &str, column_type: ast::Type, collation: Option<&str>) {
        let collation = collation.map(|name| Name::exact(name.to_string()));
        let result = self
            .typer
            .type_of_declaration(&column_type, collation.as_ref())
            .map(render_value_type);
        self.compare("coltype", sql, "", result);
    }

    /// Compares the value that the catalog query `sql` returns with `actual`.
    pub(super) fn catalog(&self, sql: &str, actual: String) {
        self.compare("catalog", sql, "", Ok(actual));
    }

    /// The btree member of an operator for an index search: `strategy key probe`, or empty.
    /// `key` is `operator key-type left|right`: the side of the operator that the index key is on.
    pub(super) fn keymember(&self, key: &str, actual: String) {
        self.compare("keymember", key, "", Ok(actual));
    }

    /// The hash functions of the `=` operator `operator` for a hash join: `left right`, or empty.
    pub(super) fn hashfuncs(&self, operator: &str, actual: String) {
        self.compare("hashfuncs", operator, "", Ok(actual));
    }

    /// The defaults that the typer appends to a call of `signature` that has `given` arguments,
    /// compared with the last defaults that pg_proc stores.
    pub(super) fn funcdefaults(&self, signature: &str, given: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
            let Expr::Typed(node) = &expr else {
                panic!("a call of a function is a typed node");
            };
            let Typed::Func { args, .. } = &**node else {
                panic!("a call of a function is a function node");
            };
            let given: usize = given.parse().expect("the number of written arguments");
            Ok(render_list(&args[given..]).trim().to_string())
        })();
        self.compare("funcdefaults", signature, given, result);
    }

    /// `CREATE TABLE p (a parent PRIMARY KEY)` and `CREATE TABLE c (x child REFERENCES p)`:
    /// pg_constraint's conpfeqop, conppeqop and conffeqop, and the operator family and input
    /// type of the primary key's operator class.
    pub(super) fn fkey(
        &self,
        child: &str,
        parent: &str,
        actual: &Result<ForeignKeyOperators, LimboError>,
    ) {
        let actual = match actual {
            Ok(operators) => Ok(format!(
                "{} {} {} {} {}",
                operators.pfeqop,
                operators.ppeqop,
                operators.ffeqop,
                operators.opfamily,
                operators.opcintype
            )),
            Err(error) => Err(error.clone()),
        };
        self.compare("fkey", child, parent, actual);
    }

    /// `SELECT * FROM sql`, where `sql` is the call `call`: the table name and the columns.
    /// The harness writes the Func node of a set-returning call, as core does at #13887.
    pub(super) fn fromfunc(
        &self,
        sql: &str,
        mut call: Expr,
        alias: Option<&str>,
        columns: Option<ast::TableCallColumns>,
    ) {
        let mut typer = self.typer.statement();
        let result = (|| {
            let Expr::FunctionCall { name, args, .. } = &mut call else {
                panic!("fromfunc takes a call");
            };
            let name = name.as_str().to_string();
            for arg in args.iter_mut() {
                bind(&mut typer, arg, &CX)?;
            }
            let chosen = typer.resolve_call(&mut call, &CX)?;
            if chosen.kind == CallKind::SetReturning {
                let Expr::FunctionCall { args, .. } = std::mem::take(&mut call) else {
                    panic!("the typer keeps the call node of a set-returning call");
                };
                let turso_ast::typed::CallTarget::Function(function) = chosen.target else {
                    panic!("a set-returning call calls a function");
                };
                call = Expr::Typed(Box::new(Typed::Func {
                    function,
                    args: args.into_iter().map(|arg| *arg).collect(),
                    result: chosen.result.ty,
                    collation: CollationId::NONE,
                    input_collation: CollationId::NONE,
                    format: CoercionForm::ExplicitCall,
                }));
            }
            typer.finish_expr(&mut call, ExprClauseKind::FromFunction, &CX)?;
            let (table, columns) =
                typer.function_columns(&call, &name, alias, columns.as_ref(), &CX)?;
            let columns: Vec<String> = columns
                .into_iter()
                .map(|(name, ty)| format!("{name} {}", render_value_type(ty)))
                .collect();
            Ok(format!("{table}: {}", columns.join(",")))
        })();
        self.compare("fromfunc", sql, "", result);
    }

    /// `CREATE TABLE d AS SELECT sql AS c FROM t`: the type, typmod and collation that the
    /// declaration of `c` that the typer writes reads back as.
    pub(super) fn ctas(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr, &CX)?;
            typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
            typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
            let ty = typer.value_type(&expr, &CX)?;
            let (declared, collation) = self.typer.declaration_of_type("c", ty)?;
            self.typer
                .type_of_declaration(&declared, collation.as_ref())
                .map(render_value_type)
        })();
        self.compare("ctas", sql, "", result);
    }

    /// The `=` operator that the typer finds for the type names `types` (`left right`), or
    /// empty.
    pub(super) fn eqop(&self, types: &str) {
        let result = (|| {
            let [left, right] = types.split(' ').collect::<Vec<_>>()[..] else {
                panic!("eqop takes two type names");
            };
            let operator = self
                .typer
                .equality_operator(self.type_oid(left)?, self.type_oid(right)?)?;
            Ok(operator.map_or(String::new(), |operator| operator.to_string()))
        })();
        self.compare("eqop", types, "", result);
    }

    /// `CREATE INDEX ON x (c)` for a column `c` of type `type_name`: the operator class.
    pub(super) fn opclass(&self, type_name: &str) {
        let result = (|| {
            let opclass = self.typer.index_key_opclass(self.type_oid(type_name)?)?;
            Ok(opclass.to_string())
        })();
        self.compare("opclass", type_name, "", result);
    }

    /// `CREATE FUNCTION f(x sql)`: the type of the parameter `x`, declared as `type_name`.
    pub(super) fn funcparam(&self, sql: &str, type_name: ast::Type) {
        let result = self
            .typer
            .sql_function_parameter_type(&type_name)
            .map(|oid| oid.to_string());
        self.compare("funcparam", sql, "", result);
    }

    /// `CREATE FUNCTION f(arguments) RETURNS result LANGUAGE sql`: the checks of the types.
    /// `arguments` is a list of type names separated by ", ".
    pub(super) fn funcsig(&self, arguments: &str, result_type: &str) {
        let result = (|| {
            let mut argument_types = Vec::new();
            for name in arguments.split(", ").filter(|name| !name.is_empty()) {
                argument_types.push(self.type_oid(name)?);
            }
            let return_type = self.type_oid(result_type)?;
            self.typer
                .check_procedure_signature(return_type, &argument_types)?;
            self.typer
                .check_sql_function_types(return_type, &argument_types)?;
            Ok("ok".to_string())
        })();
        self.compare("funcsig", arguments, result_type, result);
    }

    /// A function that returns `result_type` and whose body is `SELECT sql`: "ok", or the
    /// error. PostgreSQL stores no tree of the converted body, so only the error is compared.
    pub(super) fn sqlbody(&self, result_type: &str, sql: &str, body: Expr) {
        let result = self.sql_body(result_type, body).map(|_| "ok".to_string());
        self.compare("sqlbody", result_type, sql, result);
    }

    /// The tree of the body `body` after [StatementTyperState::coerce_sql_body_to_result].
    pub(super) fn sql_body(&self, result_type: &str, mut body: Expr) -> Result<String, LimboError> {
        let mut typer = self.typer.statement();
        let result = self.typer.type_of_declaration(&ty(result_type), None)?;
        bind(&mut typer, &mut body, &CX)?;
        typer.finish_expr(&mut body, ExprClauseKind::Result, &CX)?;
        typer.coerce_sql_body_to_result(&mut body, result, &CX)?;
        Ok(render(&body))
    }

    /// The tree of the body `body` of a strict SQL function after
    /// [StatementTyperState::make_sql_body_strict]. `parameters` are the parameter types.
    pub(super) fn strict_body(
        &self,
        parameters: &[&str],
        mut body: Expr,
    ) -> Result<String, LimboError> {
        let mut typer = self.typer.statement();
        let mut types = Vec::new();
        for name in parameters {
            types.push(self.typer.type_of_declaration(&ty(name), None)?.ty);
        }
        bind(&mut typer, &mut body, &CX)?;
        typer.finish_expr(&mut body, ExprClauseKind::Result, &CX)?;
        typer.make_sql_body_strict(&mut body, &types, &CX)?;
        Ok(render(&body))
    }

    /// The type name `sql`, read as to_regtype does (`soft`) or as regtype input does:
    /// `oid typmod`, or empty for a soft miss.
    pub(super) fn regtype(&self, sql: &str, mode: &str, type_name: ast::Type) {
        let soft = match mode {
            "soft" => true,
            "hard" => false,
            other => panic!("regtype takes soft or hard, not {other}"),
        };
        let result = self
            .typer
            .parse_type_string_lookup(&type_name, soft)
            .map(|found| found.map_or(String::new(), |(oid, typmod)| format!("{oid} {typmod}")));
        self.compare("regtype", sql, mode, result);
    }

    /// The oid of the type `name`, which has no modifier.
    fn type_oid(&self, name: &str) -> Result<u32, LimboError> {
        Ok(self.typer.type_of_declaration(&ty(name), None)?.ty.id.0)
    }

    /// `WITH RECURSIVE r(c) AS (SELECT c FROM x UNION SELECT c FROM r)` for a column of the
    /// user type `type_name`: "ok", or the error.
    pub(super) fn recunion(&self, type_name: &str, actual: Result<String, LimboError>) {
        self.compare("recunion", type_name, "", actual);
    }

    pub(super) fn typer(&self) -> &TyperState {
        &self.typer
    }

    /// The typer's result for `expr`, for a case that the typer refuses and PostgreSQL accepts.
    pub(super) fn typer_only(&self, mut expr: Expr) -> Result<String, LimboError> {
        let mut typer = self.typer.statement();
        bind(&mut typer, &mut expr, &CX)?;
        typer.finish_expr(&mut expr, ExprClauseKind::Result, &CX)?;
        Ok(render(&expr))
    }

    /// Fails the test when a case differs from PostgreSQL, or when `expected/pg18.tsv` has a
    /// case of this test that the test did not run.
    pub(super) fn done(self) {
        self.done.set(true);
        let mut failures = self.failures.take();
        let compared = self.compared.take();
        let mut stale: Vec<String> = self
            .expected
            .keys()
            .filter(|key| !compared.contains(*key))
            .map(|(kind, sql, sql2)| {
                format!(
                    "{kind} {sql} {sql2}\n  pg18.tsv has this case of {}, but the test has not: run expected/generate.py",
                    self.group
                )
            })
            .collect();
        stale.sort();
        failures.extend(stale);
        assert!(
            failures.is_empty(),
            "{} cases differ from PostgreSQL:\n\n{}",
            failures.len(),
            failures.join("\n\n")
        );
    }
}

impl Drop for T {
    fn drop(&mut self) {
        // A test that panics already fails, and a second panic would abort.
        if !std::thread::panicking() {
            assert!(
                self.done.get(),
                "the test {} does not call T::done",
                self.group
            );
        }
    }
}

fn render_parameters(parameters: &[DialectType]) -> String {
    let ids: Vec<String> = parameters.iter().map(|ty| ty.id.0.to_string()).collect();
    format!("{{{}}}", ids.join(","))
}

/// Calls the production port of `function` in a new session, as a direct call.
fn call_port(function: u32, args: &[Value]) -> Result<Value, LimboError> {
    oid_function_call(function, &Site::default(), &FixedSession::default(), args)
}

/// The typed node's form of a port's value, as core's typer environment writes it.
fn datum_of_value(value: Value) -> Datum {
    match value {
        Value::Null => Datum::Null,
        Value::Numeric(Numeric::Integer(integer)) => Datum::Integer(integer),
        Value::Numeric(Numeric::Float(float)) => Datum::Float(f64::from(float).to_bits()),
        Value::Text(text) => Datum::Text(text.as_str().to_string()),
        Value::Blob(blob) => Datum::Blob(blob.to_vec()),
    }
}

/// The text that the production port of the type's output function writes for `value`.
/// PostgreSQL's side prints the text that its own output function writes.
fn output_text(value: &Datum, ty: u32) -> String {
    let value = match value {
        Datum::Null => unreachable!("the caller prints NULL itself"),
        Datum::Integer(integer) => Value::from_i64(*integer),
        Datum::Float(bits) => Value::from_f64(f64::from_bits(*bits)),
        Datum::Text(text) => Value::build_text(text.clone()),
        Datum::Blob(bytes) => {
            Value::from_blob(ValueBlob::try_from_iter(bytes.iter().copied()).expect(ALLOC_ERR_MSG))
        }
    };
    let typoutput = Builtins
        .type_by_oid(ty)
        .unwrap_or_else(|| panic!("the constant's type {ty} is built in"))
        .typoutput;
    match call_port(typoutput, &[value]) {
        Ok(Value::Text(text)) => text.as_str().to_string(),
        Ok(other) => panic!("the output function of type {ty} returned {other:?}"),
        Err(error) => {
            let error = dialect_error(&error);
            format!("<{} {}>", error.code, error.message)
        }
    }
}

fn column_type(column: usize) -> ValueType {
    let (_, ty, modifier, collation) = COLUMNS[column];
    ValueType {
        ty: DialectType {
            id: TypeId(ty),
            modifier: TypeMod(modifier),
        },
        collation: CollationId(collation),
    }
}

fn column_index(name: &str) -> usize {
    COLUMNS
        .iter()
        .position(|column| column.0 == name)
        .unwrap_or_else(|| panic!("the table t has no column {name}"))
}

/// The subquery of `x < ANY (SELECT ..)`: name binding binds it as a row value.
fn row_value_subquery() -> Expr {
    Expr::SubqueryResult {
        subquery_id: TableInternalId::default(),
        lhs: None,
        not_in: false,
        query_type: SubqueryType::RowValue {
            result_reg_start: 0,
            num_regs: 1,
            column: 0,
            row_count_reg: None,
        },
    }
}

/// `left IN (SELECT ..)` as the binder hands it to the typer: the subquery's columns come from
/// [Cx::subquery_columns].
fn in_subquery(left: Expr) -> Expr {
    Expr::SubqueryResult {
        subquery_id: TableInternalId::default(),
        lhs: Some(Box::new(left)),
        not_in: false,
        query_type: SubqueryType::In {
            cursor_id: 0,
            affinity_str: Arc::new(String::new()),
            tests: Vec::new(),
            scan: false,
            row_test: Default::default(),
        },
    }
}
