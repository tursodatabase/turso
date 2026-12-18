//! The harness of the typer tests.
//!
//! A test writes the bound AST of a piece of SQL by hand and gives it to the
//! typer through the hooks, in the order in which the engine's name binding
//! calls them. The harness prints the typed tree and compares it with what
//! PostgreSQL 18 made of the same SQL text: `expected/pg18.tsv`, which
//! `expected/generate.py` writes from a running server.

#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;

use crate::typing::{Builtins, Environment, Error, SearchPath, StatementTyper, Typer};
use turso_ast::typed::{
    AssignKind, AssignTarget, BooleanTest, CallKind, CallShape, ExprPlace, ResultListUse,
    SqlValueFunction, UnifyPlace,
};
use turso_ast::{
    self as ast, BoundTypes, CollationId, Datum, DialectType, Distinctness, Expr, FunctionTail,
    Literal, Name, Operator, OperatorName, Parameter, SortOrder, SortedColumn, TableInternalId,
    TypeId, TypeMod, Typed, UnaryOperator, Unresolved, ValueType,
};

/// The columns of the table `t` of the tests: name, type, modifier and
/// collation. `expected/generate.py` creates the same table, and
/// [T::new] checks this list against the columns of that table.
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

/// The engine functions that parse analysis calls, for the tests. It reads
/// the constants of the integer types and of boolean as PostgreSQL does, and
/// keeps the text of a constant of another type.
struct Env;

impl Environment for Env {
    fn input(
        &self,
        input_function: u32,
        text: &str,
        _ioparam: u32,
        _typmod: i32,
    ) -> Result<Datum, Error> {
        let invalid = |name: &str| {
            Error::new(
                "22P02",
                format!("invalid input syntax for type {name}: \"{text}\""),
            )
        };
        let trimmed = text.trim();
        match input_function {
            // int2in, int4in and int8in.
            38 => trimmed
                .parse::<i16>()
                .map(|value| Datum::Integer(value.into()))
                .map_err(|_| invalid("smallint")),
            42 => trimmed
                .parse::<i32>()
                .map(|value| Datum::Integer(value.into()))
                .map_err(|_| invalid("integer")),
            460 => trimmed
                .parse::<i64>()
                .map(Datum::Integer)
                .map_err(|_| invalid("bigint")),
            // boolin.
            1242 => match trimmed.to_ascii_lowercase().as_str() {
                "t" | "true" | "y" | "yes" | "on" | "1" => Ok(Datum::Integer(1)),
                "f" | "false" | "n" | "no" | "off" | "0" => Ok(Datum::Integer(0)),
                _ => Err(invalid("boolean")),
            },
            _ => Ok(Datum::Text(text.to_string())),
        }
    }

    fn typmod_in(&self, typmodin: u32, modifiers: &[&str]) -> Result<i32, Error> {
        let numbers: Vec<i32> = modifiers
            .iter()
            .map(|modifier| modifier.parse().expect("the tests write integer modifiers"))
            .collect();
        match typmodin {
            // numerictypmodin.
            2917 => {
                let precision = numbers[0];
                if !(1..=1000).contains(&precision) {
                    return Err(Error::new(
                        "22023",
                        format!("NUMERIC precision {precision} must be between 1 and 1000"),
                    ));
                }
                let scale = numbers.get(1).copied().unwrap_or(0);
                Ok(((precision << 16) | (scale & 0x7ff)) + 4)
            }
            // bpchartypmodin and varchartypmodin.
            2913 | 2915 => Ok(numbers[0] + 4),
            // timestamptypmodin, timestamptztypmodin, timetypmodin and
            // timetztypmodin.
            2905 | 2907 | 2909 | 2911 => Ok(numbers[0]),
            other => panic!("the tests have no typmod-in function {other}"),
        }
    }

    fn typmod_out(&self, typmodout: u32, typmod: i32) -> String {
        match typmodout {
            // numerictypmodout.
            2918 => {
                let packed = typmod - 4;
                format!("({},{})", (packed >> 16) & 0xffff, packed & 0x7ff)
            }
            // bpchartypmodout and varchartypmodout.
            2914 | 2916 => format!("({})", typmod - 4),
            2906 | 2908 | 2910 | 2912 => format!("({typmod})"),
            other => panic!("the tests have no typmod-out function {other}"),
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

/// The typing context of the tests: the columns of the table `t`.
struct Cx;

impl BoundTypes for Cx {
    fn column_type(&self, _table: TableInternalId, column: usize) -> ValueType {
        let (_, ty, modifier, collation) = COLUMNS[column];
        ValueType {
            ty: DialectType {
                id: TypeId(ty),
                modifier: TypeMod(modifier),
            },
            collation: CollationId(collation),
        }
    }

    fn subquery_columns(&self, _subquery_id: TableInternalId) -> Vec<ValueType> {
        panic!("the tests have no subquery")
    }
}

static CX: Cx = Cx;

// The AST of the tests, as the translator of the PostgreSQL parser writes it.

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

fn fals() -> Expr {
    Expr::Literal(Literal::False)
}

/// A column of the table `t`, bound.
pub(super) fn col(name: &str) -> Expr {
    let column = COLUMNS
        .iter()
        .position(|column| column.0 == name)
        .unwrap_or_else(|| panic!("the table t has no column {name}"));
    Expr::Column {
        database: None,
        table: TableInternalId::default(),
        column,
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

/// A bit-string constant as the scanner of PostgreSQL passes it on: `b101`
/// for `B'101'` and `x1F` for `X'1F'`.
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
    Expr::Array {
        elements: elements.into_iter().map(Box::new).collect(),
    }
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

/// Types `expr` from its leaves, as the engine's name binding does: the
/// children of a node, then the node.
fn bind(typer: &mut StatementTyper, expr: &mut Expr) -> Result<(), Error> {
    match expr {
        Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. } => return bind_call(typer, expr),
        Expr::Cast { expr: operand, .. } => bind_cast_operand(typer, operand)?,
        Expr::Unresolved(node) => node.for_each_child_mut(&mut |child| bind(typer, child))?,
        Expr::Binary(left, _, right) => {
            bind(typer, left)?;
            bind(typer, right)?;
        }
        Expr::Unary(_, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) | Expr::Collate(arg, _) => {
            bind(typer, arg)?
        }
        Expr::Between {
            lhs, start, end, ..
        } => {
            bind(typer, lhs)?;
            bind(typer, start)?;
            bind(typer, end)?;
        }
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(base) = base {
                bind(typer, base)?;
            }
            for (when, then) in when_then_pairs {
                bind(typer, when)?;
                bind(typer, then)?;
            }
            if let Some(else_expr) = else_expr {
                bind(typer, else_expr)?;
            }
        }
        Expr::InList { lhs, rhs, .. } => {
            bind(typer, lhs)?;
            for item in rhs {
                bind(typer, item)?;
            }
        }
        Expr::Array { elements } | Expr::Parenthesized(elements) => {
            for element in elements {
                bind(typer, element)?;
            }
        }
        _ => {}
    }
    typer.type_node(expr, &CX)
}

/// The operand of a cast. PostgreSQL gives an `ARRAY[]` that is cast the
/// element type of the cast, so the typer gets it with its elements typed
/// and the array itself not.
fn bind_cast_operand(typer: &mut StatementTyper, operand: &mut Expr) -> Result<(), Error> {
    if let Expr::Array { elements } = operand {
        for element in elements {
            bind_cast_operand(typer, element)?;
        }
        return Ok(());
    }
    bind(typer, operand)
}

/// A call: its parts, then the choice of the function, then the node of an
/// aggregate, which name binding writes.
fn bind_call(typer: &mut StatementTyper, expr: &mut Expr) -> Result<(), Error> {
    let shape = match expr {
        Expr::FunctionCall {
            distinctness,
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => {
            for arg in args.iter_mut() {
                bind(typer, arg)?;
            }
            for term in order_by.iter_mut().chain(within_group.iter_mut()) {
                bind(typer, &mut term.expr)?;
            }
            if let Some(filter) = &mut filter_over.filter_clause {
                bind(typer, filter)?;
                typer.finish(filter, ExprPlace::Condition { clause: "FILTER" }, &CX)?;
            }
            CallShape {
                star: false,
                distinct: distinctness.is_some(),
                ordered: !order_by.is_empty(),
                within_group: !within_group.is_empty(),
                filter: filter_over.filter_clause.is_some(),
                over: false,
            }
        }
        Expr::FunctionCallStar { filter_over, .. } => {
            if let Some(filter) = &mut filter_over.filter_clause {
                bind(typer, filter)?;
                typer.finish(filter, ExprPlace::Condition { clause: "FILTER" }, &CX)?;
            }
            CallShape {
                star: true,
                distinct: false,
                ordered: false,
                within_group: false,
                filter: filter_over.filter_clause.is_some(),
                over: false,
            }
        }
        _ => unreachable!(),
    };
    let chosen = typer.call(expr, shape, &CX)?;
    match chosen.kind {
        CallKind::Scalar => Ok(()),
        CallKind::Aggregate => {
            let (star, distinctness, args, order_by, within_group, filter_over) =
                match std::mem::take(expr) {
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
                distinct: distinctness.is_some(),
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
        CallKind::Window | CallKind::SetReturning => Ok(()),
    }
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

fn const_value(value: &Datum, ty: u32) -> String {
    match (value, ty) {
        (Datum::Null, _) => "null".to_string(),
        (Datum::Integer(value), 16 | 21 | 23 | 20) => value.to_string(),
        (Datum::Text(value), 25 | 705) => format!("\"{value}\""),
        (_, 16 | 21 | 23 | 20 | 25 | 705) => format!("<{value:?}>"),
        _ => "_".to_string(),
    }
}

/// The tree in the form that `expected/generate.py` prints PostgreSQL's
/// tree in.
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
        Expr::Typed(node) => render_typed(node),
        other => {
            let name: &'static str = other.into();
            format!("<{name}>")
        }
    }
}

fn render_typed(node: &Typed) -> String {
    match node {
        Typed::InlinableCall { call, body } => {
            format!("(inlinable {} {})", render(call), render(body))
        }
        Typed::Const {
            value,
            ty,
            collation,
        } => format!(
            "(const {} {} {} {})",
            ty.id.0,
            ty.modifier.0,
            collation.0,
            const_value(value, ty.id.0)
        ),
        Typed::Param {
            parameter,
            ty,
            collation,
        } => format!(
            "(param {} {} {} {})",
            parameter.index, ty.id.0, ty.modifier.0, collation.0
        ),
        Typed::ExecParam {
            register,
            ty,
            collation,
        } => format!(
            "(execparam {} {} {} {})",
            register, ty.id.0, ty.modifier.0, collation.0
        ),
        Typed::Func {
            function,
            args,
            result,
            collation,
            input_collation,
            format: _,
        } => format!(
            "(func {} {} {} {}{})",
            function.0,
            result.id.0,
            collation.0,
            input_collation.0,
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
            format: _,
        } => format!(
            "(relabel {} {} {} {})",
            ty.id.0,
            ty.modifier.0,
            collation.0,
            render(arg)
        ),
        Typed::CoerceViaIo {
            arg,
            source: _source,
            ty,
            collation,
            format: _,
        } => {
            format!("(viaio {} {} {})", ty.0, collation.0, render(arg))
        }
        Typed::ArrayCoerce {
            arg,
            element,
            ty,
            collation,
            format: _,
        } => format!(
            "(arraycoerce {} {} {} {} {})",
            ty.id.0,
            ty.modifier.0,
            collation.0,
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
        Typed::CoerceToDomain {
            arg,
            ty,
            collation,
            format: _,
        } => {
            format!("(coercetodomain {} {} {})", ty.0, collation.0, render(arg))
        }
        Typed::CoerceToDomainValue { ty, collation } => format!(
            "(coercetodomainvalue {} {} {})",
            ty.id.0, ty.modifier.0, collation.0
        ),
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
        Typed::Row {
            args,
            ty,
            format: _,
        } => format!("(row {}{})", ty.0, render_list(args)),
        Typed::Coalesce {
            ty,
            collation,
            args,
        } => format!("(coalesce {} {}{})", ty.0, collation.0, render_list(args)),
        Typed::MinMax {
            greatest,
            ty,
            args,
            collation,
            input_collation,
            ..
        } => format!(
            "({} {} {} {}{})",
            if *greatest { "greatest" } else { "least" },
            ty.0,
            collation.0,
            input_collation.0,
            render_list(args)
        ),
        Typed::BooleanTest { arg, test } => format!("(booltest {test:?} {})", render(arg)),
        Typed::RowNullTest { arg, is_null } => format!(
            "({} row {})",
            if *is_null { "isnull" } else { "notnull" },
            render(arg)
        ),
        Typed::SqlValueFunction { function, ty } => {
            format!("(sqlvalue {function:?} {} {})", ty.id.0, ty.modifier.0)
        }
        Typed::SubscriptingRef {
            container,
            container_type,
            element,
            result,
            collation,
            upper,
            lower,
        } => {
            let bounds = |bounds: &[Option<Expr>]| {
                bounds
                    .iter()
                    .map(|bound| bound.as_ref().map_or("-".to_string(), render))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            format!(
                "(subscript {} {} {} {} {} {} (upper {}) (lower {}))",
                container_type.0,
                element.0,
                result.id.0,
                result.modifier.0,
                collation.0,
                render(container),
                bounds(upper),
                bounds(lower)
            )
        }
        Typed::ArraySubLink {
            subquery,
            ty,
            collation,
        } => format!(
            "(array_sublink {} {} {})",
            ty.0,
            collation.0,
            render(subquery)
        ),
        Typed::Aggregate {
            function,
            star,
            distinct,
            args,
            order_by,
            within_group,
            filter,
            result,
            collation,
            input_collation,
            ..
        } => {
            let order: Vec<Expr> = order_by.iter().map(|term| (*term.expr).clone()).collect();
            // PostgreSQL keeps the direct arguments of WITHIN GROUP apart,
            // and its aggregated arguments are the sort keys.
            let (direct, aggregated): (&[Expr], &[Expr]) = if *within_group {
                (args, &order)
            } else {
                (&[], args)
            };
            format!(
                "(agg {} {} {} {} {} {} (direct{}) (args{}) (order{}) {})",
                function.0,
                result.id.0,
                collation.0,
                input_collation.0,
                if *star { "star" } else { "-" },
                if *distinct { "distinct" } else { "-" },
                render_list(direct),
                render_list(aggregated),
                render_list(&order),
                filter.as_ref().map_or("-".to_string(), render)
            )
        }
    }
}

fn render_error(error: &Error) -> String {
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

/// The cases of one test, and what PostgreSQL 18 made of each of them.
pub(super) struct T {
    typer: Typer,
    expected: HashMap<(String, String, String), String>,
    failures: RefCell<Vec<String>>,
}

impl T {
    pub(super) fn new() -> Self {
        let mut expected = HashMap::new();
        for line in include_str!("../expected/pg18.tsv").lines() {
            let mut fields = line.splitn(4, '\t');
            let kind = fields.next().unwrap().to_string();
            let sql = fields.next().unwrap().to_string();
            let sql2 = fields.next().unwrap().to_string();
            let result = fields.next().unwrap().to_string();
            expected.insert((kind, sql, sql2), result);
        }
        let columns: Vec<String> = COLUMNS
            .iter()
            .map(|(name, ty, modifier, collation)| format!("{name} {ty} {modifier} {collation}"))
            .collect();
        assert_eq!(
            expected[&("columns".to_string(), String::new(), String::new())],
            columns.join(","),
            "the columns of the table t of PostgreSQL"
        );
        Self {
            typer: Typer::new(Arc::new(Builtins), Arc::new(Env), SearchPath::new(&[])),
            expected,
            failures: RefCell::default(),
        }
    }

    fn compare(&self, kind: &str, sql: &str, sql2: &str, actual: Result<String, Error>) {
        let actual = actual.unwrap_or_else(|error| render_error(&error));
        let key = (kind.to_string(), sql.to_string(), sql2.to_string());
        let message = match self.expected.get(&key) {
            None => format!("{kind} {sql} {sql2}\n  no result of PostgreSQL: run expected/generate.py\n  typer:      {actual}"),
            Some(expected) if *expected != actual => {
                format!("{kind} {sql} {sql2}\n  PostgreSQL: {expected}\n  typer:      {actual}")
            }
            Some(_) => return,
        };
        self.failures.borrow_mut().push(message);
    }

    /// `SELECT sql FROM t`: the typed tree of the result column and its
    /// type.
    pub(super) fn expr(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr)?;
            typer.finish(&mut expr, ExprPlace::Result, &CX)?;
            typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
            let ty = typer.value_type(&expr, &CX)?;
            Ok(format!("{} :: {}", render(&expr), render_value_type(ty)))
        })();
        self.compare("expr", sql, "", result);
    }

    /// `SELECT 1 FROM t WHERE sql`: the typed tree of the condition.
    pub(super) fn cond(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr)?;
            typer.finish(&mut expr, ExprPlace::Condition { clause: "WHERE" }, &CX)?;
            Ok(render(&expr))
        })();
        self.compare("cond", sql, "", result);
    }

    /// `SELECT 1 FROM t LIMIT sql`: the typed tree of the row count.
    pub(super) fn limit(&self, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr)?;
            typer.finish(&mut expr, ExprPlace::RowCount { clause: "LIMIT" }, &CX)?;
            Ok(render(&expr))
        })();
        self.compare("limit", sql, "", result);
    }

    /// The query `sql`, whose first column takes the common type of
    /// `inputs`: the type of that column.
    pub(super) fn query(&self, sql: &str, place: UnifyPlace, mut inputs: Vec<Expr>) {
        let mut typer = self.typer.statement();
        let result = (|| {
            for input in &mut inputs {
                bind(&mut typer, input)?;
            }
            if place == UnifyPlace::JoinUsing {
                // PostgreSQL types the equality of the two columns before it
                // merges them (transformJoinUsingClause), so the error of
                // the equality comes first.
                let mut equality = op("=", inputs[0].clone(), inputs[1].clone());
                typer.type_node(&mut equality, &CX)?;
            }
            let mut inputs: Vec<&mut Expr> = inputs.iter_mut().collect();
            let contexts: Vec<&dyn BoundTypes> = inputs.iter().map(|_| &CX as _).collect();
            let ty = typer.unify(&mut inputs, &contexts, place)?;
            Ok(render_value_type(ty))
        })();
        self.compare("query", sql, "", result);
    }

    /// `WITH RECURSIVE r(x) AS (SELECT first UNION ALL SELECT second FROM r)
    /// SELECT x FROM r`: the type of the column. `second` reads the column
    /// `stand_in` of the table `t` where the SQL reads `x`, so `stand_in`
    /// must have the type that the recursive term reads for `x`.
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
            bind(&mut typer, &mut first)?;
            typer.finish(&mut first, ExprPlace::Result, &CX)?;
            typer.finish_result_list(&mut [&mut first], ResultListUse::SetOperationArm, &CX)?;
            let declared = typer.recursive_column_type(typer.value_type(&first, &CX)?);
            let column = COLUMNS.iter().position(|c| c.0 == stand_in).unwrap();
            assert_eq!(
                declared,
                CX.column_type(TableInternalId::default(), column),
                "the column {stand_in} cannot stand in for x of {first_sql}"
            );
            bind(&mut typer, &mut second)?;
            typer.finish(&mut second, ExprPlace::Result, &CX)?;
            typer.finish_result_list(&mut [&mut second], ResultListUse::SetOperationArm, &CX)?;
            let overall = typer.unify(
                &mut [&mut first, &mut second],
                &[&CX, &CX],
                UnifyPlace::Union,
            )?;
            typer.check_recursive_column("r", 0, declared, overall)?;
            Ok(render_value_type(overall))
        })();
        self.compare("recursive", first_sql, second_sql, result);
    }

    /// `CREATE TABLE d (c column DEFAULT sql)`: the stored tree of the
    /// default.
    pub(super) fn default(&self, column: &str, sql: &str, column_type: ast::Type, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            let target = AssignTarget {
                column: "c",
                ty: self.typer.column_type(&column_type, None)?,
                kind: AssignKind::Default,
            };
            bind(&mut typer, &mut expr)?;
            typer.assign(&mut expr, &target, &CX)?;
            typer.finish(&mut expr, ExprPlace::Stored, &CX)?;
            Ok(render(&expr))
        })();
        self.compare("default", column, sql, result);
    }

    /// `INSERT INTO t (column) VALUES (sql)`: whether parse analysis accepts
    /// the value.
    pub(super) fn insert(&self, column: &str, sql: &str, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            let target = AssignTarget {
                column,
                ty: CX.column_type(
                    TableInternalId::default(),
                    COLUMNS.iter().position(|c| c.0 == column).unwrap(),
                ),
                kind: AssignKind::Insert,
            };
            bind(&mut typer, &mut expr)?;
            typer.assign(&mut expr, &target, &CX)?;
            typer.finish(&mut expr, ExprPlace::Stored, &CX)?;
            Ok("ok".to_string())
        })();
        self.compare("insert", column, sql, result);
    }

    /// `PREPARE p AS SELECT sql FROM t`: the types of the parameters and of
    /// the result column.
    pub(super) fn prepare(&self, sql: &str, expr: Expr) {
        let result = self.prepare_result(expr);
        self.compare("prepare", sql, "", result);
    }

    /// `PREPARE p (types) AS SELECT sql FROM t`.
    pub(super) fn prepared(&self, types: &str, sql: &str, expr: Expr) {
        let result = self.prepare_result(expr);
        self.compare("prepared", types, sql, result);
    }

    fn prepare_result(&self, mut expr: Expr) -> Result<String, Error> {
        let mut typer = self.typer.statement();
        bind(&mut typer, &mut expr)?;
        typer.finish(&mut expr, ExprPlace::Result, &CX)?;
        typer.finish_result_list(&mut [&mut expr], ResultListUse::Query, &CX)?;
        let parameters = typer.finish_statement()?;
        let parameters: Vec<String> = parameters.iter().map(|ty| ty.id.0.to_string()).collect();
        let result = typer.value_type(&expr, &CX)?;
        Ok(format!(
            "params={{{}}} results={{{}}}",
            parameters.join(","),
            result.ty.id.0
        ))
    }

    /// `SELECT 1 FROM t WHERE sql`, where `sql` compares `left` with the
    /// subquery `SELECT columns FROM t` by `operator`: the comparison of
    /// each column.
    pub(super) fn sublink(
        &self,
        sql: &str,
        operator: &str,
        mut left: Expr,
        columns: &[&str],
        negate: bool,
    ) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut left)?;
            let columns: Vec<ValueType> = columns
                .iter()
                .map(|name| {
                    let column = COLUMNS.iter().position(|c| c.0 == *name).unwrap();
                    CX.column_type(TableInternalId::default(), column)
                })
                .collect();
            let test = typer.parse(&CX).sublink_test(
                &OperatorName::unqualified(operator),
                left,
                &columns,
            )?;
            let mut text = if test.columns.len() == 1 {
                render(&test.columns[0])
            } else {
                format!(
                    "({}{})",
                    if test.any_column { "or" } else { "and" },
                    render_list(&test.columns)
                )
            };
            text = format!("(sublink {text})");
            if negate {
                text = format!("(not {text})");
            }
            Ok(text)
        })();
        self.compare("sublink", sql, "", result);
    }

    /// `SELECT 1 FROM t ORDER BY sql`: the typed tree of the sort key, and
    /// its equality operator, its ordering operator and whether it can be
    /// hashed.
    pub(super) fn orderby(&self, sql: &str, expr: Expr) {
        let result = self.sort_or_group(expr, turso_ast::typed::KeyNeed::Order);
        self.compare("orderby", sql, "", result);
    }

    /// `SELECT 1 FROM t GROUP BY sql`.
    pub(super) fn groupby(&self, sql: &str, expr: Expr) {
        let result = self.sort_or_group(expr, turso_ast::typed::KeyNeed::Equality);
        self.compare("groupby", sql, "", result);
    }

    fn sort_or_group(
        &self,
        mut expr: Expr,
        need: turso_ast::typed::KeyNeed,
    ) -> Result<String, Error> {
        let mut typer = self.typer.statement();
        bind(&mut typer, &mut expr)?;
        typer.finish(&mut expr, ExprPlace::SortOrGroup, &CX)?;
        let order = self.typer.key_order(typer.value_type(&expr, &CX)?, need)?;
        Ok(format!(
            "{} :: {} {} {}",
            render(&expr),
            order.equal.0,
            order.less.map_or(0, |less| less.0),
            order.hash.is_some()
        ))
    }

    /// `CREATE TABLE d (c sql)`: the type, the modifier and the collation of
    /// the column.
    pub(super) fn coltype(&self, sql: &str, column_type: ast::Type, collation: Option<&str>) {
        let collation = collation.map(|name| Name::exact(name.to_string()));
        let result = self
            .typer
            .column_type(&column_type, collation.as_ref())
            .map(render_value_type);
        self.compare("coltype", sql, "", result);
    }

    /// The value that the catalog query `sql` gives, against `actual`.
    pub(super) fn catalog(&self, sql: &str, actual: String) {
        self.compare("catalog", sql, "", Ok(actual));
    }

    /// The defaults of the function `signature` that the call `expr` uses,
    /// which the typer appends to the `given` written arguments.
    pub(super) fn funcdefaults(&self, signature: &str, given: usize, mut expr: Expr) {
        let mut typer = self.typer.statement();
        let result = (|| {
            bind(&mut typer, &mut expr)?;
            typer.finish(&mut expr, ExprPlace::Result, &CX)?;
            let Expr::Typed(node) = &expr else {
                panic!("a call of a function is a typed node");
            };
            let Typed::Func { args, .. } = &**node else {
                panic!("a call of a function is a function node");
            };
            Ok(render_list(&args[given..]).trim().to_string())
        })();
        self.compare("funcdefaults", signature, "", result);
    }

    pub(super) fn typer(&self) -> &Typer {
        &self.typer
    }

    /// What the typer makes of `expr`, for a case that the typer refuses and
    /// PostgreSQL accepts.
    pub(super) fn typer_only(&self, mut expr: Expr) -> Result<String, Error> {
        let mut typer = self.typer.statement();
        bind(&mut typer, &mut expr)?;
        typer.finish(&mut expr, ExprPlace::Result, &CX)?;
        Ok(render(&expr))
    }

    /// Fails the test when a case differs from PostgreSQL.
    pub(super) fn done(self) {
        let failures = self.failures.into_inner();
        assert!(
            failures.is_empty(),
            "{} cases differ from PostgreSQL 18:\n\n{}",
            failures.len(),
            failures.join("\n\n")
        );
    }
}
