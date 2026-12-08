//! Type-correct expression generation for the PostgreSQL dialect.
//!
//! PostgreSQL checks the type of every operand and function argument when it
//! plans a statement, so each generated expression must have one known type.
//! `generate_typed_expr` generates an expression of a wanted type family:
//! an integer type (smallint, integer or bigint), numeric, double precision
//! (`DataType::Real`), text (text or varchar) or boolean. Every operand it
//! generates has exactly the family it asked for, so function overloads and
//! operators resolve the way the generator expects. Where PostgreSQL mixes two
//! families, the operands follow its rules: an integer and a numeric give a
//! numeric, and anything with a double precision gives a double precision.

use std::collections::BTreeSet;

use crate::SqlGen;
use crate::ast::{BinOp, Expr, Literal, UnaryOp};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::error::GenError;
use crate::functions::{PgParam, pg_functions_returning};
use crate::generate::expr::{
    build_pattern, generate_like_escape, is_expr_valid_for_depth, literal_pattern_source,
};
use crate::generate::literal::{PgValueLimit, generate_pg_literal};
use crate::generate::select::{
    generate_exists_select, generate_typed_in_select, generate_typed_scalar_select,
};
use crate::known_gap::KnownGap;
use crate::policy::Policy;
use crate::schema::{ColumnDef, DataType, Schema, Table};
use crate::trace::{ExprKind, Origin};

/// The type families of the values that the PostgreSQL dialect generates.
pub const PG_TYPES: [DataType; 5] = [
    DataType::Integer,
    DataType::Numeric,
    DataType::Real,
    DataType::Text,
    DataType::Boolean,
];

/// The comparison operators of PostgreSQL. `IS [NOT] DISTINCT FROM` is the
/// PostgreSQL form of SQLite's `IS [NOT]`.
const PG_COMPARISONS: [BinOp; 8] = [
    BinOp::Eq,
    BinOp::Ne,
    BinOp::Lt,
    BinOp::Le,
    BinOp::Gt,
    BinOp::Ge,
    BinOp::IsDistinctFrom,
    BinOp::IsNotDistinctFrom,
];

/// The expression kinds that the typed generator can produce.
const TYPED_KINDS: [ExprKind; 13] = [
    ExprKind::ColumnRef,
    ExprKind::Literal,
    ExprKind::BinaryOp,
    ExprKind::UnaryOp,
    ExprKind::FunctionCall,
    ExprKind::Case,
    ExprKind::Cast,
    ExprKind::IsNull,
    ExprKind::Between,
    ExprKind::InList,
    ExprKind::Subquery,
    ExprKind::InSubquery,
    ExprKind::Exists,
];

/// Returns true if the PostgreSQL dialect generates values of `data_type`.
pub fn is_pg_type(data_type: DataType) -> bool {
    PG_TYPES.contains(&data_type)
}

/// The type name that a CAST to `data_type` writes, for the types that
/// `is_pg_type` accepts.
pub fn pg_type_name(data_type: DataType) -> Option<&'static str> {
    match data_type {
        DataType::Integer => Some("bigint"),
        DataType::Numeric => Some("numeric"),
        DataType::Real => Some("double precision"),
        DataType::Text => Some("text"),
        DataType::Boolean => Some("boolean"),
        DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => None,
    }
}

/// The PostgreSQL type names with a range or length limit that a column of
/// type family `data_type` can be declared with. [`pg_type_name`] is the
/// widest type of the family.
pub fn pg_limited_type_names(data_type: DataType) -> &'static [&'static str] {
    match data_type {
        DataType::Integer => &["smallint", "integer"],
        DataType::Text => &["varchar(8)", "varchar(32)", "varchar(255)"],
        DataType::Numeric => &["numeric(12,2)", "numeric(18,4)", "numeric(10,0)"],
        DataType::Real
        | DataType::Boolean
        | DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => &[],
    }
}

/// Every type name that the PostgreSQL dialect declares a column of type
/// family `data_type` with: the widest type first, then the limited ones.
pub fn pg_type_names(data_type: DataType) -> impl Iterator<Item = &'static str> {
    pg_type_name(data_type)
        .into_iter()
        .chain(pg_limited_type_names(data_type).iter().copied())
}

/// `name` as one of the type names that the PostgreSQL dialect declares
/// columns with, if it is one.
pub fn known_pg_type_name(name: &str) -> Option<&'static str> {
    PG_TYPES
        .iter()
        .flat_map(|data_type| pg_type_names(*data_type))
        .find(|known| *known == name)
}

/// The key under which the stored literals of `table` are kept. The
/// PostgreSQL dialect uses the qualified name, because two schemas can have
/// tables of the same name with different column types.
pub fn stored_literal_table_key(policy: &Policy, table: &Table) -> String {
    table_literal_key(policy, table.database.as_deref(), &table.name)
}

/// [`stored_literal_table_key`] for the table `name` in `database`, for a
/// table known only by name, such as the parent of a foreign key.
pub fn table_literal_key(policy: &Policy, database: Option<&str>, name: &str) -> String {
    match (policy.dialect, database) {
        (crate::Dialect::Postgres, Some(database)) => format!("{database}.{name}"),
        (crate::Dialect::Sqlite, _) | (crate::Dialect::Postgres, None) => name.to_string(),
    }
}

/// Pick a stored literal of `column` that has the column's type family.
pub fn choose_stored_pg_literal(
    ctx: &mut Context,
    table_key: &str,
    column: &ColumnDef,
) -> Option<Literal> {
    let literal = ctx.choose_stored_literal(table_key, &column.name)?;
    let fits = match (&literal, column.data_type) {
        (Literal::Integer(_), DataType::Integer | DataType::Numeric | DataType::Real)
        | (Literal::Real(_), DataType::Numeric | DataType::Real)
        | (Literal::Text(_), DataType::Text)
        | (Literal::Boolean(_), DataType::Boolean) => true,
        (
            Literal::Null
            | Literal::Integer(_)
            | Literal::Real(_)
            | Literal::Text(_)
            | Literal::Blob(_)
            | Literal::Boolean(_),
            _,
        ) => false,
    };
    fits.then_some(literal)
}

/// The type name of a child column of a foreign key of type family
/// `data_type`: `drawn`, unless the policy avoids a gap that it would hit.
/// `parent` is the declared type of the parent column, `None` when it is
/// unknown, and `self_reference` tells that the parent is the child's own
/// table.
///
/// - [`KnownGap::TursopgSelfReferenceFailsAcrossNumericTypes`]: a numeric
///   child of its own table gets the parent's type.
/// - [`KnownGap::TursopgChecksValuesOnlyWhenWriting`]: a child whose type
///   does not hold every value of the parent's type gets the parent's
///   type, or the widest type of the family when the parent's is unknown.
///   A foreign key copies parent values into the child, and a wider child
///   keeps keys of different widths.
pub fn foreign_key_child_type_name(
    ctx: &mut Context,
    policy: &Policy,
    data_type: DataType,
    drawn: Option<&'static str>,
    parent: Option<&'static str>,
    self_reference: bool,
) -> Option<&'static str> {
    let numeric_gap = KnownGap::TursopgSelfReferenceFailsAcrossNumericTypes;
    if self_reference
        && data_type == DataType::Numeric
        && drawn != parent
        && policy.avoids(numeric_gap)
    {
        ctx.record_avoided_gap(numeric_gap);
        return parent.or_else(|| pg_type_name(data_type));
    }
    let gap = KnownGap::TursopgChecksValuesOnlyWhenWriting;
    if !policy.avoids(gap) || holds_every_value(PgValueLimit::of(drawn), PgValueLimit::of(parent)) {
        return drawn;
    }
    ctx.record_avoided_gap(gap);
    parent.or_else(|| pg_type_name(data_type))
}

/// Whether a child column declared `child` may reference a parent column
/// declared `parent`: always, unless the policy avoids
/// [`KnownGap::TursopgChecksValuesOnlyWhenWriting`], which needs a child
/// that holds every value of the parent's type.
pub fn child_type_holds_parent(
    policy: &Policy,
    child: Option<&'static str>,
    parent: Option<&'static str>,
) -> bool {
    !policy.avoids(KnownGap::TursopgChecksValuesOnlyWhenWriting)
        || holds_every_value(PgValueLimit::of(child), PgValueLimit::of(parent))
}

/// Whether every value within `inner` is also within `outer`, for two
/// limits of one type family.
fn holds_every_value(outer: PgValueLimit, inner: PgValueLimit) -> bool {
    match (outer, inner) {
        (PgValueLimit::Unlimited, _) => true,
        (
            PgValueLimit::IntegerRange { min, max },
            PgValueLimit::IntegerRange {
                min: inner_min,
                max: inner_max,
            },
        ) => min <= inner_min && inner_max <= max,
        (PgValueLimit::MaxChars(outer), PgValueLimit::MaxChars(inner)) => outer >= inner,
        (PgValueLimit::MaxAbs(outer), PgValueLimit::MaxAbs(inner)) => outer >= inner,
        (
            PgValueLimit::IntegerRange { .. } | PgValueLimit::MaxChars(_) | PgValueLimit::MaxAbs(_),
            _,
        ) => false,
    }
}

/// Generate a literal for `column` of the table with qualified name
/// `table_key`, within the range or length that its declared type allows.
pub fn generate_column_pg_literal(
    ctx: &mut Context,
    policy: &Policy,
    table_key: &str,
    column: &ColumnDef,
) -> Literal {
    let limit = PgValueLimit::of(ctx.column_type_name(table_key, &column.name));
    generate_pg_literal(ctx, column.data_type, limit, &policy.literal_config)
}

/// Pick the type of an operand: the type of a column in scope or one of the
/// PostgreSQL types, so that columns in scope are used more often.
pub fn choose_operand_type(ctx: &mut Context) -> DataType {
    let mut types: Vec<DataType> = PG_TYPES.to_vec();
    types.extend(
        ctx.tables_in_scope()
            .iter()
            .flat_map(|scoped| scoped.table.columns.iter())
            .map(|column| column.data_type)
            .filter(|data_type| is_pg_type(*data_type)),
    );
    types[ctx.gen_range(types.len())]
}

/// Generate an expression of type family `want`. Falls back to a literal of
/// that type when no other expression kind is possible.
pub fn generate_typed_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
) -> Result<Expr, GenError> {
    let candidates = typed_candidates(generator, ctx, depth, want);
    let kind = if candidates.is_empty() {
        ExprKind::Literal
    } else {
        generator.policy().select_weighted(ctx, &candidates)?
    };
    match dispatch_typed(generator, ctx, depth, want, kind) {
        Ok(expr) => Ok(expr),
        // A subquery finds no table with a column of the type, for example.
        // A literal always has the type.
        Err(_) => Ok(typed_literal(generator, ctx, want)),
    }
}

/// The expression kinds that can produce `want` here, with their weights.
fn typed_candidates<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &Context,
    depth: usize,
    want: DataType,
) -> Vec<(ExprKind, u32)> {
    let policy = generator.policy();
    TYPED_KINDS
        .into_iter()
        .filter(|kind| {
            is_expr_valid_for_depth(
                *kind,
                depth,
                policy.max_expr_depth,
                ctx.subquery_depth(),
                policy.max_subquery_depth,
            ) && kind_produces(*kind, want, ctx, generator, C::SUBQUERY)
        })
        .map(|kind| (kind, policy.expr_weights.weight_for(kind)))
        .filter(|(_, weight)| *weight > 0)
        .collect()
}

/// Whether an expression of `kind` can have type `want` here.
fn kind_produces<C: Capabilities>(
    kind: ExprKind,
    want: DataType,
    ctx: &Context,
    generator: &SqlGen<C>,
    subqueries: bool,
) -> bool {
    let schema = generator.schema();
    match kind {
        ExprKind::ColumnRef => !typed_columns(ctx, want).is_empty(),
        ExprKind::Literal | ExprKind::BinaryOp | ExprKind::Case => true,
        ExprKind::UnaryOp => want != DataType::Text,
        ExprKind::FunctionCall => {
            pg_functions_returning(want).any(|function| function.generated_by(generator.policy()))
        }
        ExprKind::Cast => want != DataType::Boolean,
        ExprKind::IsNull | ExprKind::Between | ExprKind::InList => want == DataType::Boolean,
        ExprKind::Exists | ExprKind::InSubquery => {
            subqueries && want == DataType::Boolean && schema.has_tables()
        }
        ExprKind::Subquery => subqueries && tables_with_column_of(schema, want).next().is_some(),
        ExprKind::Parenthesized
        | ExprKind::ArrayLiteral
        | ExprKind::ArraySubscript
        | ExprKind::WindowFunction
        | ExprKind::Collate
        | ExprKind::Raise => false,
    }
}

/// The tables of `schema` that have a column of type `data_type`.
pub fn tables_with_column_of(schema: &Schema, data_type: DataType) -> impl Iterator<Item = &Table> {
    schema
        .tables
        .iter()
        .filter(move |table| table.columns.iter().any(|c| c.data_type == data_type))
}

fn dispatch_typed<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
    kind: ExprKind,
) -> Result<Expr, GenError> {
    match kind {
        ExprKind::ColumnRef => typed_column_ref(ctx, want)
            .ok_or_else(|| GenError::exhausted("typed_column_ref", "no column of the type")),
        ExprKind::Literal => Ok(typed_literal(generator, ctx, want)),
        ExprKind::BinaryOp => typed_binary_op(generator, ctx, depth, want),
        ExprKind::UnaryOp => typed_unary_op(generator, ctx, depth, want),
        ExprKind::FunctionCall => typed_function_call(generator, ctx, depth, want),
        ExprKind::Case => typed_case(generator, ctx, depth, want),
        ExprKind::Cast => typed_cast(generator, ctx, depth, want),
        ExprKind::IsNull => typed_is_null(generator, ctx, depth),
        ExprKind::Between => typed_between(generator, ctx, depth),
        ExprKind::InList => typed_in_list(generator, ctx, depth),
        ExprKind::Subquery => {
            let select = generate_typed_scalar_select(generator, ctx, want)?;
            Ok(Expr::subquery(ctx, select))
        }
        ExprKind::InSubquery => typed_in_subquery(generator, ctx, depth),
        ExprKind::Exists => {
            let negated =
                ctx.gen_bool_with_prob(generator.policy().expr_config.exists_negation_probability);
            let select = generate_exists_select(generator, ctx)?;
            Ok(Expr::exists(ctx, select, negated))
        }
        ExprKind::Parenthesized
        | ExprKind::ArrayLiteral
        | ExprKind::ArraySubscript
        | ExprKind::WindowFunction
        | ExprKind::Collate
        | ExprKind::Raise => unreachable!("kind_produces rejects {kind}"),
    }
}

/// A column in scope: the qualifier to write before it, the qualified name of
/// its table and the column.
pub struct ScopedColumn {
    pub qualifier: Option<String>,
    pub table_key: String,
    pub column: ColumnDef,
}

/// The columns of type `want` in scope. A column is qualified when another
/// table is in scope or its table has an alias.
pub fn typed_columns(ctx: &Context, want: DataType) -> Vec<ScopedColumn> {
    let scope = ctx.tables_in_scope();
    scope
        .iter()
        .flat_map(|scoped| {
            let qualifier = (scope.len() > 1 || scoped.qualifier != scoped.table.name)
                .then_some(&scoped.qualifier);
            scoped
                .table
                .columns
                .iter()
                .filter(move |column| column.data_type == want)
                .map(move |column| ScopedColumn {
                    qualifier: qualifier.cloned(),
                    table_key: scoped.table.qualified_name(),
                    column: column.clone(),
                })
        })
        .collect()
}

/// A reference to a random column of type `want` in scope.
pub fn typed_column_ref(ctx: &mut Context, want: DataType) -> Option<Expr> {
    let columns = typed_columns(ctx, want);
    let index = ctx.gen_range(columns.len());
    let column = columns.into_iter().nth(index)?;
    Some(Expr::column_ref(ctx, column.qualifier, column.column.name))
}

/// A literal of type `want`.
fn typed_literal<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    want: DataType,
) -> Expr {
    let literal = generate_pg_literal(
        ctx,
        want,
        PgValueLimit::Unlimited,
        &generator.policy().literal_config,
    );
    typed_literal_expr(ctx, literal, want)
}

/// Write `literal` so that PostgreSQL gives it type `want`. A number with a
/// fraction is a numeric constant, so a double precision is a cast of it.
/// NULL has no type of its own, and an operator or function with only NULL
/// arguments is ambiguous, so NULL is cast too.
pub fn typed_literal_expr(ctx: &mut Context, literal: Literal, want: DataType) -> Expr {
    let cast_to = match (&literal, want) {
        (Literal::Null, _) | (Literal::Real(_), DataType::Real) => pg_type_name(want),
        _ => None,
    };
    let expr = Expr::literal(ctx, literal);
    match cast_to {
        Some(type_name) => Expr::cast_as(ctx, expr, want, type_name),
        None => expr,
    }
}

/// Wrap `expr` in parentheses unless it is a single term, so that the
/// operator precedence of PostgreSQL, which differs from SQLite's, cannot
/// regroup it. A negative number is not a single term: `~-5` reads as the
/// operator `~-`. `in_binary_op` is true for an operand of a binary
/// operator, which writes parentheses around a binary operand itself.
pub fn operand(expr: Expr, in_binary_op: bool) -> Expr {
    let single_term = match &expr {
        Expr::ColumnRef(_)
        | Expr::FunctionCall(_)
        | Expr::Subquery(_)
        | Expr::Case(_)
        | Expr::Cast(_)
        | Expr::Parenthesized(_)
        | Expr::ArrayLiteral(_)
        | Expr::ArraySubscript(_)
        | Expr::WindowFunction(_)
        | Expr::Collate(_)
        | Expr::Raise(_) => true,
        Expr::Literal(literal) => match literal {
            Literal::Integer(value) => *value >= 0,
            Literal::Real(value) => !value.is_sign_negative(),
            Literal::Null | Literal::Text(_) | Literal::Blob(_) | Literal::Boolean(_) => true,
        },
        Expr::BinaryOp(_) => in_binary_op,
        Expr::UnaryOp(_)
        | Expr::Between(_)
        | Expr::InList(_)
        | Expr::InSubquery(_)
        | Expr::IsNull(_)
        | Expr::Exists(_) => false,
    };
    if single_term {
        expr
    } else {
        Expr::parenthesized(expr)
    }
}

/// Generate an operand of type `want` for an operator, one level deeper.
fn typed_operand<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
    in_binary_op: bool,
) -> Result<Expr, GenError> {
    Ok(operand(
        generate_typed_expr(generator, ctx, depth + 1, want)?,
        in_binary_op,
    ))
}

#[derive(Clone, Copy)]
enum BooleanOp {
    Comparison,
    Logical,
    Like,
}

#[derive(Clone, Copy)]
enum IntegerOp {
    Arithmetic,
    Bitwise,
}

fn typed_binary_op<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let categories = &policy.expr_config.binop_category_weights;
    let weights = &policy.binop_weights;
    let arithmetic = [
        (BinOp::Add, weights.add),
        (BinOp::Sub, weights.sub),
        (BinOp::Mul, weights.mul),
        (BinOp::Div, weights.div),
        (BinOp::Mod, weights.modulo),
    ];
    let (left_type, op, right_type) = match want {
        DataType::Boolean => {
            let category = policy.select_weighted(
                ctx,
                &[
                    (BooleanOp::Comparison, categories.comparison),
                    (BooleanOp::Logical, categories.logical),
                    (BooleanOp::Like, categories.string.min(weights.like)),
                ],
            )?;
            match category {
                BooleanOp::Comparison => {
                    let operand_type = choose_operand_type(ctx);
                    let op = PG_COMPARISONS[ctx.gen_range(PG_COMPARISONS.len())];
                    (operand_type, op, operand_type)
                }
                BooleanOp::Logical => {
                    let op = policy.select_weighted(
                        ctx,
                        &[(BinOp::And, weights.and), (BinOp::Or, weights.or)],
                    )?;
                    (DataType::Boolean, op, DataType::Boolean)
                }
                BooleanOp::Like => return typed_like(generator, ctx, depth),
            }
        }
        DataType::Integer => {
            let category = policy.select_weighted(
                ctx,
                &[
                    (IntegerOp::Arithmetic, categories.arithmetic),
                    (IntegerOp::Bitwise, categories.bitwise),
                ],
            )?;
            let op = match category {
                IntegerOp::Arithmetic => policy.select_weighted(ctx, &arithmetic)?,
                IntegerOp::Bitwise => policy.select_weighted(
                    ctx,
                    &[
                        (BinOp::BitAnd, weights.bit_and),
                        (BinOp::BitOr, weights.bit_or),
                        (BinOp::LeftShift, weights.left_shift),
                        (BinOp::RightShift, weights.right_shift),
                    ],
                )?,
            };
            if matches!(op, BinOp::LeftShift | BinOp::RightShift) {
                // The shift count is an `integer` parameter: a bigint operand
                // finds no operator.
                let left = typed_operand(generator, ctx, depth, DataType::Integer, true)?;
                let count = ctx.gen_i64_range(0, 16);
                let right = Expr::literal(ctx, Literal::Integer(count));
                return Ok(Expr::binary_op(ctx, left, op, right));
            }
            (DataType::Integer, op, DataType::Integer)
        }
        DataType::Numeric => {
            let op = policy.select_weighted(ctx, &arithmetic)?;
            // An integer next to a numeric is cast to numeric.
            let other = *ctx
                .choose(&[DataType::Numeric, DataType::Integer])
                .unwrap_or(&DataType::Numeric);
            if ctx.gen_bool() {
                (DataType::Numeric, op, other)
            } else {
                (other, op, DataType::Numeric)
            }
        }
        DataType::Real => {
            // PostgreSQL has no `%` for double precision.
            let op = policy.select_weighted(ctx, &arithmetic[..4])?;
            // Any number next to a double precision is cast to it.
            let other = *ctx
                .choose(&[DataType::Real, DataType::Numeric, DataType::Integer])
                .unwrap_or(&DataType::Real);
            if ctx.gen_bool() {
                (DataType::Real, op, other)
            } else {
                (other, op, DataType::Real)
            }
        }
        DataType::Text => (DataType::Text, BinOp::Concat, DataType::Text),
        DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => {
            return Err(GenError::exhausted(
                "typed_binary_op",
                "not a PostgreSQL type",
            ));
        }
    };
    let left = ctx.scope(Origin::BinaryOpLeft, |ctx| {
        typed_operand(generator, ctx, depth, left_type, true)
    })?;
    let right = ctx.scope(Origin::BinaryOpRight, |ctx| {
        typed_operand(generator, ctx, depth, right_type, true)
    })?;
    Ok(Expr::binary_op(ctx, left, op, right))
}

/// Generate `text LIKE pattern [ESCAPE c]`. Like the SQLite form, the pattern
/// is often built from a value stored in a text column in scope, so that it
/// matches some rows.
fn typed_like<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let columns = typed_columns(ctx, DataType::Text);
    let from_column = !columns.is_empty()
        && ctx.gen_bool_with_prob(policy.expr_config.pattern_from_column_probability);
    if !from_column {
        // Without ESCAPE a backslash escapes, as the default; a random
        // pattern rarely has one.
        let left = typed_operand(generator, ctx, depth, DataType::Text, true)?;
        let right = typed_operand(generator, ctx, depth, DataType::Text, true)?;
        return Ok(Expr::pattern_match(ctx, left, BinOp::Like, right, None));
    }
    let escape = ctx
        .gen_bool_with_prob(policy.expr_config.like_escape_probability)
        .then(|| generate_like_escape(ctx));
    let index = ctx.gen_range(columns.len());
    let Some(column) = columns.into_iter().nth(index) else {
        unreachable!("the column list is not empty");
    };
    let source = choose_stored_pg_literal(ctx, &column.table_key, &column.column)
        .and_then(|literal| literal_pattern_source(&literal))
        .unwrap_or_else(|| {
            let literal =
                generate_column_pg_literal(ctx, policy, &column.table_key, &column.column);
            literal_pattern_source(&literal).unwrap_or_default()
        });
    let pattern = pg_like_pattern(build_pattern(ctx, &source, BinOp::Like, escape), escape);
    let left = Expr::column_ref(ctx, column.qualifier, column.column.name);
    let right = Expr::literal(ctx, Literal::Text(pattern));
    Ok(Expr::pattern_match(ctx, left, BinOp::Like, right, escape))
}

/// Without ESCAPE, a PostgreSQL LIKE pattern escapes with a backslash, where
/// SQLite has no escape character. Double each backslash so that it matches
/// itself, as `build_pattern` intends.
pub fn pg_like_pattern(pattern: String, escape: Option<char>) -> String {
    match escape {
        Some(_) => pattern,
        None => pattern.replace('\\', "\\\\"),
    }
}

fn typed_unary_op<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
) -> Result<Expr, GenError> {
    let weights = &generator.policy().unary_weights;
    let op = match want {
        DataType::Boolean => UnaryOp::Not,
        DataType::Integer => generator.policy().select_weighted(
            ctx,
            &[
                (UnaryOp::Neg, weights.neg),
                (UnaryOp::BitNot, weights.bit_not),
            ],
        )?,
        DataType::Numeric | DataType::Real => UnaryOp::Neg,
        DataType::Text
        | DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => {
            return Err(GenError::exhausted("typed_unary_op", "no unary operator"));
        }
    };
    let operand = typed_operand(generator, ctx, depth, want, false)?;
    Ok(Expr::unary_op(ctx, op, operand))
}

fn typed_function_call<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
) -> Result<Expr, GenError> {
    let all: Vec<_> = pg_functions_returning(want).collect();
    let policy = generator.policy();
    let functions: Vec<_> = all
        .iter()
        .copied()
        .filter(|function| function.generated_by(policy))
        .collect();
    let removed: BTreeSet<KnownGap> = all
        .iter()
        .filter(|function| !function.generated_by(policy))
        .filter_map(|function| function.gap)
        .collect();
    for gap in removed {
        ctx.record_avoided_gap(gap);
    }
    let function = *ctx
        .choose(&functions)
        .ok_or_else(|| GenError::exhausted("typed_function_call", "no function"))?;
    let extra = if function.variadic {
        ctx.gen_range_inclusive(0, 2)
    } else {
        0
    };
    let count = function.params.len() + extra;
    let args = ctx.scope(Origin::FunctionArg, |ctx| {
        (0..count)
            .map(|index| {
                let param = function.params[index.min(function.params.len() - 1)];
                match param {
                    PgParam::Result => generate_typed_expr(generator, ctx, depth + 1, want),
                    PgParam::Of(data_type) => {
                        generate_typed_expr(generator, ctx, depth + 1, data_type)
                    }
                    PgParam::IntegerIn { min, max } => {
                        let value = ctx.gen_i64_range(min, max);
                        Ok(Expr::literal(ctx, Literal::Integer(value)))
                    }
                }
            })
            .collect::<Result<Vec<_>, _>>()
    })?;
    Ok(Expr::function_call(ctx, function.name.to_string(), args))
}

fn typed_case<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let max_branches = policy.max_case_branches;
    let min_branches = policy.expr_config.case_min_branches.min(max_branches);
    let branches = ctx.gen_range_inclusive(min_branches, max_branches).max(1);
    let mut when_clauses = Vec::with_capacity(branches);
    for _ in 0..branches {
        let condition = ctx.scope(Origin::CaseWhen, |ctx| {
            generate_typed_expr(generator, ctx, depth + 1, DataType::Boolean)
        })?;
        let result = ctx.scope(Origin::CaseThen, |ctx| {
            generate_typed_expr(generator, ctx, depth + 1, want)
        })?;
        when_clauses.push((condition, result));
    }
    let else_clause = if ctx.gen_bool_with_prob(policy.expr_config.case_else_probability) {
        Some(ctx.scope(Origin::CaseElse, |ctx| {
            generate_typed_expr(generator, ctx, depth + 1, want)
        })?)
    } else {
        None
    };
    Ok(Expr::case_expr(ctx, None, when_clauses, else_clause))
}

/// Generate a CAST to `want` from a type that PostgreSQL casts to it for
/// every value of the source type, except values out of range. Text is never
/// the source: a text that is not a number fails the cast.
fn typed_cast<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    want: DataType,
) -> Result<Expr, GenError> {
    let (sources, type_names): (&[DataType], &[&'static str]) = match want {
        DataType::Integer => (&[DataType::Numeric, DataType::Real], &["integer", "bigint"]),
        DataType::Numeric => (&[DataType::Integer, DataType::Real], &["numeric"]),
        DataType::Real => (
            &[DataType::Integer, DataType::Numeric],
            &["double precision"],
        ),
        DataType::Text => (
            &[
                DataType::Integer,
                DataType::Numeric,
                DataType::Real,
                DataType::Boolean,
            ],
            &["text"],
        ),
        DataType::Boolean
        | DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => {
            return Err(GenError::exhausted("typed_cast", "no cast to the type"));
        }
    };
    let source = sources[ctx.gen_range(sources.len())];
    let type_name = type_names[ctx.gen_range(type_names.len())];
    let expr = generate_typed_expr(generator, ctx, depth + 1, source)?;
    Ok(Expr::cast_as(ctx, expr, want, type_name))
}

fn typed_is_null<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let negated =
        ctx.gen_bool_with_prob(generator.policy().expr_config.is_null_negation_probability);
    let operand_type = choose_operand_type(ctx);
    let expr = typed_operand(generator, ctx, depth, operand_type, false)?;
    Ok(Expr::is_null(ctx, expr, negated))
}

fn typed_between<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let negated =
        ctx.gen_bool_with_prob(generator.policy().expr_config.between_negation_probability);
    let operand_type = choose_operand_type(ctx);
    let expr = typed_operand(generator, ctx, depth, operand_type, false)?;
    let low = typed_operand(generator, ctx, depth, operand_type, false)?;
    let high = typed_operand(generator, ctx, depth, operand_type, false)?;
    Ok(Expr::between(ctx, expr, low, high, negated))
}

fn typed_in_list<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let negated = ctx.gen_bool_with_prob(policy.expr_config.in_list_negation_probability);
    let operand_type = choose_operand_type(ctx);
    let expr = typed_operand(generator, ctx, depth, operand_type, false)?;
    let size = ctx.gen_range_inclusive(1, policy.max_in_list_size.min(5));
    let list = (0..size)
        .map(|_| generate_typed_expr(generator, ctx, depth + 1, operand_type))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Expr::in_list(ctx, expr, list, negated))
}

/// Generate `x [NOT] IN (SELECT column ...)` where `x` and the column have one
/// type.
fn typed_in_subquery<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let negated = ctx.gen_bool_with_prob(policy.expr_config.in_subquery_negation_probability);
    let types: Vec<DataType> = PG_TYPES
        .into_iter()
        .filter(|data_type| {
            tables_with_column_of(generator.schema(), *data_type)
                .next()
                .is_some()
        })
        .collect();
    let operand_type = *ctx
        .choose(&types)
        .ok_or_else(|| GenError::exhausted("typed_in_subquery", "no typed column"))?;
    // As in the SQLite form, a correlated IN keeps a plain column on its left
    // side, which the unnesting rewrite needs.
    let column = if policy.select_config.subquery_correlation_probability > 0.0 {
        typed_column_ref(ctx, operand_type)
    } else {
        None
    };
    let expr = match column {
        Some(column) => column,
        None => typed_operand(generator, ctx, depth, operand_type, false)?,
    };
    let subquery = generate_typed_in_select(generator, ctx, operand_type)?;
    Ok(Expr::in_subquery(ctx, expr, subquery, negated))
}
