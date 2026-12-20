//! Expression generation.

use crate::SqlGen;
use crate::ast::{BinOp, Expr, Literal, UnaryOp};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::error::GenError;
use crate::functions::{FunctionCategory, FunctionDef};
use crate::generate::literal::generate_literal;
use crate::generate::select::{generate_exists_select, generate_in_select, generate_simple_select};
use crate::generate::typed::{
    choose_operand_type, choose_stored_pg_literal, generate_column_pg_literal, generate_typed_expr,
    pg_like_pattern, stored_literal_table_key,
};
use crate::policy::Dialect;
use crate::schema::{ColumnDef, DataType};
use crate::trace::{ExprKind, Origin};
use sql_gen_macros::trace_gen;

/// Generate an expression. In the PostgreSQL dialect, the expression has the
/// type of a column in scope or another PostgreSQL type.
pub(super) fn generate_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    if generator.policy().dialect == Dialect::Postgres {
        let want = choose_operand_type(ctx);
        return generate_typed_expr(generator, ctx, depth, want);
    }
    let candidates = build_expr_candidates::<C>(generator, ctx, depth)?;

    let expr_type = generator
        .policy()
        .select_weighted(ctx, &candidates)
        .map_err(|e| e.with_context("generating expression"))?;

    dispatch_expr_generation(generator, ctx, depth, expr_type)
}

/// Build list of allowed expression kinds based on capabilities, policy weights, and depth validity.
fn build_expr_candidates<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &Context,
    depth: usize,
) -> Result<Vec<(ExprKind, u32)>, GenError> {
    let capability_candidates = collect_capability_allowed_exprs::<C>();

    if capability_candidates.is_empty() {
        return Err(GenError::exhausted(
            "expression",
            "no expression types allowed by capabilities",
        ));
    }

    let weighted_candidates = filter_by_expr_weight(generator, capability_candidates);

    let valid_candidates: Vec<(ExprKind, u32)> =
        filter_by_depth_validity(generator, ctx, depth, weighted_candidates).collect();

    if valid_candidates.is_empty() {
        return Err(GenError::exhausted(
            "expression",
            "no expression types valid for current depth",
        ));
    }

    Ok(valid_candidates)
}

/// Collect expression kinds allowed by the capability type parameter.
fn collect_capability_allowed_exprs<C: Capabilities>() -> Vec<ExprKind> {
    let mut candidates = vec![
        // Simple expressions (always available)
        ExprKind::ColumnRef,
        ExprKind::Literal,
        // Complex expressions
        ExprKind::BinaryOp,
        ExprKind::UnaryOp,
        ExprKind::IsNull,
        ExprKind::Between,
        ExprKind::InList,
        ExprKind::FunctionCall,
        ExprKind::Case,
        ExprKind::Cast,
    ];

    // Subquery expressions require capability
    if C::SUBQUERY {
        candidates.push(ExprKind::Subquery);
        candidates.push(ExprKind::InSubquery);
        candidates.push(ExprKind::Exists);
    }

    // Window functions require capability
    if C::WINDOW_FN {
        candidates.push(ExprKind::WindowFunction);
    }

    // Array expressions (default weight 0)
    candidates.push(ExprKind::ArrayLiteral);
    candidates.push(ExprKind::ArraySubscript);

    // Always available (but weight 0)
    candidates.push(ExprKind::Collate);
    candidates.push(ExprKind::Raise);

    candidates
}

/// Filter candidates to only those with positive policy weight.
fn filter_by_expr_weight<C: Capabilities>(
    generator: &SqlGen<C>,
    candidates: impl IntoIterator<Item = ExprKind>,
) -> impl Iterator<Item = ExprKind> {
    candidates
        .into_iter()
        .filter(|k| generator.policy().expr_weights.weight_for(*k) > 0)
}

/// Filter candidates to only those valid for the current expression depth.
///
/// This prevents attempting to generate complex expressions when at max depth,
/// and filters out subqueries when at max subquery depth.
fn filter_by_depth_validity<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &Context,
    depth: usize,
    candidates: impl Iterator<Item = ExprKind>,
) -> impl Iterator<Item = (ExprKind, u32)> {
    let max_expr_depth = generator.policy().max_expr_depth;
    let max_subquery_depth = generator.policy().max_subquery_depth;
    let subquery_depth = ctx.subquery_depth();
    let weights = generator.policy().expr_weights.clone();
    let has_tables = !ctx.tables_in_scope().is_empty();

    candidates.filter_map(move |kind| {
        if kind == ExprKind::ColumnRef && !has_tables {
            return None;
        }
        let valid = is_expr_valid_for_depth(
            kind,
            depth,
            max_expr_depth,
            subquery_depth,
            max_subquery_depth,
        );
        if valid {
            Some((kind, weights.weight_for(kind)))
        } else {
            None
        }
    })
}

/// Check if an expression kind is valid given the current depth state.
pub(super) fn is_expr_valid_for_depth(
    kind: ExprKind,
    depth: usize,
    max_expr_depth: usize,
    subquery_depth: usize,
    max_subquery_depth: usize,
) -> bool {
    match kind {
        // Simple expressions are always valid
        ExprKind::ColumnRef | ExprKind::Literal => true,

        // Complex expressions require depth budget
        ExprKind::BinaryOp
        | ExprKind::UnaryOp
        | ExprKind::IsNull
        | ExprKind::Between
        | ExprKind::InList
        | ExprKind::FunctionCall
        | ExprKind::Case
        | ExprKind::Cast => depth < max_expr_depth,

        // Subquery expressions require both depth budgets
        ExprKind::Subquery | ExprKind::InSubquery | ExprKind::Exists => {
            depth < max_expr_depth && subquery_depth < max_subquery_depth
        }

        // Parenthesized is not generated directly
        ExprKind::Parenthesized => false,

        // Window functions require depth budget and subquery budget (they contain nested SELECTs conceptually)
        ExprKind::WindowFunction => depth < max_expr_depth,

        // Array expressions require depth budget
        ExprKind::ArrayLiteral | ExprKind::ArraySubscript => depth < max_expr_depth,

        // Collate and Raise require depth budget
        ExprKind::Collate | ExprKind::Raise => depth < max_expr_depth,
    }
}

/// Dispatch to the appropriate expression generator.
fn dispatch_expr_generation<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    expr_type: ExprKind,
) -> Result<Expr, GenError> {
    match expr_type {
        ExprKind::ColumnRef => generate_column_ref(ctx),
        ExprKind::Literal => generate_literal_expr(generator, ctx),
        ExprKind::BinaryOp => generate_binary_op(generator, ctx, depth),
        ExprKind::UnaryOp => generate_unary_op(generator, ctx, depth),
        ExprKind::FunctionCall => generate_function_call(generator, ctx, depth),
        ExprKind::IsNull => generate_is_null(generator, ctx, depth),
        ExprKind::Between => generate_between(generator, ctx, depth),
        ExprKind::InList => generate_in_list(generator, ctx, depth),
        ExprKind::InSubquery => generate_in_subquery(generator, ctx, depth),
        ExprKind::Case => generate_case(generator, ctx, depth),
        ExprKind::Cast => generate_cast(generator, ctx, depth),
        ExprKind::Subquery => generate_subquery_expr(generator, ctx),
        ExprKind::Exists => generate_exists(generator, ctx),
        // Parenthesized is not generated directly - it's just for grouping
        ExprKind::Parenthesized => unreachable!("parenthesized is not generated directly"),
        ExprKind::ArrayLiteral => generate_array_literal_expr(generator, ctx, depth),
        ExprKind::ArraySubscript => generate_array_subscript_expr(generator, ctx, depth),
        // Stubs
        ExprKind::WindowFunction => todo!("window function generation"),
        ExprKind::Collate => todo!("COLLATE expression generation"),
        ExprKind::Raise => todo!("RAISE expression generation"),
    }
}

/// Generate a column reference.
///
/// If multiple tables are in scope (i.e. a join), picks a random scoped table
/// and qualifies the column reference with the table's qualifier. Otherwise
/// generates an unqualified reference from the single table in scope.
fn generate_column_ref(ctx: &mut Context) -> Result<Expr, GenError> {
    let scope_len = ctx.tables_in_scope().len();
    if scope_len > 1 {
        // Multi-table scope: pick a random start index, then scan for a table
        // with filterable columns (handles tables with only Blob columns).
        let start_idx = ctx.gen_range(scope_len);
        for offset in 0..scope_len {
            let idx = (start_idx + offset) % scope_len;
            let col_names: Vec<String> = ctx.tables_in_scope()[idx]
                .table
                .filterable_columns()
                .map(|c| c.name.clone())
                .collect();
            if !col_names.is_empty() {
                let qualifier = ctx.tables_in_scope()[idx].qualifier.clone();
                let col_name = ctx.choose(&col_names).unwrap().clone();
                return Ok(Expr::column_ref(ctx, Some(qualifier), col_name));
            }
        }
        Err(GenError::exhausted("column_ref", "no filterable columns"))
    } else if scope_len == 1 {
        // Single scoped table: use it, optionally qualify
        let qualifier = ctx.tables_in_scope()[0].qualifier.clone();
        let table_name = ctx.tables_in_scope()[0].table.name.clone();
        let col_names: Vec<String> = ctx.tables_in_scope()[0]
            .table
            .filterable_columns()
            .map(|c| c.name.clone())
            .collect();
        if col_names.is_empty() {
            return Err(GenError::exhausted("column_ref", "no filterable columns"));
        }
        let col_name = ctx.choose(&col_names).unwrap().clone();
        // Only qualify if the table has an alias different from its name
        let qualifier = if qualifier != table_name {
            Some(qualifier)
        } else {
            None
        };
        Ok(Expr::column_ref(ctx, qualifier, col_name))
    } else {
        Err(GenError::exhausted(
            "column_ref",
            "no tables in scope (generation bug)",
        ))
    }
}

/// Generate a literal expression.
///
/// Picks a data type from the columns of scoped tables.
fn generate_literal_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    let all_cols: Vec<_> = ctx
        .tables_in_scope()
        .iter()
        .flat_map(|st| st.table.columns.iter())
        .map(|c| c.data_type)
        .collect();
    let data_type = if all_cols.is_empty() {
        *ctx.choose(&[
            DataType::Integer,
            DataType::Real,
            DataType::Text,
            DataType::Blob,
        ])
        .unwrap()
    } else {
        *ctx.choose(&all_cols).unwrap()
    };

    let lit = generate_literal(ctx, data_type, generator.policy());
    Ok(Expr::literal(ctx, lit))
}

/// Generate a binary operation.
fn generate_binary_op<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let category_weights = &expr_config.binop_category_weights;

    // Pick operator category using weights
    let candidates = [
        (OpType::Comparison, category_weights.comparison),
        (OpType::Logical, category_weights.logical),
        (OpType::Arithmetic, category_weights.arithmetic),
        (OpType::String, category_weights.string),
        (OpType::Bitwise, category_weights.bitwise),
        (OpType::Array, category_weights.array),
    ];

    let op_type = generator.policy().select_weighted(ctx, &candidates)?;

    let op = match op_type {
        OpType::Comparison => *ctx.choose(BinOp::comparison()).unwrap(),
        OpType::Logical => *ctx.choose(BinOp::logical()).unwrap(),
        OpType::Arithmetic => *ctx.choose(BinOp::arithmetic()).unwrap(),
        OpType::Array => *ctx.choose(BinOp::array()).unwrap(),
        OpType::String | OpType::Bitwise => {
            let weights = &generator.policy().binop_weights;
            let ops = if matches!(op_type, OpType::String) {
                vec![
                    (BinOp::Concat, weights.concat),
                    (BinOp::Like, weights.like),
                    (BinOp::Glob, weights.glob),
                ]
            } else {
                vec![
                    (BinOp::BitAnd, weights.bit_and),
                    (BinOp::BitOr, weights.bit_or),
                    (BinOp::LeftShift, weights.left_shift),
                    (BinOp::RightShift, weights.right_shift),
                ]
            };
            generator.policy().select_weighted(ctx, &ops)?
        }
    };

    // For array operators, generate array operands
    if matches!(op_type, OpType::Array) {
        let left = generate_array_operand(generator, ctx, depth)?;
        let right = generate_array_operand(generator, ctx, depth)?;
        return Ok(Expr::binary_op(ctx, left, op, right));
    }

    if matches!(op, BinOp::Like | BinOp::Glob) {
        return generate_pattern_match(generator, ctx, depth, op);
    }

    let left = generate_binop_left(generator, ctx, depth)?;
    let right = generate_binop_right(generator, ctx, depth)?;
    Ok(Expr::binary_op(ctx, left, op, right))
}

/// Generate `x LIKE pattern [ESCAPE c]` or `x GLOB pattern`.
///
/// With probability `pattern_from_column_probability`, `x` is a column in
/// scope and the pattern is built from a value stored in that column, with
/// some characters replaced by wildcards, so that the pattern matches some
/// rows. Random operands almost never match each other, which leaves the
/// matching code mostly untested.
fn generate_pattern_match<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    op: BinOp,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let escape = if matches!(op, BinOp::Like)
        && ctx.gen_bool_with_prob(expr_config.like_escape_probability)
    {
        Some(generate_like_escape(ctx))
    } else {
        None
    };
    let column = if ctx.gen_bool_with_prob(expr_config.pattern_from_column_probability) {
        choose_pattern_column(ctx)
    } else {
        None
    };
    let (left, right) = match column {
        Some((qualifier, table_name, column)) => {
            let left = Expr::column_ref(ctx, qualifier, column.name.clone());
            let source = ctx
                .choose_stored_literal(&table_name, &column.name)
                .and_then(|lit| literal_pattern_source(&lit))
                .unwrap_or_else(|| {
                    let lit = generate_literal(ctx, DataType::Text, generator.policy());
                    literal_pattern_source(&lit).unwrap_or_default()
                });
            let pattern = build_pattern(ctx, &source, op, escape);
            (left, Expr::literal(ctx, Literal::Text(pattern)))
        }
        None => (
            generate_binop_left(generator, ctx, depth)?,
            generate_binop_right(generator, ctx, depth)?,
        ),
    };
    Ok(Expr::pattern_match(ctx, left, op, right, escape))
}

/// Pick a column in scope that LIKE or GLOB can compare. Returns the
/// qualifier to write before the column, the table name and the column.
fn choose_pattern_column(ctx: &mut Context) -> Option<(Option<String>, String, ColumnDef)> {
    let scope = ctx.tables_in_scope();
    let candidates: Vec<(Option<String>, String, ColumnDef)> = scope
        .iter()
        .flat_map(|st| {
            // Qualify the column when another table is in scope, so that a
            // column name that two tables share is not ambiguous.
            let qualifier =
                (scope.len() > 1 || st.qualifier != st.table.name).then(|| st.qualifier.clone());
            st.table
                .filterable_columns()
                .map(move |c| (qualifier.clone(), st.table.name.clone(), c.clone()))
        })
        .collect();
    ctx.choose(&candidates).cloned()
}

/// Returns the text that LIKE or GLOB sees for `lit`, or `None` for values
/// whose text form is not worth building a pattern from.
pub(super) fn literal_pattern_source(lit: &Literal) -> Option<String> {
    match lit {
        Literal::Text(s) => Some(s.clone()),
        Literal::Integer(i) => Some(i.to_string()),
        Literal::Null | Literal::Real(_) | Literal::Blob(_) | Literal::Boolean(_) => None,
    }
}

/// Build a LIKE or GLOB pattern that matches `source`, or nearly does: keep a
/// prefix, a suffix or a middle part and replace the rest with `%` or `*`,
/// replace single characters with `_` or `?`, change the case of letters (LIKE
/// ignores case of ASCII letters, GLOB does not), and sometimes append a
/// character so that the pattern no longer matches. With an escape character,
/// literal `%` and `_` in `source` are escaped, and an escaped wildcard is
/// sometimes added.
pub(super) fn build_pattern(
    ctx: &mut Context,
    source: &str,
    op: BinOp,
    escape: Option<char>,
) -> String {
    let (any, one) = if matches!(op, BinOp::Glob) {
        ('*', '?')
    } else {
        ('%', '_')
    };
    let chars: Vec<char> = source.chars().collect();
    let len = chars.len();
    let start = ctx.gen_range(len + 1);
    let end = ctx.gen_range_inclusive(start, len);
    let (lead, kept, trail) = match ctx.gen_range(5) {
        0 => (false, &chars[..end], true),
        1 => (true, &chars[start..], false),
        2 => (true, &chars[start..end], true),
        _ => (false, &chars[..], false),
    };

    let mut pattern = String::new();
    if lead {
        pattern.push(any);
    }
    for &c in kept {
        let roll = ctx.gen_range(10);
        if roll == 0 {
            pattern.push(one);
            continue;
        }
        let c = if roll == 1 && matches!(op, BinOp::Like) {
            flip_ascii_case(c)
        } else {
            c
        };
        if escape.is_some_and(|e| c == e || c == '%' || c == '_') {
            pattern.push(escape.unwrap());
        } else if matches!(op, BinOp::Glob) && matches!(c, '*' | '?' | '[') {
            pattern.push('[');
            pattern.push(c);
            pattern.push(']');
            continue;
        }
        pattern.push(c);
    }
    if let Some(e) = escape {
        if ctx.gen_bool_with_prob(0.2) {
            pattern.push(e);
            pattern.push(if ctx.gen_bool_with_prob(0.5) {
                '%'
            } else {
                '_'
            });
        }
    }
    if matches!(op, BinOp::Glob) && ctx.gen_bool_with_prob(0.1) {
        pattern.push_str("[a-m]");
    }
    if trail {
        pattern.push(any);
    }
    if ctx.gen_bool_with_prob(0.1) {
        pattern.push('x');
    }
    pattern
}

fn flip_ascii_case(c: char) -> char {
    if c.is_ascii_lowercase() {
        c.to_ascii_uppercase()
    } else {
        c.to_ascii_lowercase()
    }
}

/// Generate an array operand for array binary operators.
/// 60% probability of using an array column from scope, 40% falls back to array literal.
fn generate_array_operand<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    _depth: usize,
) -> Result<Expr, GenError> {
    // Try to pick an array column from scope
    if ctx.gen_bool_with_prob(0.6) {
        let array_col_names: Vec<(Option<String>, String)> = ctx
            .tables_in_scope()
            .iter()
            .flat_map(|st| {
                let qualifier = st.qualifier.clone();
                st.table
                    .array_columns()
                    .map(move |c| (Some(qualifier.clone()), c.name.clone()))
            })
            .collect();

        if !array_col_names.is_empty() {
            let (qualifier, col_name) = ctx.choose(&array_col_names).unwrap().clone();
            return Ok(Expr::column_ref(ctx, qualifier, col_name));
        }
    }

    // Fall back to a simple array literal (don't recurse into generate_array_literal_expr
    // which calls generate_expr — that can pick ArrayLiteral or BinaryOp(Array) again,
    // causing exponential stack growth).
    let config = &generator.policy().literal_config;
    let size = ctx.gen_range_inclusive(config.array_min_size, config.array_max_size);
    let mut elements = Vec::with_capacity(size);
    for _ in 0..size {
        let lit = generate_literal(ctx, DataType::Integer, generator.policy());
        elements.push(Expr::literal(ctx, lit));
    }
    Ok(Expr::array_literal(ctx, elements))
}

/// Generate the left operand of a binary operation.
#[trace_gen(Origin::BinaryOpLeft)]
fn generate_binop_left<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    generate_expr(generator, ctx, depth + 1)
}

/// Generate the right operand of a binary operation.
#[trace_gen(Origin::BinaryOpRight)]
fn generate_binop_right<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    generate_expr(generator, ctx, depth + 1)
}

#[derive(Clone, Copy)]
enum OpType {
    Comparison,
    Logical,
    Arithmetic,
    String,
    Bitwise,
    Array,
}

/// Generate a unary operation.
fn generate_unary_op<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let ops = [UnaryOp::Neg, UnaryOp::Not, UnaryOp::BitNot];
    let op = *ctx.choose(&ops).unwrap();

    let operand = generate_expr(generator, ctx, depth + 1)?;
    Ok(Expr::unary_op(ctx, op, operand))
}

/// Generate a function call expression.
fn generate_function_call<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let func_config = &generator.policy().function_config;
    let func = func_config.select_function(ctx)?;

    let args = generate_function_args(generator, ctx, depth, func)?;

    Ok(Expr::function_call(ctx, func.name.to_string(), args))
}

/// Generate arguments for a function call.
#[trace_gen(Origin::FunctionArg)]
fn generate_function_args<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    func: &FunctionDef,
) -> Result<Vec<Expr>, GenError> {
    let arg_count = func.arg_count(ctx);
    let mut args = Vec::with_capacity(arg_count);

    for i in 0..arg_count {
        let arg = generate_function_arg(generator, ctx, depth, func, i)?;
        args.push(arg);
    }

    Ok(args)
}

/// Generate a single function argument.
fn generate_function_arg<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
    func: &FunctionDef,
    arg_index: usize,
) -> Result<Expr, GenError> {
    // Check if this function has integer argument constraints (e.g., zeroblob)
    if let Some(max_val) = func.int_arg_max {
        if let Some(expected_type) = func.arg_type_at(arg_index) {
            if expected_type == DataType::Integer {
                // Generate a constrained integer literal
                let val = ctx.gen_range_inclusive(0, max_val as usize) as i64;
                return Ok(Expr::literal(ctx, Literal::Integer(val)));
            }
        }
        // If no specific type, still apply the constraint for safety
        if func.arg_types.is_empty() {
            let val = ctx.gen_range_inclusive(0, max_val as usize) as i64;
            return Ok(Expr::literal(ctx, Literal::Integer(val)));
        }
    }

    // For Array-category functions with ANY arg type, sometimes use an array column ref
    if func.category == FunctionCategory::Array
        && func.arg_type_at(arg_index).is_none()
        && ctx.gen_bool_with_prob(0.5)
    {
        let array_col_names: Vec<(Option<String>, String)> = ctx
            .tables_in_scope()
            .iter()
            .flat_map(|st| {
                let qualifier = st.qualifier.clone();
                st.table
                    .array_columns()
                    .map(move |c| (Some(qualifier.clone()), c.name.clone()))
            })
            .collect();

        if !array_col_names.is_empty() {
            let (qualifier, col_name) = ctx.choose(&array_col_names).unwrap().clone();
            return Ok(Expr::column_ref(ctx, qualifier, col_name));
        }
    }

    // Check if there's a specific expected type for this argument
    if let Some(expected_type) = func.arg_type_at(arg_index) {
        // Generate a literal of the expected type
        let lit = generate_literal(ctx, expected_type, generator.policy());
        return Ok(Expr::literal(ctx, lit));
    }

    // Otherwise, generate a general expression
    generate_expr(generator, ctx, depth + 1)
}

/// Generate an IS NULL / IS NOT NULL expression.
fn generate_is_null<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let negated = ctx.gen_bool_with_prob(expr_config.is_null_negation_probability);
    let expr = generate_expr(generator, ctx, depth + 1)?;
    Ok(Expr::is_null(ctx, expr, negated))
}

/// Generate a BETWEEN expression.
fn generate_between<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let negated = ctx.gen_bool_with_prob(expr_config.between_negation_probability);
    let expr = generate_expr(generator, ctx, depth + 1)?;
    let low = generate_expr(generator, ctx, depth + 1)?;
    let high = generate_expr(generator, ctx, depth + 1)?;
    Ok(Expr::between(ctx, expr, low, high, negated))
}

/// Generate an IN list expression.
fn generate_in_list<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let negated = ctx.gen_bool_with_prob(expr_config.in_list_negation_probability);
    let expr = generate_expr(generator, ctx, depth + 1)?;

    let list_size = ctx.gen_range_inclusive(1, generator.policy().max_in_list_size.min(5));
    let mut list = Vec::with_capacity(list_size);
    for _ in 0..list_size {
        list.push(generate_expr(generator, ctx, depth)?);
    }

    Ok(Expr::in_list(ctx, expr, list, negated))
}

/// Generate a CASE expression.
fn generate_case<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let max_branches = generator.policy().max_case_branches;
    let min_branches = expr_config.case_min_branches.min(max_branches);

    let num_when = ctx.gen_range_inclusive(min_branches, max_branches);
    let mut when_clauses = Vec::with_capacity(num_when);

    for _ in 0..num_when {
        let when_expr = generate_case_when(generator, ctx, depth)?;
        let then_expr = generate_case_then(generator, ctx, depth)?;
        when_clauses.push((when_expr, then_expr));
    }

    let else_clause = if ctx.gen_bool_with_prob(expr_config.case_else_probability) {
        Some(generate_case_else(generator, ctx, depth)?)
    } else {
        None
    };

    Ok(Expr::case_expr(ctx, None, when_clauses, else_clause))
}

/// Generate the WHEN condition of a CASE expression.
#[trace_gen(Origin::CaseWhen)]
fn generate_case_when<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    generate_expr(generator, ctx, depth + 1)
}

/// Generate the THEN result of a CASE expression.
#[trace_gen(Origin::CaseThen)]
fn generate_case_then<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    generate_expr(generator, ctx, depth + 1)
}

/// Generate the ELSE result of a CASE expression.
#[trace_gen(Origin::CaseElse)]
fn generate_case_else<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    generate_expr(generator, ctx, depth + 1)
}

/// Generate a CAST expression.
fn generate_cast<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let types = [
        DataType::Integer,
        DataType::Real,
        DataType::Text,
        DataType::Numeric,
    ];
    let target_type = *ctx.choose(&types).unwrap();

    let expr = generate_expr(generator, ctx, depth + 1)?;
    Ok(Expr::cast(ctx, expr, target_type))
}

/// Generate a scalar subquery expression.
/// Scalar subqueries must return exactly 1 column.
fn generate_subquery_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    let select = generate_simple_select(generator, ctx)?;
    Ok(Expr::subquery(ctx, select))
}

/// Generate an IN subquery expression (expr IN (SELECT ...) or expr NOT IN (SELECT ...)).
fn generate_in_subquery<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let negated = ctx.gen_bool_with_prob(expr_config.in_subquery_negation_probability);

    // Correlated IN is only unnested when its left side cannot fail. Keep the
    // general expression mix for other profiles.
    let expr = if generator
        .policy()
        .select_config
        .subquery_correlation_probability
        > 0.0
    {
        generate_column_ref(ctx)?
    } else {
        generate_expr(generator, ctx, depth + 1)?
    };

    // IN subqueries must return exactly 1 column
    let subquery = generate_in_select(generator, ctx)?;

    Ok(Expr::in_subquery(ctx, expr, subquery, negated))
}

/// Generate an EXISTS expression (EXISTS (SELECT ...) or NOT EXISTS (SELECT ...)).
fn generate_exists<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    let expr_config = &generator.policy().expr_config;
    let negated = ctx.gen_bool_with_prob(expr_config.exists_negation_probability);

    let subquery = generate_exists_select(generator, ctx)?;

    Ok(Expr::exists(ctx, subquery, negated))
}

/// Generate a WHERE clause condition.
#[trace_gen(Origin::Where)]
pub(super) fn generate_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    let probability = generator
        .policy()
        .expr_config
        .indexed_column_condition_probability;
    if ctx.gen_bool_with_prob(probability) {
        if let Some(condition) = generate_indexed_column_condition(generator, ctx) {
            return Ok(condition);
        }
    }
    if generator.policy().dialect == Dialect::Postgres {
        return generate_typed_expr(generator, ctx, 0, DataType::Boolean);
    }
    generate_expr(generator, ctx, 0)
}

/// Generate a condition that an index on a table in scope can serve: equality
/// terms on a prefix of the index columns, AND-ed with one comparison, BETWEEN,
/// IN list or IS NULL term on the next index column. The random expressions
/// from `generate_expr` rarely compare an indexed column with a constant, so
/// without this the index seek and range-scan code is seldom tested.
///
/// Returns `None` when no table in scope has an index, a PRIMARY KEY or a
/// UNIQUE column, or when the policy disables the needed expression kinds.
fn generate_indexed_column_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Option<Expr> {
    let weights = &generator.policy().expr_weights;
    if weights.weight_for(ExprKind::BinaryOp) == 0 || weights.weight_for(ExprKind::Literal) == 0 {
        return None;
    }
    let key_columns = indexed_column_lists(generator, ctx);
    let (table_name, qualifier, columns) = ctx.choose(&key_columns)?.clone();
    let prefix_len = ctx.gen_range_inclusive(1, columns.len());

    let mut condition: Option<Expr> = None;
    for (position, column) in columns[..prefix_len].iter().enumerate() {
        let column_ref = Expr::column_ref(ctx, qualifier.clone(), column.name.clone());
        let term = if position + 1 < prefix_len {
            let value = generate_column_literal(generator, ctx, &table_name, column);
            Expr::binary_op(ctx, column_ref, BinOp::Eq, value)
        } else {
            generate_indexed_column_term(generator, ctx, column_ref, &table_name, column)
        };
        condition = Some(match condition {
            Some(left) => Expr::binary_op(ctx, left, BinOp::And, term),
            None => term,
        });
    }
    condition
}

/// Returns, for each table in scope, the column lists that an index can seek
/// on: the leading columns of each index, and each PRIMARY KEY or UNIQUE
/// column. Each entry carries the key of the table's stored literals and the
/// qualifier to put in front of the columns.
fn indexed_column_lists<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &Context,
) -> Vec<(String, Option<String>, Vec<ColumnDef>)> {
    let scope = ctx.tables_in_scope();
    let mut lists = Vec::new();
    for scoped in scope {
        let table = &scoped.table;
        // Qualify the columns when another table is in scope, so that a
        // column name that two tables share is not ambiguous.
        let qualifier =
            (scope.len() > 1 || scoped.qualifier != table.name).then(|| scoped.qualifier.clone());
        let usable_column = |name: &str| {
            table
                .columns
                .iter()
                .find(|c| c.name == name && !c.data_type.is_array())
                .cloned()
        };
        for index in generator
            .schema()
            .indexes_for_table_in_database(&table.name, table.database.as_deref())
        {
            // An expression index lists no column name, so stop at the
            // first entry that is not a column of the table.
            let columns: Vec<ColumnDef> = index
                .columns
                .iter()
                .map_while(|name| usable_column(name))
                .collect();
            if !columns.is_empty() {
                lists.push((
                    stored_literal_table_key(generator.policy(), table),
                    qualifier.clone(),
                    columns,
                ));
            }
        }
        for column in &table.columns {
            if (column.primary_key || column.unique) && !column.data_type.is_array() {
                lists.push((
                    stored_literal_table_key(generator.policy(), table),
                    qualifier.clone(),
                    vec![column.clone()],
                ));
            }
        }
    }
    lists
}

/// Generate the last term of an indexed-column condition: a comparison, a
/// BETWEEN, an IN list, an IS NULL test, or, on a text column, a LIKE or GLOB
/// with a pattern built from a stored value, on `column_ref`. A form whose
/// expression kind has weight 0 in the policy, or LIKE and GLOB on another
/// column type, falls back to a comparison.
fn generate_indexed_column_term<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    column_ref: Expr,
    table_name: &str,
    column: &ColumnDef,
) -> Expr {
    let weights = &generator.policy().expr_weights;
    match ctx.gen_range(5) {
        0 if weights.weight_for(ExprKind::Between) > 0 => {
            let low = generate_column_literal(generator, ctx, table_name, column);
            let high = generate_column_literal(generator, ctx, table_name, column);
            Expr::between(ctx, column_ref, low, high, false)
        }
        1 if weights.weight_for(ExprKind::InList) > 0 => {
            let count = ctx.gen_range_inclusive(1, 4);
            let values = (0..count)
                .map(|_| generate_column_literal(generator, ctx, table_name, column))
                .collect();
            Expr::in_list(ctx, column_ref, values, false)
        }
        2 if weights.weight_for(ExprKind::IsNull) > 0 => Expr::is_null(ctx, column_ref, false),
        3 if column.data_type == DataType::Text => {
            let postgres = generator.policy().dialect == Dialect::Postgres;
            let op = if postgres || ctx.gen_bool_with_prob(0.5) {
                BinOp::Like
            } else {
                BinOp::Glob
            };
            let source = ctx
                .choose_stored_literal(table_name, &column.name)
                .and_then(|lit| literal_pattern_source(&lit))
                .unwrap_or_default();
            let pattern = build_pattern(ctx, &source, op, None);
            let pattern = if postgres {
                pg_like_pattern(pattern, None)
            } else {
                pattern
            };
            let pattern = Expr::literal(ctx, Literal::Text(pattern));
            Expr::pattern_match(ctx, column_ref, op, pattern, None)
        }
        _ => {
            const OPERATORS: [BinOp; 5] = [BinOp::Eq, BinOp::Lt, BinOp::Le, BinOp::Gt, BinOp::Ge];
            let op = OPERATORS[ctx.gen_range(OPERATORS.len())];
            let value = generate_column_literal(generator, ctx, table_name, column);
            Expr::binary_op(ctx, column_ref, op, value)
        }
    }
}

/// Generate a literal of the type of `column`, edge values included, as an
/// expression. Half of the time it reuses a value that an INSERT or UPDATE
/// wrote to that column instead. A fresh random value almost never equals a
/// stored one, and the index seek code handles a key equal to the bound
/// differently from other keys.
fn generate_column_literal<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table_name: &str,
    column: &ColumnDef,
) -> Expr {
    let postgres = generator.policy().dialect == Dialect::Postgres;
    let stored = if ctx.gen_bool_with_prob(0.5) {
        if postgres {
            choose_stored_pg_literal(ctx, table_name, column)
        } else {
            ctx.choose_stored_literal(table_name, &column.name)
        }
    } else {
        None
    };
    let literal = stored.unwrap_or_else(|| {
        if postgres {
            generate_column_pg_literal(ctx, generator.policy(), table_name, column)
        } else {
            generate_literal(ctx, column.data_type, generator.policy())
        }
    });
    Expr::literal(ctx, literal)
}

/// Pick the escape character of a LIKE ... ESCAPE expression.
#[trace_gen(Origin::LikeEscape)]
pub(super) fn generate_like_escape(ctx: &mut Context) -> char {
    const ESCAPES: [char; 5] = ['!', '\\', '#', '^', 'x'];
    ESCAPES[ctx.gen_range(ESCAPES.len())]
}

/// Generate an ARRAY[...] literal expression.
fn generate_array_literal_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    let config = &generator.policy().literal_config;
    let size = ctx.gen_range_inclusive(config.array_min_size, config.array_max_size);

    let mut elements = Vec::with_capacity(size);
    for _ in 0..size {
        let elem = generate_expr(generator, ctx, depth + 1)?;
        elements.push(elem);
    }

    Ok(Expr::array_literal(ctx, elements))
}

/// Generate an array subscript expression: expr[index].
fn generate_array_subscript_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    depth: usize,
) -> Result<Expr, GenError> {
    // The array part: either a column ref or an array literal
    let array_expr = generate_expr(generator, ctx, depth + 1)?;

    // The index: generate a small positive integer
    let idx_val = ctx.gen_range_inclusive(1, 10) as i64;
    let index_expr = Expr::literal(ctx, crate::ast::Literal::Integer(idx_val));

    Ok(Expr::array_subscript(ctx, array_expr, index_expr))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::policy::Policy;
    use crate::schema::{ColumnDef, SchemaBuilder, Table};

    fn test_generator() -> SqlGen<Full> {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        SqlGen::new(schema, Policy::default())
    }

    #[test]
    fn test_generate_expr() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(42);

        let expr = ctx.with_table_scope([(table, None)], |ctx| generate_expr(&generator, ctx, 0));
        assert!(expr.is_ok());
    }

    #[test]
    fn test_generate_condition() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(42);

        let cond = ctx.with_table_scope([(table, None)], |ctx| generate_condition(&generator, ctx));
        assert!(cond.is_ok());
    }

    #[test]
    fn patterns_escape_literal_wildcards() {
        let mut ctx = Context::new_with_seed(3);
        for _ in 0..200 {
            let pattern = build_pattern(&mut ctx, "a%b_c!d", BinOp::Like, Some('!'));
            // A `%` from the source text follows an escape character, and a
            // `!` from the source is doubled. (A `_` can also be a wildcard
            // that replaced a source character.)
            assert!(!pattern.contains("a%b"), "{pattern}");
            assert!(!pattern.contains("c!d"), "{pattern}");
        }
    }

    #[test]
    fn pattern_matches_compare_a_column_with_a_pattern() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(11);
        let mut saw_escape = false;
        for _ in 0..200 {
            let expr = ctx
                .with_table_scope([(table.clone(), None)], |ctx| {
                    generate_pattern_match(&generator, ctx, 0, BinOp::Like)
                })
                .unwrap();
            let sql = expr.to_string();
            assert!(sql.contains(" LIKE "), "{sql}");
            saw_escape |= sql.contains(" ESCAPE '");
        }
        assert!(saw_escape);
    }

    #[test]
    fn indexed_column_conditions_use_index_prefixes() {
        use crate::schema::Index;

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "orders",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("customer", DataType::Integer),
                    ColumnDef::new("placed", DataType::Text),
                    ColumnDef::new("note", DataType::Text),
                ],
            ))
            .index(Index::new(
                "orders_customer_placed",
                "orders",
                vec!["customer".to_string(), "placed".to_string()],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, Policy::default());
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(7);

        let mut saw_two_column_prefix = false;
        for _ in 0..200 {
            let condition = ctx
                .with_table_scope([(table.clone(), None)], |ctx| {
                    generate_indexed_column_condition(&generator, ctx)
                })
                .expect("the table has an index");
            let sql = condition.to_string();
            assert!(!sql.contains("note"), "an unindexed column was used: {sql}");
            if sql.starts_with("(customer = ") && sql.contains(" AND placed ") {
                saw_two_column_prefix = true;
            }
        }
        assert!(saw_two_column_prefix);
    }

    #[test]
    fn test_depth_limiting() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(42);

        // At max depth, should only generate simple expressions
        let expr = ctx.with_table_scope([(table, None)], |ctx| generate_expr(&generator, ctx, 10));
        assert!(expr.is_ok());
    }

    #[test]
    fn test_generate_function_call() {
        use crate::policy::ExprWeights;

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        // Create policy with high function_call weight to ensure we hit it
        let policy = Policy::default().with_expr_weights(ExprWeights {
            function_call: 100,
            column_ref: 0,
            literal: 0,
            binary_op: 0,
            unary_op: 0,
            subquery: 0,
            case_expr: 0,
            cast: 0,
            between: 0,
            in_list: 0,
            in_subquery: 0,
            is_null: 0,
            exists: 0,
            array_literal: 0,
            array_subscript: 0,
            window_function: 0,
            collate: 0,
            raise: 0,
        });

        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(42);

        let expr = ctx.with_table_scope([(table, None)], |ctx| {
            generate_function_call(&generator, ctx, 0)
        });
        assert!(expr.is_ok());

        let expr_str = expr.unwrap().to_string();
        // Should contain a function call with parentheses
        assert!(expr_str.contains('('));
        assert!(expr_str.contains(')'));
    }

    #[test]
    fn test_function_call_in_select() {
        use crate::policy::ExprWeights;

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();

        let policy = Policy::default().with_expr_weights(ExprWeights {
            function_call: 50,
            column_ref: 25,
            literal: 25,
            binary_op: 0,
            unary_op: 0,
            subquery: 0,
            case_expr: 0,
            cast: 0,
            between: 0,
            in_list: 0,
            in_subquery: 0,
            is_null: 0,
            exists: 0,
            array_literal: 0,
            array_subscript: 0,
            window_function: 0,
            collate: 0,
            raise: 0,
        });

        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(123);

        // Get all function names from the static definitions
        let function_names: Vec<_> = crate::functions::scalar_functions()
            .chain(crate::functions::aggregate_functions())
            .map(|f| f.name)
            .collect();

        // Generate several statements; some should contain function calls
        let mut found_function_call = false;
        for _ in 0..50 {
            if let Ok(stmt) = generator.statement(&mut ctx) {
                let sql = stmt.to_string();
                // Check if any known function name appears in the SQL
                if function_names.iter().any(|name| sql.contains(name)) {
                    found_function_call = true;
                    break;
                }
            }
        }
        assert!(found_function_call, "Should generate function calls");
    }

    #[test]
    fn test_show_generated_functions() {
        use crate::policy::ExprWeights;

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        // High function_call weight to generate lots of functions
        let policy = Policy::default().with_expr_weights(ExprWeights {
            function_call: 60,
            column_ref: 20,
            literal: 20,
            binary_op: 0,
            unary_op: 0,
            subquery: 0,
            case_expr: 0,
            cast: 0,
            between: 0,
            in_list: 0,
            in_subquery: 0,
            is_null: 0,
            exists: 0,
            array_literal: 0,
            array_subscript: 0,
            window_function: 0,
            collate: 0,
            raise: 0,
        });

        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(12345);

        println!("\n=== Generated SQL with Function Calls ===");
        let mut function_count = 0;
        for i in 0..15 {
            if let Ok(stmt) = generator.statement(&mut ctx) {
                let sql = stmt.to_string();
                println!("{}. {}", i + 1, sql);
                if sql.contains('(') && !sql.contains("INSERT") {
                    function_count += 1;
                }
            }
        }
        println!("=== Found {function_count} statements with function calls ===\n");
        assert!(
            function_count > 0,
            "Should have generated some function calls"
        );
    }

    #[test]
    fn test_where_with_subqueries() {
        use crate::policy::{ExprWeights, SelectConfig};

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        // High weights for EXISTS and IN subquery so WHERE clauses contain them
        let policy = Policy::default()
            .with_expr_weights(ExprWeights {
                column_ref: 5,
                literal: 5,
                binary_op: 5,
                unary_op: 0,
                function_call: 0,
                subquery: 10,
                case_expr: 0,
                cast: 0,
                between: 0,
                in_list: 0,
                in_subquery: 30,
                is_null: 0,
                exists: 30,
                array_literal: 0,
                array_subscript: 0,
                window_function: 0,
                collate: 0,
                raise: 0,
            })
            .with_select_config(SelectConfig {
                where_probability: 1.0,
                ..Default::default()
            });

        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(42);

        let mut found_exists_in_where = false;
        let mut found_in_select_in_where = false;

        for _ in 0..100 {
            if let Ok(stmt) = generator.statement(&mut ctx) {
                let sql = stmt.to_string();
                if let Some(where_part) = sql.split("WHERE").nth(1) {
                    if where_part.contains("EXISTS") {
                        found_exists_in_where = true;
                    }
                    if where_part.contains("IN (SELECT") || where_part.contains("NOT IN (SELECT") {
                        found_in_select_in_where = true;
                    }
                }
                if found_exists_in_where && found_in_select_in_where {
                    break;
                }
            }
        }

        assert!(
            found_exists_in_where || found_in_select_in_where,
            "WHERE clauses should contain EXISTS or IN (SELECT ...) expressions"
        );
    }

    #[test]
    fn test_generate_exists_and_in_subquery() {
        use crate::policy::ExprWeights;

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "orders",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();

        // High weights for EXISTS and IN subquery
        let policy = Policy::default().with_expr_weights(ExprWeights {
            column_ref: 10,
            literal: 10,
            binary_op: 0,
            unary_op: 0,
            function_call: 0,
            subquery: 0,
            case_expr: 0,
            cast: 0,
            between: 0,
            in_list: 0,
            in_subquery: 40,
            is_null: 0,
            exists: 40,
            array_literal: 0,
            array_subscript: 0,
            window_function: 0,
            collate: 0,
            raise: 0,
        });

        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(42);

        let mut found_exists = false;
        let mut found_in_subquery = false;

        for _ in 0..50 {
            if let Ok(stmt) = generator.statement(&mut ctx) {
                let sql = stmt.to_string();
                if sql.contains("EXISTS") {
                    found_exists = true;
                }
                if sql.contains(" IN (SELECT") || sql.contains(" NOT IN (SELECT") {
                    found_in_subquery = true;
                }
                if found_exists && found_in_subquery {
                    break;
                }
            }
        }

        assert!(
            found_exists || found_in_subquery,
            "Should generate EXISTS or IN subquery expressions"
        );
    }
}
