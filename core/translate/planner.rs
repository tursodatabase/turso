use super::plan::NamedWindowBound;
use super::{
    expr::{walk_expr, walk_expr_mut},
    plan::{
        Aggregate, Distinctness, EvalAt, JoinInfo, JoinOrderMember, JoinOrigin, Operation,
        ResultSetColumn, TableReferences, WhereTerm, WhereTermOrigin,
    },
};
use crate::ast::{self, Expr, Over, TableInternalId};
use crate::dialect::ClauseKind;
use crate::translate::bind::BindContext;
use crate::translate::plan::BitSet;
use crate::translate::plan::{JoinedTable, OuterQueryReference, Window, WindowFunction};
use crate::translate::{
    emitter::Resolver,
    expand::CteScope,
    expr::{
        build_between_terms, expr_contains_subquery, expr_is_nondeterministic, expr_is_volatile,
        expr_vector_size, find_result_column_by_alias, BindScope, WalkControl,
    },
    plan::{NonFromClauseSubquery, SubqueryOrigin, SubqueryState},
    select::{bare_name, clause_visibility},
};
use crate::{
    ast::Limit,
    function::Func,
    schema::Table,
    util::{
        exprs_are_equivalent, normalize_ident, visit_expr_with_subqueries,
        walk_expr_with_subqueries, AstVisitor,
    },
    Result,
};
use crate::{
    function::{AccumulatorFunc, AggFunc, WindowFunc},
    sync::Arc,
    translate::expr::{bind_and_rewrite_expr, bind_names_and_subqueries},
};

/// Valid ways to refer to the rowid of a btree table.
pub(crate) const ROWID_STRS: [&str; 3] = ["rowid", "_rowid_", "oid"];

/// Adds the aggregate call `expr`, which has no OVER clause, to `aggs` unless
/// an equivalent call is there, as SQLite's analyzeAggregate adds it to the
/// AggInfo of its query.
pub(crate) fn add_aggregate(
    aggs: &mut Vec<Aggregate>,
    expr: &Expr,
    resolver: &Resolver,
) -> Result<()> {
    if let Expr::Typed(typed) = expr {
        let ast::Typed::Aggregate {
            distinct,
            args,
            order_by,
            within_group,
            filter,
            ..
        } = &**typed
        else {
            unreachable!("a typed aggregate call is an Aggregate node");
        };
        if aggs
            .iter()
            .all(|a| !exprs_are_equivalent(&a.original_expr, expr))
        {
            aggs.push(Aggregate {
                order_cursor: None,
                func: AggFunc::Dialect(resolver.typing.typer().aggregate(expr)),
                // Each row passes the WITHIN GROUP keys. The direct arguments are passed once per
                // group ([Aggregate::direct_arguments]).
                args: if *within_group {
                    order_by.iter().map(|term| (*term.expr).clone()).collect()
                } else {
                    args.clone()
                },
                original_expr: expr.clone(),
                distinctness: if *distinct {
                    Distinctness::Distinct {
                        ctx: None,
                        ordered: false,
                    }
                } else {
                    Distinctness::NonDistinct
                },
                filter_expr: filter.clone().map(Box::new),
                fraction_reg: None,
            });
        }
        return Ok(());
    }
    let (name, args, distinctness, filter_over, order_by, within_group) = match expr {
        Expr::FunctionCall {
            name,
            args,
            distinctness,
            filter_over,
            order_by,
            within_group,
            schema_expr: _schema_expr,
        } => (
            name,
            args.as_slice(),
            distinctness.as_ref(),
            filter_over,
            order_by.as_slice(),
            within_group.as_slice(),
        ),
        Expr::FunctionCallStar {
            name,
            filter_over,
            schema_expr: _schema_expr,
        } => (name, &[][..], None, filter_over, &[][..], &[][..]),
        _ => unreachable!("an aggregate call is a function call"),
    };
    let filter_expr = filter_over.filter_clause.clone();
    if !within_group.is_empty() {
        let ordered_set = build_ordered_set_aggregate(
            name,
            args,
            distinctness,
            order_by,
            within_group,
            filter_over,
        )?;
        return add_aggregate_if_not_exists(
            aggs,
            expr,
            &ordered_set.args,
            Distinctness::NonDistinct,
            ordered_set.func,
            filter_expr,
        );
    }
    let func = match resolver.resolve_function(name.as_str(), args.len())? {
        Some(Func::Agg(f)) => f,
        Some(Func::External(f)) if f.func.is_aggregate() => {
            AggFunc::External(f.func.clone().into())
        }
        _ => unreachable!("aggregate_call_name found an aggregate"),
    };
    add_aggregate_if_not_exists(
        aggs,
        expr,
        args,
        Distinctness::from_ast(distinctness),
        func,
        filter_expr,
    )
}

/// Links the window function call `expr` to its window in `windows`, as
/// SQLite's sqlite3WindowLink. `windows` is `None` in a clause that cannot
/// call a window function (SQLite's NC_AllowWin is not set). Does nothing
/// when `expr` is not a call of a known window or aggregate function.
pub(super) fn link_window_function(
    windows: Option<&mut Vec<Window>>,
    named_windows: &mut [crate::translate::plan::NamedWindowDef],
    resolver: &Resolver,
    expr: &Expr,
) -> Result<()> {
    let (name, args_count, distinctness, filter_over, order_by, within_group) = match expr {
        Expr::FunctionCall {
            name,
            args,
            distinctness,
            filter_over,
            order_by,
            within_group,
            schema_expr: _schema_expr,
        } => (
            name,
            args.len(),
            distinctness.as_ref(),
            filter_over,
            order_by.as_slice(),
            within_group.as_slice(),
        ),
        Expr::FunctionCallStar {
            name,
            filter_over,
            schema_expr: _schema_expr,
        } => (name, 0, None, filter_over, &[][..], &[][..]),
        _ => return Ok(()),
    };
    if !within_group.is_empty() {
        // The builder reports the first error that SQL with WITHIN GROUP and
        // OVER has. For a function that is not an ordered-set aggregate, such
        // as sum(), that is "WITHIN GROUP is not supported", not the OVER error.
        build_ordered_set_aggregate(name, &[], distinctness, order_by, within_group, filter_over)?;
        unreachable!("an ordered-set aggregate cannot have an OVER clause");
    }
    let func = match resolver.resolve_function(name.as_str(), args_count)? {
        Some(Func::Agg(f)) => AccumulatorFunc::Agg(f),
        Some(Func::Window(f)) => AccumulatorFunc::Window(f),
        Some(Func::External(f)) if f.func.is_aggregate() => {
            AccumulatorFunc::Agg(AggFunc::External(f.func.clone().into()))
        }
        _ => return Ok(()),
    };
    let Some(over_clause) = filter_over.over_clause.as_deref() else {
        crate::bail_error!(
            MisusedWindowFunction,
            "misuse of window function {}()",
            name.as_str()
        );
    };
    if !order_by.is_empty() {
        crate::bail_parse_error!(
            "ORDER BY may not be used with non-aggregate {}()",
            name.as_str()
        );
    }
    if distinctness.is_some() {
        crate::bail_parse_error!("DISTINCT is not supported for window functions");
    }
    if windows.is_none() {
        crate::bail_error!(
            MisusedWindowFunction,
            "misuse of window function {}()",
            name.as_str()
        );
    }
    if matches!(func, AccumulatorFunc::Agg(AggFunc::External(_))) {
        crate::bail_parse_error!(
            "{}() is an extension aggregate and cannot be used as a window function",
            name.as_str()
        );
    }
    // FILTER decides which input rows contribute to a running aggregate, so
    // it is only meaningful for aggregating window functions. Non-aggregate
    // ones (`row_number`/`lag`/`lead`) have nothing to filter.
    if matches!(func, AccumulatorFunc::Window(_)) && filter_over.filter_clause.is_some() {
        crate::bail_parse_error!("FILTER clause may only be used with aggregate window functions");
    }
    expr_vector_size(expr)?;
    if let Some(windows) = windows {
        // An inline `OVER (base ...)` chains to a named window from the
        // SELECT's WINDOW clause (sqlite3WindowUpdate, window.c:676). Any
        // named window is a candidate here, and a missing base is an error
        // — unlike WINDOW-clause chaining, which only sees earlier defs.
        let over_effective: std::borrow::Cow<'_, ast::Over> = match over_clause {
            ast::Over::Window(window) if window.base.is_some() => {
                std::borrow::Cow::Owned(ast::Over::Window(chain_inline_window_base(
                    resolver.schema().ident_rules(),
                    window,
                    named_windows,
                    windows,
                )?))
            }
            _ => std::borrow::Cow::Borrowed(over_clause),
        };
        let over_clause: &ast::Over = &over_effective;
        // Pick each function's effective frame (sqlite3WindowUpdate,
        // window.c:687-725):
        // - Built-ins with a coerced frame (rank, row_number, ...) ignore
        //   the user clause entirely — including its validation, so a
        //   user EXCLUDE or unsupported shape is dropped, not rejected.
        // - Everything else honors the user clause, defaulting to
        //   RANGE UNBOUNDED PRECEDING TO CURRENT ROW.
        // Functions whose effective frames differ can't share one buffer
        // pass (window.c:1679), so they land in separate `Window` entries.
        let has_coerced_frame = matches!(
            &func,
            AccumulatorFunc::Window(w) if w.coerced_frame().is_some()
        );
        let user_frame = if has_coerced_frame {
            None
        } else {
            match over_clause {
                ast::Over::Window(window) => crate::translate::plan::validate_frame_clause(
                    &window.frame_clause,
                    window.order_by.len(),
                )?,
                ast::Over::Name(name) => {
                    // Named windows store their FRAME clause on the
                    // `NamedWindowDef`. Look it up and validate the
                    // clause as this function's user_frame.
                    let window_name =
                        normalize_ident(resolver.schema().ident_rules(), name.as_str());
                    let def = named_windows
                        .iter()
                        .rfind(|d| d.name == window_name)
                        .ok_or_else(|| crate::LimboError::UndefinedObject {
                            kind: "window",
                            name: window_name.to_string(),
                        })?;
                    // `bound` may already be `None` (taken on an earlier
                    // attachment), but the def's order_by length we
                    // need for validation lives on `bound`. After take
                    // we know a sister resolved Window exists with the
                    // same order_by length.
                    let order_by_len = match def.bound.as_ref() {
                        Some(b) => b.order_by.len(),
                        None => windows
                            .iter()
                            .rfind(|w| w.name.as_ref() == Some(&window_name))
                            .expect("sister Window exists after def bound was taken")
                            .order_by
                            .len(),
                    };
                    crate::translate::plan::validate_frame_clause(
                        &def.user_frame_clause,
                        order_by_len,
                    )?
                }
            }
        };
        let effective_frame = resolve_effective_frame(&func, user_frame)?;
        let window = resolve_window(
            resolver.schema().ident_rules(),
            windows,
            named_windows,
            over_clause,
            effective_frame,
        )?;
        // Two equivalent window expressions can share one `WindowFunction`
        // entry unless they contain nondeterministic calls like `random()`,
        // which SQLite evaluates separately at each SQL occurrence.
        let deduplicate = !expr_is_nondeterministic(expr, resolver)?;
        if deduplicate
            && window
                .functions
                .iter()
                .any(|f| exprs_are_equivalent(&f.original_expr, expr))
        {
            return Ok(());
        }
        window.functions.push(WindowFunction {
            func,
            original_expr: expr.clone(),
            rewritten: None,
        });
    }
    Ok(())
}

/// Decide the frame a function actually runs with, given any user-written
/// FRAME clause. Mirrors SQLite's `sqlite3WindowUpdate` policy at
/// `window.c:687-725`: the eight listed built-ins (row_number, rank,
/// dense_rank, percent_rank, cume_dist, ntile, lead, lag) ignore the
/// user clause and run with their coerced frame; aggregates and
/// first_value / last_value / nth_value honor whatever the user wrote
/// and default to RANGE UNBOUNDED PRECEDING TO CURRENT ROW.
fn resolve_effective_frame(
    func: &AccumulatorFunc,
    user_frame: Option<crate::translate::plan::Frame>,
) -> Result<crate::translate::plan::Frame> {
    use crate::ast::{FrameBound, FrameMode};
    use crate::translate::plan::Frame;

    // Built-ins with a coerced frame ignore the user clause entirely
    // (`Some(_)` from `coerced_frame()`). The rest honor it.
    if let AccumulatorFunc::Window(w) = func {
        if let Some(coerced) = w.coerced_frame() {
            return Ok(coerced);
        }
    }

    let Some(frame) = user_frame else {
        return Ok(Frame {
            mode: FrameMode::Range,
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::CurrentRow,
            exclude: None,
        });
    };
    // min/max use SQLite's per-function sorted-index strategy.
    // group_concat and json_group_* maintain removable-prefix state in
    // their aggregate payloads, matching their SQLite xInverse behavior.
    // first_value / nth_value don't need xInverse — they're WINDOWFUNCNOOP
    // (window.c:591) and read positionally from csr_app at output time, so
    // any frame shape works as long as the frame-index counters are
    // tracked. last_value's inverse is the frame-row count decrement
    // (window.c:505-522).
    let supports_sliding = matches!(
        func,
        AccumulatorFunc::Agg(
            AggFunc::Sum
                | AggFunc::Total
                | AggFunc::Count
                | AggFunc::Count0
                | AggFunc::Avg
                | AggFunc::Min
                | AggFunc::Max
                | AggFunc::GroupConcat
                | AggFunc::StringAgg,
        ) | AccumulatorFunc::Window(
            WindowFunc::FirstValue | WindowFunc::NthValue | WindowFunc::LastValue
        )
    );
    #[cfg(feature = "json")]
    let supports_sliding = supports_sliding
        || matches!(
            func,
            AccumulatorFunc::Agg(
                AggFunc::JsonGroupObject
                    | AggFunc::JsonbGroupObject
                    | AggFunc::JsonGroupArray
                    | AggFunc::JsonbGroupArray
            )
        );
    // Anything but an UNBOUNDED PRECEDING start makes the frame shrink
    // from the left, firing xInverse.
    let moving_start = !matches!(frame.start, FrameBound::UnboundedPreceding);
    if moving_start && frame.exclude.is_none() && !supports_sliding {
        crate::bail_parse_error!(
            "{}() does not yet support window frames with a moving start; \
             use a frame with UNBOUNDED PRECEDING start",
            func.as_str()
        );
    }
    Ok(frame)
}

/// Resolve the `Window` a function call should be attached to, given the
/// function's coerced frame. Two functions can share a `Window` only when
/// their OVER clauses are equivalent AND their coerced frames match —
/// functions with the same OVER but conflicting frames get separate
/// `Window` entries so each compiles to its own ephemeral-table pass.
/// Merge an inline `OVER (base ...)` window spec with its named base
/// window (sqlite3WindowChain, window.c:1276). The spec may not:
/// - have its own PARTITION BY,
/// - add ORDER BY when the base already has one,
/// - chain to a base that carries an explicit frame.
///
/// The result inherits the base's PARTITION BY (and its ORDER BY when the
/// spec has none), keeps its own frame clause, and drops the base ref.
fn chain_inline_window_base(
    rules: &dyn crate::schema::ident::IdentRules,
    window: &ast::Window,
    named_windows: &[crate::translate::plan::NamedWindowDef],
    windows: &[Window],
) -> Result<ast::Window> {
    let base = window.base.as_ref().expect("caller checked base.is_some()");
    let base_name = normalize_ident(rules, base.as_str());
    let Some(base_def) = named_windows.iter().rfind(|d| d.name == base_name) else {
        return Err(crate::LimboError::UndefinedObject {
            kind: "window",
            name: base_name,
        });
    };
    if !window.partition_by.is_empty() {
        crate::bail_parse_error!("cannot override PARTITION clause of window: {}", base_name);
    }
    // The base's bound clauses move into the first `Window` attached under
    // its name, so read them from wherever they currently live.
    let (base_partition, base_order) = match base_def.bound.as_ref() {
        Some(bound) => (bound.partition_by.clone(), bound.order_by.clone()),
        None => {
            let sister = windows
                .iter()
                .rfind(|w| w.name.as_deref() == Some(base_name.as_str()))
                .expect("sister Window must exist after the named def's bound was taken");
            (sister.partition_by.clone(), sister.order_by.clone())
        }
    };
    if !base_order.is_empty() && !window.order_by.is_empty() {
        crate::bail_parse_error!("cannot override ORDER BY clause of window: {}", base_name);
    }
    if base_def.user_frame_clause.is_some() {
        crate::bail_parse_error!(
            "cannot override frame specification of window: {}",
            base_name
        );
    }
    let mut merged = window.clone();
    merged.base = None;
    merged.partition_by = base_partition.into_iter().map(Box::new).collect();
    if merged.order_by.is_empty() {
        merged.order_by = base_order
            .into_iter()
            .map(|(expr, order, nulls)| ast::SortedColumn {
                expr: Box::new(expr),
                order: Some(order),
                nulls,
            })
            .collect();
    }
    Ok(merged)
}

fn resolve_window<'a>(
    rules: &dyn crate::schema::ident::IdentRules,
    windows: &'a mut Vec<Window>,
    named_windows: &mut [crate::translate::plan::NamedWindowDef],
    over_clause: &Over,
    frame: crate::translate::plan::Frame,
) -> Result<&'a mut Window> {
    match over_clause {
        Over::Window(window) => {
            if let Some(idx) = windows.iter().position(|w| w.is_equivalent(window, &frame)) {
                return Ok(&mut windows[idx]);
            }
            windows.push(Window::new_unnamed(window, frame)?);
            Ok(windows.last_mut().expect("just pushed, so must exist"))
        }
        Over::Name(name) => {
            let window_name = normalize_ident(rules, name.as_str());
            // Reuse an existing resolved entry with the same name AND
            // frame so functions sharing one coerced frame fold into one
            // ephemeral-table pass. SQLite uses the most recent
            // definition when names collide, so iterate in reverse.
            if let Some(idx) = windows
                .iter()
                .rposition(|w| w.name.as_ref() == Some(&window_name) && w.frame == frame)
            {
                return Ok(&mut windows[idx]);
            }
            // Need a new resolved entry. Verify the name exists.
            let def = named_windows
                .iter_mut()
                .rfind(|d| d.name == window_name)
                .ok_or_else(|| crate::LimboError::UndefinedObject {
                    kind: "window",
                    name: window_name.to_string(),
                })?;
            // First attachment under this name takes ownership of the
            // bound exprs. Subsequent distinct-frame
            // attachments deep-clone from a sister resolved Window —
            // the first attachment guarantees one exists.
            let bound = match def.bound.take() {
                Some(bound) => bound,
                None => {
                    let sister = windows
                        .iter()
                        .rfind(|w| w.name.as_ref() == Some(&window_name))
                        .expect("sister Window must exist after the named def was taken");
                    NamedWindowBound {
                        partition_by: sister.partition_by.clone(),
                        order_by: sister.order_by.clone(),
                    }
                }
            };
            windows.push(Window::from_named_bound(window_name, bound, frame));
            Ok(windows.last_mut().expect("just pushed, so must exist"))
        }
    }
}

fn add_aggregate_if_not_exists(
    aggs: &mut Vec<Aggregate>,
    expr: &Expr,
    args: &[Box<Expr>],
    distinctness: Distinctness,
    func: AggFunc,
    filter_expr: Option<Box<ast::Expr>>,
) -> Result<()> {
    if distinctness.is_distinct() && args.len() != 1 {
        crate::bail_parse_error!("DISTINCT aggregate functions must have exactly one argument");
    }
    if aggs
        .iter()
        .all(|a| !exprs_are_equivalent(&a.original_expr, expr))
    {
        // Most queries have one aggregate, and an Aggregate is large. The
        // first push to a Vec makes room for 4 entries, so the first
        // aggregate gets room for itself only, as in SQLite's AggInfo.
        if aggs.capacity() == 0 {
            aggs.reserve_exact(1);
        }
        aggs.push(Aggregate::new(func, args, expr, distinctness, filter_expr));
    }
    Ok(())
}

/// Maps a normalized function name to the ordered-set [`AggFunc`] it implements, if any.
/// Ordered-set aggregates are written `f(direct_args) WITHIN GROUP (ORDER BY x)`.
fn ordered_set_agg_func(normalized_name: &str) -> Option<AggFunc> {
    match normalized_name {
        "mode" => Some(AggFunc::Mode),
        "percentile_cont" => Some(AggFunc::PercentileCont),
        "percentile_disc" => Some(AggFunc::PercentileDisc),
        _ => None,
    }
}

struct OrderedSetAggregate {
    func: AggFunc,
    // Matches `add_aggregate_if_not_exists`, which consumes `&[Box<Expr>]`.
    #[allow(clippy::vec_box)]
    args: Vec<Box<Expr>>,
}

/// Validates a `WITHIN GROUP (ORDER BY ...)` ordered-set aggregate and rewrites it into a
/// uniform argument list for the rest of the pipeline: `[value]` for `mode`, or
/// `[value, fraction]` for the percentile functions. `value` is the single ORDER BY
/// expression; `fraction` is the direct argument.
fn build_ordered_set_aggregate(
    name: &ast::Name,
    args: &[Box<Expr>],
    distinctness: Option<&ast::Distinctness>,
    order_by: &[ast::SortedColumn],
    within_group: &[ast::SortedColumn],
    filter_over: &ast::FunctionTail,
) -> Result<OrderedSetAggregate> {
    let Some(func) = ordered_set_agg_func(&crate::util::fold_ascii_case(name.as_str())) else {
        crate::bail_parse_error!(
            "WITHIN GROUP is not supported for function {}()",
            name.as_str()
        );
    };
    if filter_over.over_clause.is_some() {
        crate::bail_parse_error!(
            "ordered-set aggregate {}() may not be used as a window function",
            name.as_str()
        );
    }
    if distinctness.is_some() {
        crate::bail_parse_error!(
            "DISTINCT is not supported for ordered-set aggregate {}()",
            name.as_str()
        );
    }
    if !order_by.is_empty() {
        crate::bail_parse_error!(
            "{}() does not accept an argument ORDER BY together with WITHIN GROUP",
            name.as_str()
        );
    }
    if within_group.len() != 1 {
        crate::bail_parse_error!(
            "WITHIN GROUP for {}() must specify exactly one ORDER BY expression",
            name.as_str()
        );
    }
    let sort_col = &within_group[0];
    if matches!(sort_col.order, Some(ast::SortOrder::Desc)) || sort_col.nulls.is_some() {
        crate::bail_parse_error!(
            "DESC and NULLS ordering inside WITHIN GROUP are not supported yet"
        );
    }
    let expected_direct_args = match func {
        AggFunc::Mode => 0,
        _ => 1, // percentile_cont / percentile_disc take the fraction
    };
    if args.len() != expected_direct_args {
        crate::bail_parse_error!("wrong number of arguments to function {}()", name.as_str());
    }
    let mut new_args: Vec<Box<Expr>> = Vec::with_capacity(args.len() + 1);
    new_args.push(sort_col.expr.clone());
    new_args.extend(args.iter().cloned());
    Ok(OrderedSetAggregate {
        func,
        args: new_args,
    })
}

#[turso_macros::trace_stack]
pub(super) fn parse_where(
    where_clause: Option<Box<Expr>>,
    table_references: &mut TableReferences,
    scope: &BindScope,
    out_where_clause: &mut Vec<WhereTerm>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &crate::sync::Arc<crate::Connection>,
) -> Result<()> {
    if let Some(mut where_expr) = where_clause {
        // The typer writes the two comparisons itself. For SQLite, binding
        // must count both column references for range and covering indexes.
        if !resolver.typing.has_typer() {
            rewrite_between_exprs_with_aliases(
                &mut where_expr,
                Some(resolver),
                Some((table_references, scope)),
            )?;
        }
        // SQLite resolves the names of the whole WHERE expression in one walk
        // (resolveSelectStep), and the order of the walk decides which error
        // it reports. So the expression is split into terms after binding.
        bind_names_and_subqueries(
            &mut where_expr,
            Some(table_references),
            &BindScope {
                completion: crate::translate::expr::FinishMode::Place(
                    crate::dialect::ExprClauseKind::Condition { clause: "WHERE" },
                ),
                ..*scope
            },
            resolver,
            binder,
            connection,
        )?;
        break_predicate_at_and_boundaries(*where_expr, out_where_clause);
    }
    Ok(())
}

/// Binds the names of the ON terms in `where_terms`. They can name the tables
/// that [TableReferences::tables_hidden_from_term] does not hide, and in
/// SQLite also the tables to the right of their join. They can name the
/// `aliases` that [crate::dialect::Dialect::clause_scope] allows. `scope`
/// is the scope of the SELECT core without its aliases.
///
/// Like SQLite, a term of an outer join, or of any join in a FROM clause that
/// has a RIGHT or FULL join, cannot name a table to the right of its join.
pub(super) fn bind_join_conditions(
    where_terms: &mut [WhereTerm],
    table_references: &mut TableReferences,
    aliases: &[ResultSetColumn],
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let reads_only_tables_since_comma = resolver
        .facts()
        .names
        .join_condition_reads_only_tables_since_comma;
    let has_right_or_full_join = table_references.joined_tables().iter().any(|table| {
        table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_right_rows)
    });
    for term in where_terms.iter_mut() {
        let WhereTermOrigin::Join(join) = term.origin else {
            continue;
        };
        let tables_to_the_right: Vec<TableInternalId> = table_references
            .joined_tables()
            .iter()
            .skip_while(|table| table.internal_id != join.right_table())
            .skip(1)
            .map(|table| table.internal_id)
            .collect();
        let mut hidden_tables = table_references
            .tables_hidden_from_term(term.origin)
            .to_vec();
        if reads_only_tables_since_comma {
            hidden_tables.extend_from_slice(&tables_to_the_right);
        } else {
            // LATERAL is not SQLite syntax. Like PostgreSQL, an ON term cannot
            // read a LATERAL subquery to its right.
            hidden_tables.extend(
                table_references
                    .joined_tables()
                    .iter()
                    .filter(|table| {
                        tables_to_the_right.contains(&table.internal_id)
                            && table.join_info.as_ref().is_some_and(|join| join.lateral)
                    })
                    .map(|table| table.internal_id),
            );
        }
        let names = clause_visibility(
            resolver,
            ClauseKind::On,
            bare_name(&term.expr).is_some(),
            aliases,
        );
        let term_scope = BindScope {
            aliases: names.aliases,
            hides_enclosing_queries: names.hides_enclosing_queries,
            hidden_tables: &hidden_tables,
            completion: crate::translate::expr::FinishMode::Place(
                crate::dialect::ExprClauseKind::Condition { clause: "JOIN/ON" },
            ),
            ..*scope
        };
        bind_names_and_subqueries(
            &mut term.expr,
            Some(table_references),
            &term_scope,
            resolver,
            binder,
            connection,
        )?;
        if join.is_outer() || has_right_or_full_join {
            let mut names_table_to_the_right = false;
            walk_expr(&term.expr, &mut |expr: &Expr| {
                if let Expr::Column { table, .. } | Expr::RowId { table, .. } = expr {
                    names_table_to_the_right |= tables_to_the_right.contains(table);
                }
                Ok(WalkControl::Continue)
            })?;
            if names_table_to_the_right {
                crate::bail_parse_error!("ON clause references tables to its right");
            }
        }
    }
    Ok(())
}

pub(super) fn rewrite_between_exprs(
    expr: &mut Expr,
    resolver: Option<&Resolver<'_>>,
) -> Result<()> {
    rewrite_between_exprs_with_aliases(expr, resolver, None)
}

fn rewrite_between_exprs_with_aliases(
    expr: &mut Expr,
    resolver: Option<&Resolver<'_>>,
    aliases: Option<(&TableReferences, &BindScope<'_>)>,
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut Expr| -> Result<WalkControl> {
        if let Expr::Between {
            lhs,
            not,
            start,
            end,
        } = e
        {
            let literal_bounds = is_literal_between_bound(start) && is_literal_between_bound(end);
            if !between_lhs_can_be_copied(lhs, literal_bounds, resolver, aliases)? {
                return Ok(WalkControl::Continue);
            }

            let (lower, upper, combine_op) = build_between_terms(
                std::mem::take(lhs.as_mut()),
                *not,
                std::mem::take(start.as_mut()),
                std::mem::take(end.as_mut()),
            );
            *e = Expr::Binary(Box::new(lower), combine_op, Box::new(upper));
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// A range can use two index constraints when it can evaluate its left side twice.
/// That is the case unless the left side can give another value the second time:
/// it calls `random()`, in the left side or in a subquery of it, or it is an alias
/// of such an expression. The date and time functions give the same value for the
/// whole statement, so they do not count. The text of the left side does not show every
/// call. A subquery of it can read a view, a CTE or a virtual table, or name an alias of
/// an enclosing query, and the body of each can call `random()`. Such a left side stays
/// whole too.
///
/// With literal bounds no index range can use the comparisons, so a split gains
/// nothing. There the left side also stays whole when it holds a subquery or calls
/// any nondeterministic function, as it did before.
fn between_lhs_can_be_copied(
    lhs: &Expr,
    literal_bounds: bool,
    resolver: Option<&Resolver<'_>>,
    aliases: Option<(&TableReferences, &BindScope<'_>)>,
) -> Result<bool> {
    if literal_bounds && expr_contains_subquery(lhs) {
        return Ok(false);
    }
    let Some(resolver) = resolver else {
        return Ok(true);
    };
    // The binder checks calls in SQLite's error order, including calls with the wrong arity.
    // A call that does not resolve here counts as one that can differ.
    let is_stable = |expr: &Expr| matches!(expr_is_volatile(expr, resolver), Ok(false));
    if literal_bounds && !matches!(expr_is_nondeterministic(lhs, resolver), Ok(false)) {
        return Ok(false);
    }
    if !is_stable(lhs) {
        return Ok(false);
    }
    let ctes = aliases.and_then(|(_, scope)| scope.ctes);
    if !subqueries_read_only_plain_tables(lhs, resolver, ctes) {
        return Ok(false);
    }
    let Some((tables, scope)) = aliases else {
        return Ok(true);
    };
    let scopes = std::iter::successors(Some(scope), |scope| scope.parent);
    if !scopes.clone().any(|scope| !scope.aliases.is_empty()) {
        return Ok(true);
    }
    let rules = resolver.schema().ident_rules();
    // A subquery that is written in the left side needs a query to hold it, and the bind
    // below has none. A name in the subquery can still be an alias of an enclosing
    // query, and the alias can hold a call that gives another value each time.
    if expr_contains_subquery(lhs) {
        let mut names_alias_with_call = false;
        walk_expr_with_subqueries(lhs, &mut |expr| {
            if let Expr::Id(id) = expr {
                names_alias_with_call |= scopes.clone().any(|scope| {
                    find_result_column_by_alias(rules, scope.aliases, id.as_str()).is_some_and(
                        |column| expr_contains_subquery(&column.expr) || !is_stable(&column.expr),
                    )
                });
            }
            Ok(if names_alias_with_call {
                WalkControl::SkipChildren
            } else {
                WalkControl::Continue
            })
        })?;
        return Ok(!names_alias_with_call);
    }
    let mut has_alias = false;
    walk_expr(lhs, &mut |expr| {
        if let Expr::Id(id) = expr {
            has_alias |= scopes.clone().any(|scope| {
                find_result_column_by_alias(rules, scope.aliases, id.as_str()).is_some()
            });
        }
        Ok(if has_alias {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    })?;
    if !has_alias {
        return Ok(true);
    }

    // A correlated reference can record a column read or an aggregate in an
    // enclosing clause. Keep the names of those clauses and isolate their outputs.
    let mut scopes: Vec<_> = scopes.map(BindScope::detached).collect();
    let mut parent = None;
    for scope in scopes.iter_mut().rev() {
        scope.parent = parent;
        parent = Some(&*scope);
    }
    let mut lhs = lhs.clone();
    let mut tables = tables.clone();
    if bind_and_rewrite_expr(
        &mut lhs,
        Some(&mut tables),
        parent.expect("the current scope is in the chain"),
        resolver,
    )
    .is_err()
    {
        return Ok(false);
    }
    // An alias of a subquery stays whole: the bound copy only holds its result.
    Ok(!expr_contains_subquery(&lhs) && is_stable(&lhs))
}

/// Whether every table that a subquery in `expr` reads is a plain table. A CTE, a view or a
/// virtual table can hold a call that gives another value each time, and the check for such
/// calls reads only the text of `expr`.
fn subqueries_read_only_plain_tables(
    expr: &Expr,
    resolver: &Resolver<'_>,
    ctes: Option<&CteScope<'_>>,
) -> bool {
    struct PlainTables<'r, 'a, 'c> {
        resolver: &'r Resolver<'a>,
        ctes: Option<&'c CteScope<'c>>,
        plain: bool,
    }

    impl PlainTables<'_, '_, '_> {
        /// Looks the name up as `parse_table` does: a CTE first, then a table.
        fn reads_plain_table(&self, name: &ast::QualifiedName) -> bool {
            let reads_cte = name.namespace.is_none()
                && self.ctes.is_some_and(|ctes| {
                    ctes.defines(&self.resolver.schema().ident_rules().key(name.name.as_str()))
                });
            if reads_cte {
                return false;
            }
            let Ok(namespace) = self.resolver.resolve_queried_table(name) else {
                return false;
            };
            let is_stored_table = self.resolver.with_schema(namespace.database_id, |schema| {
                matches!(
                    schema
                        .get_table(namespace.id, name.name.as_str())
                        .as_deref(),
                    Some(Table::BTree(_))
                )
            });
            // A stored table that has an overlay is read as a virtual table.
            is_stored_table
                && self
                    .resolver
                    .table_overlay(namespace, name.name.as_str())
                    .is_none()
        }
    }

    impl AstVisitor for PlainTables<'_, '_, '_> {
        fn expr(&mut self, expr: &Expr) -> Result<WalkControl> {
            if let Expr::InTable { rhs, args, .. } = expr {
                self.plain &= args.is_empty() && self.reads_plain_table(rhs);
            }
            Ok(WalkControl::Continue)
        }

        fn table(&mut self, name: &ast::QualifiedName) -> Result<()> {
            self.plain &= self.reads_plain_table(name);
            Ok(())
        }

        fn table_function(&mut self, _name: &ast::QualifiedName) -> Result<()> {
            self.plain = false;
            Ok(())
        }
    }

    let mut visitor = PlainTables {
        resolver,
        ctes,
        plain: true,
    };
    visit_expr_with_subqueries(expr, &mut visitor).is_ok() && visitor.plain
}

fn is_literal_between_bound(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::Unary(_, inner) => is_literal_between_bound(inner),
        Expr::Parenthesized(exprs) if exprs.len() == 1 => is_literal_between_bound(&exprs[0]),
        _ => false,
    }
}

/**
  Returns the earliest point at which a WHERE term can be evaluated.
  For expressions referencing tables, this is the innermost loop that contains a row for each
  table referenced in the expression.
  For expressions not referencing any tables (e.g. constants), this is before the main loop is
  opened, because they do not need any table data.
*/
pub(super) fn determine_where_to_eval_term(
    term: &WhereTerm,
    join_order: &[JoinOrderMember],
    subqueries: &[NonFromClauseSubquery],
    table_references: Option<&TableReferences>,
    resolver: &Resolver,
) -> Result<EvalAt> {
    let mut eval_at =
        determine_where_to_eval_expr(&term.expr, join_order, subqueries, table_references)?;
    // A term like `random() < 0` reads no tables but gives a different answer each time, so like
    // SQLite we run it once per row of the outermost loop instead of once before the loops.
    // A call with the wrong number of arguments fails to resolve here. Callers drop a term whose
    // placement fails, so leave that error to the normal translation of the term instead.
    let changes_per_call = expr_is_volatile(&term.expr, resolver).unwrap_or(false);
    if changes_per_call && !join_order.is_empty() {
        eval_at = eval_at.max(EvalAt::Loop(0));
    }
    // Like SQLite, an inner join's ON term is placed like a WHERE term unless the
    // query has a RIGHT or FULL JOIN, whose unmatched-row pass needs the term in the
    // right table's loop. So `u JOIN t ON abs(-9223372036854775808)` fails before
    // the loops even when t is empty, as the same term in WHERE does.
    let has_right_or_full_join =
        table_references.is_some_and(TableReferences::has_right_or_full_join);
    if let Some(origin) = term
        .origin
        .join_origin()
        .filter(|origin| origin.is_outer() || has_right_or_full_join)
    {
        // A materialized hash input can remove an inner join's right table.
        // The ON term then runs when all of its remaining tables are ready.
        if let Some(join_loop) =
            loop_index_for_table_row(origin.right_table(), join_order, table_references)
        {
            eval_at = eval_at.max(EvalAt::Loop(join_loop));
        } else if origin.is_outer() {
            // If the outer join's right table is absent, do not schedule its ON term in this plan.
            eval_at = eval_at.max(EvalAt::Loop(usize::MAX));
        }
    }
    let Some(table_references) = table_references else {
        return Ok(eval_at);
    };
    let referenced_tables = table_mask_from_expr(&term.expr, table_references, subqueries)?;

    if term.origin.join_origin().is_none() {
        // A WHERE condition that reads a table to the left of a RIGHT JOIN must
        // run in that join's row body. The unmatched scan enters the same body
        // with every table on the left set to NULL. A term that changes per call
        // must also run there, so that unmatched rows check it too.
        for (right_table_index, right_table) in table_references.joined_tables().iter().enumerate()
        {
            if !right_table
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::keeps_right_rows)
            {
                continue;
            }
            let reads_left_table = changes_per_call
                || referenced_tables
                    .iter()
                    .any(|table_index| table_index < right_table_index);
            if !reads_left_table {
                continue;
            }
            // A materialized hash input removes its join prefix from this plan.
            // When that prefix holds the RIGHT JOIN, the input's own plan already
            // added the unmatched right rows, and every row reaches this plan
            // through the probe loop. The term then runs where its tables are ready.
            if let Some(loop_index) = join_order
                .iter()
                .position(|table| table.table_id == right_table.internal_id)
            {
                eval_at = eval_at.max(EvalAt::Loop(loop_index));
            }
        }
    }

    Ok(eval_at)
}

/// A bitmask representing a set of tables in a query plan.
/// Tables are numbered by their index in [SelectPlan::joined_tables].
/// In the bitmask, the first bit is unused so that a mask with all zeros
/// can represent "no tables".
///
/// E.g. table 0 is represented by bit index 1, table 1 by bit index 2, etc.
///
/// Usage in Join Optimization
///
/// In join optimization, [TableMask] is used to:
/// - Generate subsets of tables for dynamic programming in join optimization
/// - Ensure tables are joined in valid orders (e.g., respecting LEFT JOIN order)
///
/// Usage with constraints (WHERE clause)
///
/// [TableMask] helps determine:
/// - Which tables are referenced in a constraint
/// - When a constraint can be applied as a join condition (all referenced tables must be on the left side of the table being joined)
///
/// Note that although [TableReference]s contain an internal ID as well, in join order optimization
/// the [TableMask] refers to the index of the table in the original join order, not the internal ID.
/// This is simply because we want to represent the tables as a contiguous set of bits, and the internal ID
/// might not be contiguous after e.g. subquery unnesting or other transformations.
pub(super) type TableMask = BitSet;

/// Returns a [TableMask] representing the tables referenced in the given expression.
///
/// This includes outer references from subqueries, even if the subquery plan has
/// already been consumed, by relying on the cached outer reference ids.
/// Used in the optimizer for constraint analysis.
pub(super) fn table_mask_from_expr(
    top_level_expr: &Expr,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
) -> Result<TableMask> {
    let mut mask = TableMask::default();
    walk_expr(top_level_expr, &mut |expr: &Expr| -> Result<WalkControl> {
        match expr {
            Expr::Column { table, .. } | Expr::RowId { table, .. } => {
                if let Some(table_idx) = table_references
                    .joined_tables()
                    .iter()
                    .position(|t| t.internal_id == *table)
                {
                    mask.set(table_idx)?;
                } else if table_references
                    .find_outer_query_ref_by_internal_id(*table)
                    .is_none()
                {
                    // Tables from outer query scopes are guaranteed to be 'in scope' for this query,
                    // so they don't need to be added to the table mask. However, if the table is not found
                    // in the outer scope either, then it's an invalid reference.
                    crate::bail_error!(UndefinedTable, "table not found in joined_tables");
                }
            }
            // Given something like WHERE t.a = (SELECT ...), we can only evaluate that expression
            // when all both table 't' and all outer scope tables referenced by the subquery OR its nested subqueries are in scope.
            // Hence, the tables referenced in subqueries must be added to the table mask.
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let Some(subquery) = subqueries.iter().find(|s| s.internal_id == *subquery_id)
                else {
                    crate::bail_parse_error!("subquery not found");
                };
                match &subquery.state {
                    SubqueryState::Unevaluated { plan } => {
                        for_each_outer_read_id(plan.as_ref().unwrap(), &mut |outer_ref_id| {
                            if let Some(table_idx) = table_references
                                .joined_tables()
                                .iter()
                                .position(|t| t.internal_id == outer_ref_id)
                            {
                                mask.set(table_idx)?;
                            }
                            Ok(())
                        })?;
                    }
                    SubqueryState::Evaluated { outer_ref_ids, .. } => {
                        // Now hash-join plans can now translate some correlated subqueries early, we
                        // still revisit those predicates even though the plan has already been consumed.
                        // Without this cache we'd panic or lose the knowledge that an outer table was required.
                        //
                        // Example: `SELECT t.a FROM t WHERE t.a = (SELECT MAX(x.a) FROM x WHERE x.b = t.b)`.
                        // The outer expression `x.b = t.b` is visited after the subquery is translated,
                        // so we need cached `outer_ref_ids` to realize that `t` must already be in scope.
                        for outer_ref_id in outer_ref_ids {
                            if let Some(table_idx) = table_references
                                .joined_tables()
                                .iter()
                                .position(|t| t.internal_id == *outer_ref_id)
                            {
                                mask.set(table_idx)?;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;

    Ok(mask)
}

/// Calls `f` with the id of each table of the enclosing queries that `plan`
/// and the subqueries in it read. A subquery that is bound but whose query is
/// not planned yet has not planned its own subqueries, so their reads are not
/// in the outer tables of `plan` yet. The ORDER BY of a query looks at its
/// subqueries before the query is planned.
fn for_each_outer_read_id(
    plan: &crate::translate::plan::Plan,
    f: &mut dyn FnMut(TableInternalId) -> Result<()>,
) -> Result<()> {
    use crate::translate::plan::Plan;
    for id in plan.used_outer_query_ref_ids() {
        f(id)?;
    }
    let arms: Vec<&crate::translate::plan::SelectPlan> = match plan {
        Plan::Select(select) => vec![select],
        Plan::CompoundSelect {
            left, right_most, ..
        } => left
            .iter()
            .map(|(arm, _)| arm)
            .chain(std::iter::once(&**right_most))
            .collect(),
        Plan::RecursiveCte(cte) => {
            for_each_outer_read_id(&cte.initial_query, f)?;
            return for_each_outer_read_id(&cte.recursive_query, f);
        }
        Plan::Delete(_) | Plan::Update(_) => vec![],
    };
    for arm in arms {
        for subquery in &arm.non_from_clause_subqueries {
            if let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state {
                for_each_outer_read_id(plan, f)?;
            }
        }
        for table in arm.table_references.joined_tables() {
            if let crate::schema::Table::FromClauseSubquery(subquery) = &table.table {
                for_each_outer_read_id(&subquery.plan, f)?;
            }
        }
    }
    Ok(())
}

pub(super) fn expr_reads_an_outer_query(
    top_level_expr: &Expr,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
) -> Result<bool> {
    let is_outer_query_table = |table_id: &TableInternalId| {
        table_references
            .find_outer_query_ref_by_internal_id(*table_id)
            .is_some()
    };
    let mut reads_an_outer_query = false;
    walk_expr(top_level_expr, &mut |expr: &Expr| -> Result<WalkControl> {
        match expr {
            Expr::Column { table, .. } | Expr::RowId { table, .. } => {
                reads_an_outer_query |= is_outer_query_table(table);
            }
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let Some(subquery) = subqueries.iter().find(|s| s.internal_id == *subquery_id)
                else {
                    crate::bail_parse_error!("subquery not found");
                };
                reads_an_outer_query |= match &subquery.state {
                    SubqueryState::Unevaluated { plan } => plan.as_ref().is_some_and(|plan| {
                        plan.used_outer_query_ref_ids()
                            .iter()
                            .any(is_outer_query_table)
                    }),
                    SubqueryState::Evaluated { outer_ref_ids, .. } => {
                        outer_ref_ids.iter().any(is_outer_query_table)
                    }
                };
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(reads_an_outer_query)
}

/// Determines the earliest loop where an expression can be safely evaluated.
///
/// When a referenced table is not found in `join_order`, we check if it's a hash-join
/// build table and map the condition to the probe loop where its rows are produced.
/// Subquery references are also respected, even after their plans are consumed.
fn determine_where_to_eval_expr(
    top_level_expr: &Expr,
    join_order: &[JoinOrderMember],
    subqueries: &[NonFromClauseSubquery],
    table_references: Option<&TableReferences>,
) -> Result<EvalAt> {
    // If the expression references no tables, it can be evaluated before any table loops are opened.
    let mut eval_at: EvalAt = EvalAt::BeforeLoop;
    walk_expr(top_level_expr, &mut |expr: &Expr| -> Result<WalkControl> {
        match expr {
            Expr::Column { table, .. } | Expr::RowId { table, .. } => {
                let Some(join_idx) = loop_index_for_table_row(*table, join_order, table_references)
                else {
                    // Must be an outer query reference; in that case, the table is already in scope.
                    return Ok(WalkControl::Continue);
                };
                eval_at = eval_at.max(EvalAt::Loop(join_idx));
            }
            // Given something like WHERE t.a = (SELECT ...), we can only evaluate that expression
            // when all both table 't' and all outer scope tables referenced by the subquery OR its nested subqueries are in scope.
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let Some(subquery) = subqueries.iter().find(|s| s.internal_id == *subquery_id)
                else {
                    crate::bail_parse_error!("subquery not found");
                };
                match &subquery.state {
                    SubqueryState::Evaluated { evaluated_at, .. } => {
                        eval_at = eval_at.max(*evaluated_at);
                    }
                    SubqueryState::Unevaluated { .. } => {
                        eval_at = eval_at.max(subquery.get_eval_at(join_order, table_references)?);
                        return Ok(WalkControl::Continue);
                    }
                }
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;

    Ok(eval_at)
}

/// Find the loop that makes a table row available.
///
/// A hash-build table has no loop. Its row becomes available when the probe reads the hash payload.
fn loop_index_for_table_row(
    table_id: TableInternalId,
    join_order: &[JoinOrderMember],
    table_references: Option<&TableReferences>,
) -> Option<usize> {
    join_order
        .iter()
        .position(|table| table.table_id == table_id)
        .or_else(|| {
            let tables = table_references?;
            join_order.iter().position(|member| {
                let probe_table = &tables.joined_tables()[member.original_idx];
                let Operation::HashJoin(hash_join) = &probe_table.op else {
                    return false;
                };
                tables.joined_tables()[hash_join.build_table_idx].internal_id == table_id
            })
        })
}

/// Binds the table-function arguments and adds them to `out_where_clause`.
/// `scope` is the scope of a WHERE term of the query.
pub(super) fn append_vtab_predicates_to_where_clause(
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    scope: &BindScope,
    out_where_clause: &mut Vec<WhereTerm>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    for mut expr in vtab_predicates.drain(..) {
        let table_function = vtab_predicate_table_id(&expr)
            .expect("a table-function argument must constrain its hidden column");
        let argument_scope = BindScope {
            completion: crate::translate::expr::FinishMode::Place(
                crate::dialect::ExprClauseKind::FromFunction,
            ),
            ..*scope
        };
        bind_names_and_subqueries(
            &mut expr,
            Some(table_references),
            &argument_scope,
            resolver,
            binder,
            connection,
        )?;

        // SQLite treats a table-function argument as an ON term for that table.
        // This keeps the term with the table when a later RIGHT JOIN adds NULL rows.
        let table_reference = table_references
            .find_joined_table_by_internal_id(table_function)
            .expect("a table-function argument must have a table reference");
        let join = JoinOrigin::new(
            table_function,
            table_reference
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::is_outer),
        );
        out_where_clause.push(WhereTerm {
            expr,
            origin: WhereTermOrigin::TableFunction(join),
            consumed: false,
        });
    }
    Ok(())
}

/// Get the source table from `hidden_column = +(argument)`.
fn vtab_predicate_table_id(expr: &Expr) -> Option<TableInternalId> {
    match expr {
        Expr::Binary(lhs, ast::Operator::Equals, rhs)
            if matches!(rhs.as_ref(), Expr::Unary(ast::UnaryOperator::Positive, _)) =>
        {
            match lhs.as_ref() {
                Expr::Column {
                    table,
                    database: _database,
                    column: _column,
                    is_rowid_alias: _is_rowid_alias,
                } => Some(*table),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Splits `predicate` at its top-level ANDs and adds the parts to
/// `out_predicates`. The parts are moved out of `predicate`, not copied.
pub(super) fn break_predicate_at_and_boundaries<T: From<Expr>>(
    predicate: Expr,
    out_predicates: &mut Vec<T>,
) {
    // A part can be large, for example a WhereTerm is 160 bytes, and the
    // first push to a Vec makes room for 4 parts, also for one part. Thus a
    // split into an empty list first makes room for its parts only.
    if out_predicates.capacity() == 0 {
        out_predicates.reserve_exact(count_and_parts(&predicate));
    }
    push_and_parts(predicate, out_predicates);
}

/// The number of parts that [push_and_parts] makes of `predicate`.
fn count_and_parts(predicate: &Expr) -> usize {
    match predicate {
        Expr::Binary(left, ast::Operator::And, right) => {
            count_and_parts(left) + count_and_parts(right)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => count_and_parts(&exprs[0]),
        _ => 1,
    }
}

fn push_and_parts<T: From<Expr>>(predicate: Expr, out_predicates: &mut Vec<T>) {
    match predicate {
        Expr::Binary(left, ast::Operator::And, right) => {
            push_and_parts(*left, out_predicates);
            push_and_parts(*right, out_predicates);
        }
        // Unwrap single-element parenthesized expressions recursively: ((expr)) -> expr.
        // This is semantically equivalent since single-element Parenthesized is purely
        // syntactic grouping. Multi-element Parenthesized (row values like (x, y)) are
        // left as-is.
        Expr::Parenthesized(mut exprs) if exprs.len() == 1 => {
            let inner = exprs.pop().expect("one expression in the parentheses");
            push_and_parts(*inner, out_predicates);
        }
        predicate => {
            out_predicates.push(predicate.into());
        }
    }
}

pub(super) fn parse_row_id<F>(
    dialect: &dyn crate::Dialect,
    column_name: &str,
    table_id: TableInternalId,
    fn_check: F,
) -> Result<Option<Expr>>
where
    F: FnOnce() -> bool,
{
    if names_row_id(dialect, column_name) {
        if fn_check() {
            crate::bail_parse_error!("ROWID is ambiguous");
        }

        return Ok(Some(Expr::RowId {
            database: None, // TODO: support different databases
            table: table_id,
        }));
    }
    Ok(None)
}

/// Whether `name` reads the rowid of a table that has no column with that name.
pub(super) fn names_row_id(dialect: &dyn crate::Dialect, name: &str) -> bool {
    dialect
        .facts()
        .names
        .row_id_names
        .iter()
        .any(|row_id_name| row_id_name.eq_ignore_ascii_case(name))
}

#[allow(clippy::type_complexity)]
#[turso_macros::trace_stack]
/// Binds the LIMIT and OFFSET of a query. `tables` are the query's FROM tables and the
/// enclosing tables it can read.
pub(super) fn parse_limit(
    mut limit: Limit,
    tables: (&[JoinedTable], &[OuterQueryReference]),
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<(Option<Box<Expr>>, Option<Box<Expr>>)> {
    let query_scope = scope;
    // Like SQLite, LIMIT and OFFSET cannot name any column or alias. A
    // subquery in them can read the CTEs of the query.
    let scope = BindScope {
        clause: SubqueryOrigin::SelectLimitOffset,
        query: scope.query,
        ..scope.root()
    };
    let clauses = [(&mut limit.expr, "LIMIT")]
        .into_iter()
        .chain(limit.offset.as_mut().map(|offset| (offset, "OFFSET")));
    let mut failed = Vec::new();
    for (expr, clause) in clauses {
        let scope = BindScope {
            completion: crate::translate::expr::FinishMode::Place(
                crate::dialect::ExprClauseKind::LimitOffset { clause },
            ),
            ..scope
        };
        // A failed bind can leave the expression half bound, so the check below binds a
        // copy as written.
        let written = expr.clone();
        if let Err(error) =
            bind_names_and_subqueries(expr, None, &scope, resolver, binder, connection)
        {
            failed.push((clause, scope, written, error));
        }
    }
    if !failed.is_empty() {
        let clauses: Vec<&str> = failed.iter().map(|(clause, ..)| *clause).collect();
        resolver
            .catalog
            .dialect
            .checks()
            .check_row_count_column(&clauses, &mut |i| {
                let (_, scope, written, error) = &failed[i];
                row_count_column(
                    written,
                    error,
                    tables,
                    scope,
                    query_scope,
                    resolver,
                    binder,
                    connection,
                )
            })?;
    }
    if let Some((_, _, _, error)) = failed.into_iter().next() {
        return Err(error);
    }
    Ok((Some(limit.expr), limit.offset))
}

/// Binds a copy of a LIMIT or OFFSET with the query's tables and the enclosing tables, also
/// in its subqueries, and returns which query owns the columns it names. A column of the
/// query comes before a column of an enclosing query. It returns `error`, the error of the
/// bind without tables, when the copy names no column. Example:
/// PostgreSQL fails `SELECT a FROM t LIMIT a` with 42P10.
#[expect(clippy::too_many_arguments)]
fn row_count_column(
    written: &Expr,
    error: &crate::LimboError,
    (joined_tables, outer_query_refs): (&[JoinedTable], &[OuterQueryReference]),
    scope: &BindScope,
    query_scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<crate::dialect::RowCountColumn> {
    let query = crate::translate::expr::QueryBindContext::default();
    // A subquery in a WHERE clause can name the tables of its query and of the enclosing
    // queries, so the copy is bound as if it were in WHERE.
    let scope = BindScope {
        query: Some(&query),
        parent: query_scope.parent,
        ..scope.in_clause(SubqueryOrigin::SelectWhere)
    };
    let mut tables = TableReferences::new(joined_tables.to_vec(), outer_query_refs.to_vec());
    let mut bound = written.clone();
    bind_names_and_subqueries(
        &mut bound,
        Some(&mut tables),
        &scope,
        resolver,
        binder,
        connection,
    )?;
    let (mut of_query, mut of_enclosing_query) = (false, false);
    let mut read = |table: &TableInternalId| {
        if joined_tables.iter().any(|t| t.internal_id == *table) {
            of_query = true;
        } else if outer_query_refs.iter().any(|t| t.internal_id == *table) {
            of_enclosing_query = true;
        }
    };
    let subqueries = query.subqueries.borrow();
    walk_expr(&bound, &mut |expr: &Expr| -> Result<WalkControl> {
        match expr {
            Expr::Column {
                database: _database,
                table,
                column: _column,
                is_rowid_alias: _is_rowid_alias,
            } => read(table),
            // The row of a table reads its row id. A dialect that has a name for a row id does
            // not ask for the columns.
            Expr::RowId {
                database: _database,
                table,
            } => read(table),
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let subquery = subqueries
                    .iter()
                    .find(|subquery| subquery.internal_id == *subquery_id)
                    .expect("the bind of the copy adds each of its subqueries");
                let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
                    unreachable!("a bound subquery keeps its plan until it is emitted");
                };
                crate::translate::expr::for_each_outer_read(plan, &mut |outer_ref| {
                    read(&outer_ref.internal_id);
                    Ok(())
                })?;
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    if of_query {
        return Ok(crate::dialect::RowCountColumn::OfQuery);
    }
    if of_enclosing_query {
        return Ok(crate::dialect::RowCountColumn::OfEnclosingQuery);
    }
    Err(error.clone())
}
