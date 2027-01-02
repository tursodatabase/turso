// Translated from PostgreSQL 18.4, src/backend/parser/parse_collate.c. See licenses/postgres-license.md.

//! Port of parse_collate.c: the collation of each node of a typed expression.
//!
//! Runs after the whole expression is typed. A node's collation comes from its children,
//! and an explicit COLLATE wins over a column's collation.

use turso_ast::{CoercionForm, CollationId, Expr, Operator, Typed, UnaryOperator};
use turso_pg_parser::errcodes;

use crate::functions::error::Report;
use crate::functions::pg_locale::DEFAULT_COLLATION_OID;
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::namespace::get_collation_name;
use crate::typing::nodes::{self, apply_relabel_type, as_typed, sublink_column};
use crate::typing::oids::*;
use crate::typing::typer::{ParseState, TyperState};
use turso_core::{LimboError, Result};

/// Port of `CollateStrength`. Ordered as in PostgreSQL: a stronger state wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CollateStrength {
    None,
    /// From a column or from the type.
    Implicit,
    /// Two different implicit collations meet. Example: `a || b` for a text column `a` with
    /// collation "C" and `b` with "POSIX".
    Conflict,
    /// From a COLLATE clause.
    Explicit,
}

/// The collation state of one node's children (`assign_collations_context`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CollationState {
    collation: Oid,
    strength: CollateStrength,
    /// The second collation of a conflict, for the error.
    collation2: Oid,
}

impl CollationState {
    pub(super) fn new() -> Self {
        Self {
            collation: INVALID_OID,
            strength: CollateStrength::None,
            collation2: INVALID_OID,
        }
    }

    /// The collation, or 0 on a conflict.
    fn collation_or_none(&self) -> Oid {
        if self.strength == CollateStrength::Conflict {
            INVALID_OID
        } else {
            self.collation
        }
    }

    /// Port of `merge_collation_state`.
    fn merge(
        &mut self,
        typer: &TyperState,
        collation: Oid,
        strength: CollateStrength,
        collation2: Oid,
    ) -> Result<()> {
        if strength > self.strength {
            self.collation = collation;
            self.strength = strength;
            if strength == CollateStrength::Conflict {
                self.collation2 = collation2;
            }
        } else if strength == self.strength {
            match strength {
                CollateStrength::None | CollateStrength::Conflict => {}
                CollateStrength::Implicit => {
                    if collation != self.collation {
                        if self.collation == DEFAULT_COLLATION_OID {
                            self.collation = collation;
                        } else if collation != DEFAULT_COLLATION_OID {
                            // A conflict is an error only when something needs the collation.
                            self.strength = CollateStrength::Conflict;
                            self.collation2 = collation;
                        }
                    }
                }
                CollateStrength::Explicit => {
                    if collation != self.collation {
                        return Err(Report::new(
                            errcodes::ERRCODE_COLLATION_MISMATCH,
                            format!(
                                "collation mismatch between explicit collations \"{}\" and \"{}\"",
                                get_collation_name(&*typer.catalog, self.collation),
                                get_collation_name(&*typer.catalog, collation)
                            ),
                        )
                        .into());
                    }
                }
            }
        }
        Ok(())
    }

    fn implicit_mismatch(&self, typer: &TyperState) -> LimboError {
        Report::new(
            errcodes::ERRCODE_COLLATION_MISMATCH,
            format!(
                "collation mismatch between implicit collations \"{}\" and \"{}\"",
                get_collation_name(&*typer.catalog, self.collation),
                get_collation_name(&*typer.catalog, self.collation2)
            ),
        )
        .hint(
            "You can choose the collation by applying the COLLATE clause to one or both expressions.",
        ).into()
    }

    /// Returns the collation, as the end of `select_common_collation` does. On a conflict it
    /// returns 0 with `none_ok`, and fails otherwise.
    pub(super) fn common_collation(&self, typer: &TyperState, none_ok: bool) -> Result<Oid> {
        if self.strength == CollateStrength::Conflict {
            if none_ok {
                return Ok(INVALID_OID);
            }
            return Err(self.implicit_mismatch(typer));
        }
        Ok(self.collation)
    }

    fn is_conflict(&self) -> bool {
        self.strength == CollateStrength::Conflict
    }
}

impl ParseState<'_> {
    /// Port of `assign_expr_collations`.
    pub(super) fn assign_expr_collations(&self, expr: &mut Expr) -> Result<()> {
        let mut context = CollationState::new();
        self.assign_collations_walker(expr, &mut context)
    }

    /// `assign_expr_collations` for a sort or group key, where a collation conflict is an error.
    /// Example: `ORDER BY a || b` fails when `a` and `b` have different implicit collations.
    pub(super) fn assign_sort_key_collations(&self, expr: &mut Expr) -> Result<()> {
        let mut context = CollationState::new();
        self.assign_collations_walker(expr, &mut context)?;
        if context.is_conflict() {
            return Err(context.implicit_mismatch(self));
        }
        Ok(())
    }

    /// Assigns the collations in `expr` and merges its collation into `context`.
    /// [CollationState::common_collation] returns the result.
    pub(super) fn merge_expr_collation(
        &self,
        expr: &mut Expr,
        context: &mut CollationState,
    ) -> Result<()> {
        self.assign_collations_walker(expr, context)
    }

    /// Port of `assign_collations_walker`.
    fn assign_collations_walker(
        &self,
        node: &mut Expr,
        context: &mut CollationState,
    ) -> Result<()> {
        let mut loccontext = CollationState::new();
        let collation;
        let strength;

        if let Expr::Typed(typed) = node {
            match &mut **typed {
                Typed::Collate {
                    arg,
                    collation: coll_oid,
                    ..
                } => {
                    self.assign_collations_walker(arg, &mut loccontext)?;
                    assert!(
                        oid_is_valid(coll_oid.0),
                        "a COLLATE clause names a collation"
                    );
                    return context.merge(
                        self,
                        coll_oid.0,
                        CollateStrength::Explicit,
                        loccontext.collation2,
                    );
                }
                Typed::Row { args, .. } | Typed::WholeRow { fields: args, .. } => {
                    // A row has no collation, and its fields do not affect the node around it.
                    for arg in args {
                        self.assign_expr_collations(arg)?;
                    }
                    return Ok(());
                }
                Typed::RowCompare {
                    left,
                    right,
                    input_collations,
                    ..
                } => {
                    // Each pair gets the common collation of its two fields, or none when two
                    // implicit collations conflict. The boolean result has no collation.
                    input_collations.clear();
                    for (left, right) in left.iter_mut().zip(right.iter_mut()) {
                        let mut pair = CollationState::new();
                        self.merge_expr_collation(left, &mut pair)?;
                        self.merge_expr_collation(right, &mut pair)?;
                        input_collations.push(CollationId(pair.common_collation(self, true)?));
                    }
                    return Ok(());
                }
                Typed::InlinableCall { call, body } => {
                    // The call sets the collation. The body replaces the call at plan time,
                    // so it needs its own collations too. PostgreSQL assigns them when it
                    // parses the body to inline it, with the call's input collation on `$n`.
                    self.assign_collations_walker(call, context)?;
                    let input_collation = match as_typed(call) {
                        Some(
                            Typed::Func {
                                input_collation, ..
                            }
                            | Typed::Op {
                                input_collation, ..
                            },
                        ) => input_collation.0,
                        _ => unreachable!(
                            "the call of an inlinable call is a function or an operator"
                        ),
                    };
                    self.set_parameter_collations(body, input_collation)?;
                    return self.assign_expr_collations(body);
                }
                _ => {}
            }
        }
        let is_leaf = matches!(node, Expr::Column { .. } | Expr::RowId { .. })
            || matches!(
                as_typed(node),
                Some(
                    Typed::Const { .. }
                        | Typed::Param { .. }
                        | Typed::CaseTest { .. }
                        | Typed::CoerceToDomainValue { .. }
                )
            );
        if is_leaf {
            collation = self.expr_collation(node)?;
            strength = if oid_is_valid(collation) {
                CollateStrength::Implicit
            } else {
                CollateStrength::None
            };
            return context.merge(self, collation, strength, loccontext.collation2);
        }

        match node {
            Expr::Binary(left, Operator::And | Operator::Or, right) => {
                self.assign_collations_walker(left, &mut loccontext)?;
                self.assign_collations_walker(right, &mut loccontext)?;
            }
            Expr::Unary(UnaryOperator::Not, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) => {
                self.assign_collations_walker(arg, &mut loccontext)?;
            }
            Expr::SubqueryResult {
                subquery_id,
                lhs,
                query_type,
                ..
            } => {
                // The IN comparison returns a boolean, so its left side sets no collation.
                if let Some(lhs) = lhs {
                    self.assign_expr_collations(lhs)?;
                }
                // A subquery has the collation of the column it reads, as implicit.
                if let Some(column) = sublink_column(self.cx, *subquery_id, query_type) {
                    loccontext.merge(
                        self,
                        column.collation.0,
                        CollateStrength::Implicit,
                        INVALID_OID,
                    )?;
                }
            }
            Expr::Typed(typed) => match &mut **typed {
                Typed::Aggregate {
                    function,
                    distinct,
                    args,
                    order_by,
                    within_group,
                    filter,
                    ..
                } => {
                    let aggkind = if *within_group {
                        self.catalog
                            .aggregate(function.0)
                            .ok_or_else(|| {
                                Report::internal(format!(
                                    "cache lookup failed for aggregate {}",
                                    function.0
                                ))
                            })?
                            .aggkind
                    } else {
                        AGGKIND_NORMAL
                    };
                    let mut sort_keys: Vec<&mut Expr> =
                        order_by.iter_mut().map(|term| &mut *term.expr).collect();
                    match aggkind {
                        AGGKIND_NORMAL => self.assign_aggregate_collations(
                            *distinct,
                            args,
                            &mut sort_keys,
                            &mut loccontext,
                        )?,
                        AGGKIND_ORDERED_SET => self.assign_ordered_set_collations(
                            function.0,
                            args,
                            &mut sort_keys,
                            &mut loccontext,
                        )?,
                        AGGKIND_HYPOTHETICAL => self.assign_hypothetical_collations(
                            function.0,
                            args,
                            &mut sort_keys,
                            &mut loccontext,
                        )?,
                        other => unreachable!("pg_aggregate has no aggkind {other}"),
                    }
                    if let Some(filter) = filter {
                        self.assign_expr_collations(filter)?;
                    }
                }
                Typed::WindowFunc { args, filter, .. } => {
                    // FILTER has its own collation, as for a normal aggregate.
                    for arg in args {
                        self.assign_collations_walker(arg, &mut loccontext)?;
                    }
                    if let Some(filter) = filter {
                        self.assign_expr_collations(filter)?;
                    }
                }
                Typed::SubscriptingRef {
                    container,
                    upper,
                    lower,
                    ..
                } => {
                    // Only the container sets the collation, not the subscripts.
                    for bound in upper.iter_mut().chain(lower.iter_mut()).flatten() {
                        self.assign_expr_collations(bound)?;
                    }
                    self.assign_collations_walker(container, &mut loccontext)?;
                }
                Typed::Case { whens, default, .. } => {
                    // The CASE test value got its collation when the CASE was typed.
                    for (condition, result) in whens {
                        self.assign_collations_walker(condition, &mut loccontext)?;
                        self.assign_collations_walker(result, &mut loccontext)?;
                    }
                    if let Some(default) = default {
                        self.assign_collations_walker(default, &mut loccontext)?;
                    }
                }
                other => {
                    other.for_each_child_mut(&mut |child| {
                        self.assign_collations_walker(child, &mut loccontext)
                    })?;
                }
            },
            other => return Err(nodes::unrecognized(other)),
        }

        let typcollation = self.get_typcollation(self.expr_type(node)?);
        // The T_CoerceToDomain case: a domain whose collation is not the default one gives its
        // values that collation, whatever collation the input has.
        let ignores_input = matches!(as_typed(node), Some(Typed::CoerceToDomain { .. }))
            && typcollation != DEFAULT_COLLATION_OID;
        if oid_is_valid(typcollation) {
            if loccontext.strength > CollateStrength::None && !ignores_input {
                collation = loccontext.collation;
                strength = loccontext.strength;
            } else {
                collation = typcollation;
                strength = CollateStrength::Implicit;
            }
        } else {
            collation = INVALID_OID;
            strength = CollateStrength::None;
        }
        // A conflict is no error here. A function that needs the collation fails at run time:
        // `a < b` with conflicting collations fails only when it compares a row.
        let result_collation = if strength == CollateStrength::Conflict {
            INVALID_OID
        } else {
            collation
        };
        set_collations(node, result_collation, loccontext.collation_or_none());

        context.merge(self, collation, strength, loccontext.collation2)
    }

    /// Gives each `$n` of an SQL function's `body` its collation, as `sql_fn_make_param` does:
    /// the collation of its type, or `input_collation`, the call's, when both are valid.
    /// Example: in `f(name COLLATE "C")`, a text `$1` of the body has the collation "C".
    fn set_parameter_collations(&self, body: &mut Expr, input_collation: Oid) -> Result<()> {
        if let Expr::Typed(node) = body {
            if let Typed::Param { ty, collation, .. } = &mut **node {
                let type_collation = self.get_typcollation(ty.id.0);
                *collation = CollationId(
                    if oid_is_valid(input_collation) && oid_is_valid(type_collation) {
                        input_collation
                    } else {
                        type_collation
                    },
                );
                return Ok(());
            }
        }
        nodes::for_each_child_mut(body, &mut |child| {
            self.set_parameter_collations(child, input_collation)
        })
    }

    /// Port of `assign_aggregate_collations`.
    fn assign_aggregate_collations(
        &self,
        distinct: bool,
        args: &mut [Expr],
        sort_keys: &mut [&mut Expr],
        loccontext: &mut CollationState,
    ) -> Result<()> {
        for arg in args {
            // An argument that the aggregate sorts or compares needs one collation.
            let sorted = distinct || sort_keys.iter().any(|key| **key == *arg);
            let mut entry = CollationState::new();
            self.assign_collations_walker(arg, &mut entry)?;
            if sorted && entry.is_conflict() {
                return Err(entry.implicit_mismatch(self));
            }
            loccontext.merge(self, entry.collation, entry.strength, entry.collation2)?;
        }
        for key in sort_keys {
            self.assign_sort_key_collations(key)?;
        }
        Ok(())
    }

    /// Port of `assign_ordered_set_collations`.
    fn assign_ordered_set_collations(
        &self,
        aggfnoid: Oid,
        direct_args: &mut [Expr],
        sort_keys: &mut [&mut Expr],
        loccontext: &mut CollationState,
    ) -> Result<()> {
        let merge_sort_collations =
            sort_keys.len() == 1 && self.get_func_variadictype(aggfnoid)? == INVALID_OID;
        let mut list = CollationState::new();
        for arg in direct_args {
            self.assign_collations_walker(arg, &mut list)?;
        }
        loccontext.merge(self, list.collation, list.strength, list.collation2)?;
        for key in sort_keys {
            let mut entry = CollationState::new();
            self.assign_collations_walker(key, &mut entry)?;
            if entry.is_conflict() {
                return Err(entry.implicit_mismatch(self));
            }
            if merge_sort_collations {
                loccontext.merge(self, entry.collation, entry.strength, entry.collation2)?;
            }
        }
        Ok(())
    }

    /// Port of `assign_hypothetical_collations`.
    fn assign_hypothetical_collations(
        &self,
        aggfnoid: Oid,
        direct_args: &mut [Expr],
        sort_keys: &mut [&mut Expr],
        loccontext: &mut CollationState,
    ) -> Result<()> {
        let merge_sort_collations =
            sort_keys.len() == 1 && self.get_func_variadictype(aggfnoid)? == INVALID_OID;
        let extra_args = direct_args
            .len()
            .checked_sub(sort_keys.len())
            .expect("the function choice gives a hypothetical-set aggregate enough arguments");
        let (extra, hypothetical) = direct_args.split_at_mut(extra_args);
        for arg in extra {
            self.assign_collations_walker(arg, loccontext)?;
        }
        for (h_arg, s_arg) in hypothetical.iter_mut().zip(sort_keys.iter_mut()) {
            let mut paircontext = CollationState::new();
            self.assign_collations_walker(h_arg, &mut paircontext)?;
            self.assign_collations_walker(s_arg, &mut paircontext)?;
            if paircontext.is_conflict() {
                return Err(paircontext.implicit_mismatch(self));
            }
            // The sort uses the key's collation, so the key must show the pair's collation.
            if oid_is_valid(paircontext.collation)
                && paircontext.collation != self.expr_collation(s_arg)?
            {
                let (rtype, rtypmod) = (self.expr_type(s_arg)?, self.expr_typmod(s_arg)?);
                let arg = std::mem::take(&mut **s_arg);
                **s_arg = apply_relabel_type(
                    self.cx,
                    arg,
                    rtype,
                    rtypmod,
                    paircontext.collation,
                    CoercionForm::ImplicitCast,
                )?;
            }
            if merge_sort_collations {
                loccontext.merge(
                    self,
                    paircontext.collation,
                    paircontext.strength,
                    paircontext.collation2,
                )?;
            }
        }
        Ok(())
    }
}

/// `exprSetCollation` and `exprSetInputCollation` for the general case of the walker.
fn set_collations(node: &mut Expr, result_collation: Oid, input: Oid) {
    let Expr::Typed(typed) = node else {
        return;
    };
    let (result_collation, input) = (CollationId(result_collation), CollationId(input));
    match &mut **typed {
        Typed::Func {
            collation,
            input_collation,
            ..
        }
        | Typed::Op {
            collation,
            input_collation,
            ..
        }
        | Typed::NullIf {
            collation,
            input_collation,
            ..
        }
        | Typed::MinMax {
            collation,
            input_collation,
            ..
        }
        | Typed::Aggregate {
            collation,
            input_collation,
            ..
        }
        | Typed::WindowFunc {
            collation,
            input_collation,
            ..
        } => {
            *collation = result_collation;
            *input_collation = input;
        }
        Typed::DistinctFrom {
            input_collation, ..
        }
        | Typed::ScalarArrayOp {
            input_collation, ..
        } => *input_collation = input,
        Typed::Relabel { collation, .. }
        | Typed::CoerceViaIo { collation, .. }
        | Typed::ArrayCoerce { collation, .. }
        | Typed::Case { collation, .. }
        | Typed::Array { collation, .. }
        | Typed::SubscriptingRef { collation, .. }
        | Typed::ArraySubLink { collation, .. }
        | Typed::CoerceToDomain { collation, .. }
        | Typed::Coalesce { collation, .. } => *collation = result_collation,
        Typed::Const { .. }
        | Typed::Param { .. }
        | Typed::ExecParam { .. }
        | Typed::Collate { .. }
        | Typed::CaseTest { .. }
        | Typed::CoerceToDomainValue { .. }
        | Typed::Row { .. }
        | Typed::WholeRow { .. }
        | Typed::BooleanTest { .. }
        | Typed::RowNullTest { .. }
        | Typed::SqlValueFunction { .. }
        | Typed::InlinableCall { .. } => {}
        Typed::RowCompare { .. } => {
            unreachable!("assign_collations_walker gives a row comparison its collations")
        }
    }
}
