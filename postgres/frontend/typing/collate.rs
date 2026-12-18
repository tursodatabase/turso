// Translated from PostgreSQL 18.4, src/backend/parser/parse_collate.c. See licenses/postgres-license.md.

//! The collation of each node of a typed expression (`parse_collate.c`).
//!
//! PostgreSQL assigns collations after it typed the whole expression: the
//! collation of a node comes from the collations of its children, and an
//! explicit COLLATE wins over the collation of a column.

use turso_ast::{CoercionForm, CollationId, Expr, Operator, SubqueryType, Typed, UnaryOperator};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::error::{Error, Result};
use crate::typing::namespace::get_collation_name;
use crate::typing::nodes::{self, apply_relabel_type, as_typed};
use crate::typing::oids::*;
use crate::typing::typer::{Parse, Typer};

/// How strongly an expression holds its collation (`CollateStrength`). The
/// order is the order of PostgreSQL's values: a stronger state wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CollateStrength {
    /// The expression has no collation.
    None,
    /// The collation comes from a column or from the type.
    Implicit,
    /// Two different implicit collations met.
    Conflict,
    /// The collation comes from a COLLATE clause.
    Explicit,
}

/// The collation state of the children of one node
/// (`assign_collations_context`).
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

    /// The collation of the state when it is no conflict, else 0.
    fn collation_or_none(&self) -> Oid {
        if self.strength == CollateStrength::Conflict {
            INVALID_OID
        } else {
            self.collation
        }
    }

    /// `merge_collation_state`: merges the state of one child into `self`.
    fn merge(
        &mut self,
        typer: &Typer,
        collation: Oid,
        strength: CollateStrength,
        collation2: Oid,
    ) -> Result<()> {
        if strength > self.strength {
            // The child is stronger, so its collation wins.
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
                        // The default collation gives way to any other.
                        if self.collation == DEFAULT_COLLATION_OID {
                            self.collation = collation;
                        } else if collation != DEFAULT_COLLATION_OID {
                            // The conflict is an error only when something
                            // needs the collation.
                            self.strength = CollateStrength::Conflict;
                            self.collation2 = collation;
                        }
                    }
                }
                CollateStrength::Explicit => {
                    if collation != self.collation {
                        return Err(Error::new(
                            errcodes::ERRCODE_COLLATION_MISMATCH,
                            format!(
                                "collation mismatch between explicit collations \"{}\" and \"{}\"",
                                get_collation_name(&*typer.catalog, self.collation),
                                get_collation_name(&*typer.catalog, collation)
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// The error of two implicit collations in a place that needs one
    /// collation.
    fn implicit_mismatch(&self, typer: &Typer) -> Error {
        Error::new(
            errcodes::ERRCODE_COLLATION_MISMATCH,
            format!(
                "collation mismatch between implicit collations \"{}\" and \"{}\"",
                get_collation_name(&*typer.catalog, self.collation),
                get_collation_name(&*typer.catalog, self.collation2)
            ),
        )
        .with_hint(
            "You can choose the collation by applying the COLLATE clause to one or both expressions.",
        )
    }

    /// The end of `select_common_collation`: the collation that the
    /// expressions merged into the state share. With `none_ok`, a conflict
    /// gives no collation, else it is an error.
    pub(super) fn common_collation(&self, typer: &Typer, none_ok: bool) -> Result<Oid> {
        if self.strength == CollateStrength::Conflict {
            if none_ok {
                return Ok(INVALID_OID);
            }
            return Err(self.implicit_mismatch(typer));
        }
        Ok(self.collation)
    }

    /// Whether two different implicit collations met.
    fn is_conflict(&self) -> bool {
        self.strength == CollateStrength::Conflict
    }
}

impl Parse<'_> {
    /// `assign_expr_collations`: gives each node of `expr` its collation.
    pub(super) fn assign_expr_collations(&self, expr: &mut Expr) -> Result<()> {
        let mut context = CollationState::new();
        self.assign_collations_walker(expr, &mut context)
    }

    /// `assign_expr_collations` for an expression that a sort or a grouping
    /// reads, where two implicit collations are an error (the TargetEntry
    /// case of `assign_collations_walker` for an entry with
    /// `ressortgroupref`).
    pub(super) fn assign_sort_key_collations(&self, expr: &mut Expr) -> Result<()> {
        let mut context = CollationState::new();
        self.assign_collations_walker(expr, &mut context)?;
        if context.is_conflict() {
            return Err(context.implicit_mismatch(self));
        }
        Ok(())
    }

    /// The walk of `select_common_collation` for one expression: gives each
    /// node of `expr` its collation, and merges the collation of `expr` into
    /// `context`. [CollationState::common_collation] gives the result.
    pub(super) fn merge_expr_collation(
        &self,
        expr: &mut Expr,
        context: &mut CollationState,
    ) -> Result<()> {
        self.assign_collations_walker(expr, context)
    }

    /// `assign_collations_walker`.
    fn assign_collations_walker(
        &self,
        node: &mut Expr,
        context: &mut CollationState,
    ) -> Result<()> {
        let mut loccontext = CollationState::new();
        let collation;
        let strength;

        // The nodes with a rule of their own.
        if let Expr::Typed(typed) = node {
            match &mut **typed {
                Typed::Collate {
                    arg,
                    collation: coll_oid,
                    ..
                } => {
                    // COLLATE sets the collation, whatever its child has.
                    self.assign_collations_walker(arg, &mut loccontext)?;
                    assert!(oid_is_valid(coll_oid.0));
                    return context.merge(
                        self,
                        coll_oid.0,
                        CollateStrength::Explicit,
                        loccontext.collation2,
                    );
                }
                Typed::Row { args, .. } => {
                    // A row has no collation, and its fields do not take
                    // part in the collation of the node around the row.
                    for arg in args {
                        self.assign_expr_collations(arg)?;
                    }
                    return Ok(());
                }
                Typed::InlinableCall { call, body } => {
                    // The call is the node of parse analysis, and it gives
                    // the collation. The body takes the place of the node
                    // when the statement is planned, so its nodes get
                    // their collations too, apart.
                    self.assign_expr_collations(body)?;
                    return self.assign_collations_walker(call, context);
                }
                _ => {}
            }
        }
        let is_leaf = matches!(node, Expr::Column { .. })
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
            // A leaf has the collation that it was made with.
            collation = self.expr_collation(node)?;
            strength = if oid_is_valid(collation) {
                CollateStrength::Implicit
            } else {
                CollateStrength::None
            };
            return context.merge(self, collation, strength, loccontext.collation2);
        }

        // The general case: the children give the collation.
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
                // The left side of IN is an operand of a comparison that
                // returns a boolean, so it gives the node no collation.
                if let Some(lhs) = lhs {
                    self.assign_expr_collations(lhs)?;
                }
                // A subquery gives the collation of its first column, as an
                // implicit collation (the Query case).
                let first_column = match query_type {
                    SubqueryType::RowValue { column, .. } => Some(*column),
                    // An ARRAY sublink gives the collation of the one column
                    // that it collects.
                    SubqueryType::Array { .. } => Some(0),
                    SubqueryType::Exists { .. } | SubqueryType::In { .. } => None,
                };
                if let Some(column) = first_column {
                    let columns = self.cx.subquery_columns(*subquery_id);
                    let column = columns
                        .get(column)
                        .ok_or_else(|| Error::internal("subquery has too few columns"))?;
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
                                Error::internal(format!(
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
                        other => {
                            return Err(Error::internal(format!("unrecognized aggkind: {other}")))
                        }
                    }
                    // The filter is a boolean of its own.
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
                    // The subscripts are expressions of their own: only the
                    // container gives the node its collation.
                    for bound in upper.iter_mut().chain(lower.iter_mut()).flatten() {
                        self.assign_expr_collations(bound)?;
                    }
                    self.assign_collations_walker(container, &mut loccontext)?;
                }
                Typed::Case { whens, default, .. } => {
                    // The test value of the CASE got its collations when the
                    // CASE was typed, and it gives the result no collation.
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

        // The node has a collation when its type has one: the collation of
        // its children when they have one, else the collation of the type.
        let typcollation = self.get_typcollation(self.expr_type(node)?);
        if oid_is_valid(typcollation) {
            if loccontext.strength > CollateStrength::None {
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
        // A conflict is no error here: the node gets no collation, and the
        // function that needs one fails when it runs.
        let result_collation = if strength == CollateStrength::Conflict {
            INVALID_OID
        } else {
            collation
        };
        set_collations(node, result_collation, loccontext.collation_or_none());

        context.merge(self, collation, strength, loccontext.collation2)
    }

    /// `assign_aggregate_collations`: the arguments of a normal aggregate
    /// give its collation. A sort key that is no argument has a collation of
    /// its own.
    fn assign_aggregate_collations(
        &self,
        distinct: bool,
        args: &mut [Expr],
        sort_keys: &mut [&mut Expr],
        loccontext: &mut CollationState,
    ) -> Result<()> {
        for arg in args {
            // The TargetEntry case: an argument that the aggregate sorts or
            // compares (DISTINCT, or an ORDER BY term) needs one collation.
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

    /// `assign_ordered_set_collations`: the direct arguments give the
    /// collation, and a single sort key that is not variadic does too.
    fn assign_ordered_set_collations(
        &self,
        aggfnoid: Oid,
        direct_args: &mut [Expr],
        sort_keys: &mut [&mut Expr],
        loccontext: &mut CollationState,
    ) -> Result<()> {
        let merge_sort_collations =
            sort_keys.len() == 1 && self.get_func_variadictype(aggfnoid)? == INVALID_OID;
        // The direct arguments are a list, which has a state of its own.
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

    /// `assign_hypothetical_collations`: each hypothetical direct argument
    /// and the sort key that it is compared with need one collation, and the
    /// sort key takes it.
    fn assign_hypothetical_collations(
        &self,
        aggfnoid: Oid,
        direct_args: &mut [Expr],
        sort_keys: &mut [&mut Expr],
        loccontext: &mut CollationState,
    ) -> Result<()> {
        let merge_sort_collations =
            sort_keys.len() == 1 && self.get_func_variadictype(aggfnoid)? == INVALID_OID;
        let Some(extra_args) = direct_args.len().checked_sub(sort_keys.len()) else {
            return Err(Error::internal(
                "incorrect number of arguments to hypothetical-set aggregate",
            ));
        };
        // The direct arguments that are not hypothetical give the collation
        // of the aggregate.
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
            // The sort uses the collation of the sort key, so the key must
            // show the collation that the pair chose.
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

/// `exprSetCollation` and `exprSetInputCollation` for the nodes of the
/// general case of `assign_collations_walker`.
fn set_collations(node: &mut Expr, result_collation: Oid, input: Oid) {
    let Expr::Typed(typed) = node else {
        // AND, OR, NOT, a NULL test and the result of a subquery keep no
        // collation.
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
        // These nodes have a fixed collation or none.
        Typed::Const { .. }
        | Typed::Param { .. }
        | Typed::ExecParam { .. }
        | Typed::Collate { .. }
        | Typed::CaseTest { .. }
        | Typed::CoerceToDomainValue { .. }
        | Typed::Row { .. }
        | Typed::BooleanTest { .. }
        | Typed::RowNullTest { .. }
        | Typed::SqlValueFunction { .. }
        | Typed::InlinableCall { .. } => {}
    }
}
