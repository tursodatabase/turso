//! The one reader of a term that compares two values. Each planner step
//! that asks what a term compares, or how a search on a key can use the
//! term, asks it here. The lint rule `funnel-comparison-read` refuses a
//! planner step that reads the operands, the collation or the affinity of a
//! comparison itself.

use std::borrow::Cow;

use super::{
    as_binary_components, as_typed_any_of_list, as_typed_operator, comparison_affinity,
    get_expr_affinity, truth_test_rhs,
};
use crate::ast;
use crate::dialect::{DialectTyper, KeyRequirement, Strategy};
use crate::translate::collate::{
    comparison_collation, dialect_key_collation, in_list_collation, key_order_collation,
    CollationSeq,
};
use crate::translate::expr_context::{ExprContext, ExprProperties};
use crate::translate::optimizer::constraints::{BinaryExprSide, ConstraintOperator};
use crate::translate::plan::is_non_null_literal;
use crate::vdbe::affinity::Affinity;
use crate::{turso_assert_eq, Result};

/// A term that compares two values, or a value with each value of a list.
#[derive(Clone, Copy)]
pub(crate) struct Comparison<'a> {
    pub(in crate::translate) lhs: &'a ast::Expr,
    pub(in crate::translate) rhs: Rhs<'a>,
    /// How the operands are compared. Private, so that no planner step decides by node kind.
    rule: Rule,
}

/// The right operand of a [Comparison].
#[derive(Clone, Copy)]
pub(crate) enum Rhs<'a> {
    /// One value, as in `a < b`.
    Value(&'a ast::Expr),
    /// A list of values, as in `a IN (1, 2)`. The term compares the left
    /// operand with each value.
    List(Values<'a>),
}

/// The values on the right of a [Comparison]: `x IN (1, 2)`, or `x = ANY (ARRAY[1, 2])`.
#[derive(Clone, Copy)]
pub(crate) struct Values<'a>(ValueList<'a>);

#[derive(Clone, Copy)]
enum ValueList<'a> {
    /// The list of [ast::Expr::InList].
    Engine(&'a [Box<ast::Expr>]),
    /// The elements of the array of [ast::Typed::ScalarArrayOp].
    Dialect(&'a [ast::Expr]),
}

impl<'a> Values<'a> {
    pub(crate) fn len(&self) -> usize {
        match self.0 {
            ValueList::Engine(values) => values.len(),
            ValueList::Dialect(values) => values.len(),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &'a ast::Expr> + 'a {
        let values = self.0;
        (0..self.len()).map(move |position| match values {
            ValueList::Engine(values) => values[position].as_ref(),
            ValueList::Dialect(values) => &values[position],
        })
    }
}

#[derive(Clone, Copy)]
enum Rule {
    /// A SQLite operator: [ast::Expr::Binary], [ast::Expr::Like], or [ast::Expr::InList], which
    /// tests `=` with each list value, or `<>` for NOT IN.
    Engine(ConstraintOperator),
    /// An operator that the typer chose ([ast::Typed::Op], or [ast::Typed::ScalarArrayOp] with
    /// ANY). [DialectTyper::key_search] returns how an index can serve it.
    Dialect {
        operator: ast::OperatorId,
        /// The collation that the operator's function uses.
        input_collation: ast::CollationId,
    },
}

/// What a [Comparison] tests about one of its operands, the key. The other
/// operand is the probe.
#[derive(Debug, PartialEq)]
pub(in crate::translate) struct KeyUse {
    /// The operator of the term, read as `key <operator> probe`.
    pub(in crate::translate) operator: ConstraintOperator,
    /// The collation of the term. An index key serves the term when the
    /// collation of the key column is equal to it. None for a term that
    /// does not collate, such as LIKE.
    pub(in crate::translate) collation: Option<CollationSeq>,
    /// The affinity that the engine applies to the operands before it
    /// compares them (SQLite's `comparisonAffinity`). None when the engine
    /// applies none.
    pub(in crate::translate) affinity: Option<Affinity>,
    /// The term can be true when the probe is NULL. See
    /// [crate::translate::optimizer::constraints::Constraint::null_matching].
    pub(in crate::translate) null_matching: bool,
    /// The typer chose the operator, so `collation` is the order of the
    /// key's type in the btree operator family of the operator.
    pub(in crate::translate) typed: bool,
}

/// How a hash table finds the pairs of rows for which a [Comparison] is
/// true. The table keeps `build_key` of each row of one operand, and the
/// statement looks up `probe_key` of each row of the other operand.
pub(crate) struct HashUse<'a> {
    pub(in crate::translate) build_key: Cow<'a, ast::Expr>,
    pub(in crate::translate) probe_key: Cow<'a, ast::Expr>,
    /// How the hash table hashes and compares two keys. It can hash
    /// ([CollationSeq::can_hash]).
    pub(in crate::translate) collation: CollationSeq,
    /// True when equal hash keys prove the term. When false, the term also runs on each pair that
    /// the hash table returns.
    pub(in crate::translate) exact: bool,
    /// The affinity that core applies to each key before the hash table reads it (SQLite's
    /// `comparisonAffinity`). [Affinity::Blob], which changes nothing, for a typed operator.
    pub(in crate::translate) affinity: Affinity,
}

/// The comparison that `expr` is, or None when it is no comparison of a
/// value with a value or with each value of a list.
#[turso_macros::funnel(
    id = "comparison-read",
    bans = [
        "as_binary_components($$$)",
        "comparison_collation($$$)",
        "in_list_collation($$$)",
        "comparison_affinity($$$)",
    ],
    scope = [
        "core/translate/optimizer/**/*.rs",
        "core/translate/main_loop/**/*.rs",
        "core/translate/plan.rs",
    ],
)]
pub(crate) fn comparison_of(expr: &ast::Expr) -> Result<Option<Comparison<'_>>> {
    if let Some((operator, lhs, rhs, input_collation)) = as_typed_operator(expr) {
        return Ok(Some(Comparison {
            lhs,
            rhs: Rhs::Value(rhs),
            rule: Rule::Dialect {
                operator,
                input_collation,
            },
        }));
    }
    if let Some(list) = as_typed_any_of_list(expr) {
        return Ok(Some(Comparison {
            lhs: list.scalar,
            rhs: Rhs::List(Values(ValueList::Dialect(list.elements))),
            rule: Rule::Dialect {
                operator: list.operator,
                input_collation: list.input_collation,
            },
        }));
    }
    let Some((lhs, operator, rhs)) = as_binary_components(expr)? else {
        return Ok(match expr {
            ast::Expr::InList { lhs, not, rhs } => {
                let operator = match not {
                    false => ast::Operator::Equals,
                    true => ast::Operator::NotEquals,
                };
                Some(Comparison {
                    lhs,
                    rhs: Rhs::List(Values(ValueList::Engine(rhs))),
                    rule: Rule::Engine(operator.into()),
                })
            }
            _ => None,
        });
    };
    // `x IS TRUE` checks whether x is true; it does not compare x
    // with 1. For example, `2 IS TRUE` is true, so an index lookup
    // for 1 would miss that row. The same rule applies to FALSE,
    // and it holds through parentheses and COLLATE: `x IS (TRUE)`
    // is still a truth test (see [truth_test_rhs]).
    if matches!(operator.as_ast_operator(), Some(ast::Operator::Is))
        && truth_test_rhs(rhs).is_some()
    {
        return Ok(None);
    }
    Ok(Some(Comparison {
        lhs,
        rhs: Rhs::Value(rhs),
        rule: Rule::Engine(operator),
    }))
}

impl<'a> Comparison<'a> {
    /// What the term tests about its operand on `key_side`, when that
    /// operand is the key of a search and the other operand is the probe.
    /// For the right operand the operator is mirrored: `5 > t.b` tests
    /// `t.b < 5`. None when a search on that operand cannot use the term. A
    /// list of values is no key. `slot` is the one of
    /// [Comparison::collation].
    pub(in crate::translate) fn key_use(
        &self,
        key_side: BinaryExprSide,
        context: &ExprContext<'_, '_>,
        slot: &mut Option<CollationSeq>,
    ) -> Result<Option<KeyUse>> {
        // The probe is None for a list of values.
        let (key, probe) = match (key_side, self.rhs) {
            (BinaryExprSide::Lhs, Rhs::Value(rhs)) => (self.lhs, Some(rhs)),
            (BinaryExprSide::Lhs, Rhs::List(_)) => (self.lhs, None),
            (BinaryExprSide::Rhs, Rhs::Value(rhs)) => (rhs, Some(self.lhs)),
            (BinaryExprSide::Rhs, Rhs::List(_)) => return Ok(None),
        };
        match self.rule {
            Rule::Engine(operator) => {
                let is_op = matches!(operator.as_ast_operator(), Some(ast::Operator::Is));
                Ok(Some(KeyUse {
                    operator: match key_side {
                        BinaryExprSide::Lhs => operator,
                        BinaryExprSide::Rhs => opposite_cmp_op(operator),
                    },
                    collation: self.collation(context, slot)?,
                    affinity: self.affinity(context),
                    null_matching: is_op && probe.is_some_and(|probe| !is_non_null_literal(probe)),
                    typed: false,
                }))
            }
            Rule::Dialect {
                operator,
                input_collation,
            } => {
                // FIXME(pg-typer-hooks): a register has no type (see dialect_value_type), so the
                // term cannot use an index search.
                if matches!(probe, Some(ast::Expr::Register { .. })) {
                    return Ok(None);
                }
                let typer = context.catalog().typer();
                let key = key_operand(key, Some(typer));
                let Some(mut key_type) = context.dialect_type(key)? else {
                    unreachable!("a typed operator is in a typed statement");
                };
                // `s COLLATE "C" = 'a'` compares in the order of "C", whatever the collation of
                // `s` is. Only an index in that order serves the term.
                if key_type.collation != ast::CollationId::NONE {
                    key_type.collation = input_collation;
                }
                // FIXME(pg-opfamily): SLOW. With an index on a timestamp column `ts`, None makes
                // `ts = '2000-01-05'::date` and `ts > now()` read the whole index.
                // See https://github.com/tursodatabase/turso/issues/14119
                let Some(search) =
                    typer.key_search(operator, input_collation, key_type, key_side)?
                else {
                    return Ok(None);
                };
                let operator = match search.strategy {
                    Strategy::Less => ast::Operator::Less,
                    Strategy::LessEqual => ast::Operator::LessEquals,
                    Strategy::Equal => ast::Operator::Equals,
                    Strategy::GreaterEqual => ast::Operator::GreaterEquals,
                    Strategy::Greater => ast::Operator::Greater,
                };
                Ok(Some(KeyUse {
                    operator: operator.into(),
                    collation: Some(key_order_collation(typer, key_type, search.order)?),
                    // The typer wrote each conversion as a node.
                    affinity: None,
                    // A search runs only an operator that is never true for NULL.
                    null_matching: false,
                    typed: true,
                }))
            }
        }
    }

    /// Returns the two operands when a hash table may serve the term: SQLite `=`, or a typed
    /// operator that [Comparison::hash_use] checks with the dialect. Cheaper than that check.
    pub(in crate::translate) fn equality_operands(&self) -> Option<(&'a ast::Expr, &'a ast::Expr)> {
        let Rhs::Value(rhs) = self.rhs else {
            return None;
        };
        match self.rule {
            Rule::Engine(operator) => {
                matches!(operator.as_ast_operator(), Some(ast::Operator::Equals))
                    .then_some((self.lhs, rhs))
            }
            Rule::Dialect { .. } => Some((self.lhs, rhs)),
        }
    }

    /// How a hash table that keeps the rows of the operand on `build_side`
    /// finds the pairs of rows for which the term is true, or None when a
    /// hash table cannot find them.
    pub(in crate::translate) fn hash_use(
        &self,
        build_side: BinaryExprSide,
        context: &ExprContext<'_, '_>,
    ) -> Result<Option<HashUse<'a>>> {
        let Some((lhs, rhs)) = self.equality_operands() else {
            return Ok(None);
        };
        let (lhs_key, rhs_key, collation, affinity, exact) = match self.rule {
            Rule::Engine(_) => {
                // The hash table compares keys as the term compares its operands, so values that
                // the collation calls equal must hash the same.
                let collation = comparison_collation(lhs, rhs, context)?;
                let affinity = comparison_affinity(lhs, rhs, context);
                (
                    Cow::Borrowed(lhs),
                    Cow::Borrowed(rhs),
                    collation,
                    affinity,
                    true,
                )
            }
            Rule::Dialect {
                operator,
                input_collation,
            } => {
                let typer = context.catalog().typer();
                let type_of = |expr: &ast::Expr| -> Result<ast::ValueType> {
                    let Some(ty) = context.dialect_type(expr)? else {
                        unreachable!("a typed operator is in a typed statement");
                    };
                    Ok(ty)
                };
                let Some(keys) = typer.hash_keys(
                    operator,
                    input_collation,
                    (lhs, type_of(lhs)?),
                    (rhs, type_of(rhs)?),
                )?
                else {
                    return Ok(None);
                };
                // Operands for which the operator is true are equal keys of their type, so the
                // hash table compares them as such. Equal keys do not prove the term.
                let key_type = type_of(&keys.lhs)?;
                turso_assert_eq!(
                    key_type,
                    type_of(&keys.rhs)?,
                    "the two hash keys of an operator have one type"
                );
                let collation = dialect_key_collation(typer, key_type, KeyRequirement::Equality)?;
                (
                    Cow::Owned(keys.lhs),
                    Cow::Owned(keys.rhs),
                    collation,
                    Affinity::Blob,
                    false,
                )
            }
        };
        if !collation.can_hash() {
            return Ok(None);
        }
        let (build_key, probe_key) = match build_side {
            BinaryExprSide::Lhs => (lhs_key, rhs_key),
            BinaryExprSide::Rhs => (rhs_key, lhs_key),
        };
        Ok(Some(HashUse {
            build_key,
            probe_key,
            collation,
            exact,
            affinity,
        }))
    }

    /// The collation that the term compares with, or None for a term that does not collate. Fails
    /// when the operands cannot be compared. None for a typed operator.
    /// - `slot`: the caller's cache for the collation. Pass the same slot each time.
    pub(in crate::translate) fn collation(
        &self,
        context: &ExprContext<'_, '_>,
        slot: &mut Option<CollationSeq>,
    ) -> Result<Option<CollationSeq>> {
        let Rule::Engine(operator) = self.rule else {
            return Ok(None);
        };
        match self.rhs {
            Rhs::Value(rhs) => match operator.as_ast_operator() {
                Some(op) if op.is_comparison() => Ok(Some(decide_once(slot, || {
                    comparison_collation(self.lhs, rhs, context)
                })?)),
                _ => Ok(None),
            },
            Rhs::List(Values(ValueList::Engine(values))) => Ok(Some(decide_once(slot, || {
                in_list_collation(self.lhs, values, context)
            })?)),
            Rhs::List(Values(ValueList::Dialect(_))) => {
                unreachable!("an engine operator has an engine list")
            }
        }
    }

    /// The comparison affinity of the term, per SQLite's `comparisonAffinity`. None for a term
    /// that is not a SQLite comparison, such as LIKE, and for a typed operator.
    pub(in crate::translate) fn affinity(
        &self,
        metadata: &impl ExprProperties,
    ) -> Option<Affinity> {
        let Rule::Engine(operator) = self.rule else {
            return None;
        };
        match self.rhs {
            Rhs::Value(rhs) => operator
                .as_ast_operator()
                .filter(|op| op.is_comparison())
                .map(|_| comparison_affinity(self.lhs, rhs, metadata)),
            // SQLite's `comparisonAffinity` for IN-list (`x IN (lit, ...)`)
            // is the LHS column's affinity; the RHS literals are not folded.
            Rhs::List(_) => Some(get_expr_affinity(self.lhs, metadata)),
        }
    }
}

/// The operand as an index search reads it: the value under each [ast::Typed::Relabel] that does
/// not change the stored value, because an index key holds the stored value, and under each
/// COLLATE, because the comparison has the collation ([KeyUse::collation]).
pub(crate) fn key_operand<'a>(
    expr: &'a ast::Expr,
    typer: Option<&dyn DialectTyper>,
) -> &'a ast::Expr {
    let expr = expr.without_typed_collate();
    let ast::Expr::Typed(typed) = expr else {
        return expr;
    };
    match typed.as_ref() {
        ast::Typed::Relabel {
            arg,
            ty,
            collation: _collation,
            format: _format,
        } if !typer
            .expect("a typed node has the typer of its dialect")
            .relabel_changes_stored_form(ty.id) =>
        {
            key_operand(arg, typer)
        }
        _ => expr,
    }
}

/// The operator that tests the same as `op` when its operands change
/// places: `a < b` is `b > a`.
fn opposite_cmp_op(op: ConstraintOperator) -> ConstraintOperator {
    let ConstraintOperator::AstNativeOperator(op_inner) = &op else {
        return op;
    };
    match op_inner {
        ast::Operator::Equals => ast::Operator::Equals,
        ast::Operator::Greater => ast::Operator::Less,
        ast::Operator::GreaterEquals => ast::Operator::LessEquals,
        ast::Operator::Less => ast::Operator::Greater,
        ast::Operator::LessEquals => ast::Operator::GreaterEquals,
        ast::Operator::NotEquals => ast::Operator::NotEquals,
        ast::Operator::Is => ast::Operator::Is,
        ast::Operator::IsNot => ast::Operator::IsNot,
        _ => panic!("unexpected operator: {op:?}"),
    }
    .into()
}

/// The collation in `slot`, deciding it with `decide` if it is not decided yet.
fn decide_once(
    slot: &mut Option<CollationSeq>,
    decide: impl FnOnce() -> Result<CollationSeq>,
) -> Result<CollationSeq> {
    if let Some(collation) = slot.clone() {
        return Ok(collation);
    }
    let collation = decide()?;
    *slot = Some(collation.clone());
    Ok(collation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::plan::TableReferences;
    use crate::translate::Resolver;

    fn number(text: &str) -> Box<ast::Expr> {
        Box::new(ast::Expr::Literal(ast::Literal::Numeric(text.into())))
    }

    fn text(text: &str) -> Box<ast::Expr> {
        Box::new(ast::Expr::Literal(ast::Literal::String(format!(
            "'{text}'"
        ))))
    }

    fn binary(lhs: Box<ast::Expr>, operator: ast::Operator, rhs: Box<ast::Expr>) -> ast::Expr {
        ast::Expr::Binary(lhs, operator, rhs)
    }

    /// The use of the operand of `expr` on `key_side` as the key, or None
    /// when that operand is no key.
    fn try_key_use_of(expr: &ast::Expr, key_side: BinaryExprSide) -> Option<KeyUse> {
        let tables = TableReferences::new_empty();
        let resolver = Resolver::empty_for_tests();
        let context = ExprContext::new(Some(&tables), &resolver);
        let comparison = comparison_of(expr).unwrap().unwrap();
        comparison.key_use(key_side, &context, &mut None).unwrap()
    }

    fn key_use_of(expr: &ast::Expr, key_side: BinaryExprSide) -> KeyUse {
        try_key_use_of(expr, key_side).unwrap()
    }

    #[test]
    fn a_binary_comparison_gives_its_operands() {
        let expr = binary(number("1"), ast::Operator::Less, number("2"));
        let comparison = comparison_of(&expr).unwrap().unwrap();
        let Rhs::Value(rhs) = comparison.rhs else {
            panic!("a binary comparison has one right value");
        };
        assert_eq!(comparison.lhs, number("1").as_ref());
        assert_eq!(rhs, number("2").as_ref());
    }

    #[test]
    fn an_in_list_gives_its_values_and_tests_equality_with_each() {
        for (not, operator) in [
            (false, ast::Operator::Equals),
            (true, ast::Operator::NotEquals),
        ] {
            let expr = ast::Expr::InList {
                lhs: text("a"),
                not,
                rhs: vec![text("b"), number("2")],
            };
            let comparison = comparison_of(&expr).unwrap().unwrap();
            let Rhs::List(values) = comparison.rhs else {
                panic!("an IN list has a list of values");
            };
            assert_eq!(comparison.lhs, text("a").as_ref());
            assert_eq!(values.len(), 2);
            assert_eq!(
                values.iter().collect::<Vec<_>>(),
                [text("b").as_ref(), number("2").as_ref()]
            );
            // The affinity is the one of the left operand alone, which is
            // a literal here and has none. The collation is the one of
            // the list.
            assert_eq!(
                key_use_of(&expr, BinaryExprSide::Lhs),
                KeyUse {
                    operator: operator.into(),
                    collation: Some(CollationSeq::BINARY),
                    affinity: Some(Affinity::None),
                    null_matching: false,
                    typed: false,
                }
            );
            // The list is no key.
            assert_eq!(try_key_use_of(&expr, BinaryExprSide::Rhs), None);
        }
    }

    #[test]
    fn a_truth_test_is_no_comparison() {
        for keyword in [
            ast::Literal::True(ast::BoolSpelling::UPPERCASE),
            ast::Literal::False(ast::BoolSpelling::UPPERCASE),
        ] {
            let rhs = Box::new(ast::Expr::Parenthesized(vec![Box::new(
                ast::Expr::Literal(keyword),
            )]));
            let expr = binary(number("2"), ast::Operator::Is, rhs);
            assert!(comparison_of(&expr).unwrap().is_none());
        }
        // IS NOT is a comparison also with TRUE.
        let expr = binary(
            number("2"),
            ast::Operator::IsNot,
            Box::new(ast::Expr::Literal(ast::Literal::True(
                ast::BoolSpelling::UPPERCASE,
            ))),
        );
        assert!(comparison_of(&expr).unwrap().is_some());
    }

    #[test]
    fn an_expression_that_compares_nothing_is_no_comparison() {
        let sum = binary(number("1"), ast::Operator::Add, number("2"));
        assert!(comparison_of(&sum).unwrap().is_none());
        assert!(comparison_of(&number("1")).unwrap().is_none());
        let row = Box::new(ast::Expr::Parenthesized(vec![number("1"), number("2")]));
        let rows = binary(row.clone(), ast::Operator::Equals, row);
        assert!(comparison_of(&rows).unwrap().is_none());
    }

    #[test]
    fn the_right_operand_as_the_key_gets_the_mirrored_operator() {
        for (operator, mirrored) in [
            (ast::Operator::Equals, ast::Operator::Equals),
            (ast::Operator::NotEquals, ast::Operator::NotEquals),
            (ast::Operator::Less, ast::Operator::Greater),
            (ast::Operator::LessEquals, ast::Operator::GreaterEquals),
            (ast::Operator::Greater, ast::Operator::Less),
            (ast::Operator::GreaterEquals, ast::Operator::LessEquals),
            (ast::Operator::Is, ast::Operator::Is),
            (ast::Operator::IsNot, ast::Operator::IsNot),
        ] {
            let expr = binary(number("1"), operator, number("2"));
            assert_eq!(
                key_use_of(&expr, BinaryExprSide::Lhs).operator,
                operator.into()
            );
            assert_eq!(
                key_use_of(&expr, BinaryExprSide::Rhs).operator,
                mirrored.into()
            );
        }
    }

    #[test]
    fn a_comparison_has_the_collation_and_the_affinity_of_its_operands() {
        let collated = Box::new(ast::Expr::Collate(
            text("b"),
            ast::Name::exact("nocase".into()),
        ));
        let expr = binary(text("a"), ast::Operator::Equals, collated);
        for key_side in [BinaryExprSide::Lhs, BinaryExprSide::Rhs] {
            let key_use = key_use_of(&expr, key_side);
            assert_eq!(key_use.collation, Some(CollationSeq::NOCASE));
            assert_eq!(key_use.affinity, Some(Affinity::Blob));
            assert!(!key_use.null_matching);
        }
    }

    #[test]
    fn like_has_no_collation_and_no_affinity() {
        let expr = ast::Expr::Like {
            lhs: text("a"),
            not: false,
            op: ast::LikeOperator::Like,
            rhs: text("b"),
            escape: None,
        };
        for key_side in [BinaryExprSide::Lhs, BinaryExprSide::Rhs] {
            assert_eq!(
                key_use_of(&expr, key_side),
                KeyUse {
                    operator: ConstraintOperator::Like { not: false },
                    collation: None,
                    affinity: None,
                    null_matching: false,
                    typed: false,
                }
            );
        }
    }

    #[test]
    fn is_matches_null_unless_the_probe_is_a_literal_that_is_not_null() {
        let null = Box::new(ast::Expr::Literal(ast::Literal::Null));
        let expr = binary(number("1"), ast::Operator::Is, null);
        // The probe of the left operand is NULL.
        assert!(key_use_of(&expr, BinaryExprSide::Lhs).null_matching);
        // The probe of the right operand is 1.
        assert!(!key_use_of(&expr, BinaryExprSide::Rhs).null_matching);
        let equals = binary(number("1"), ast::Operator::Equals, number("2"));
        assert!(!key_use_of(&equals, BinaryExprSide::Lhs).null_matching);
    }

    #[test]
    fn the_collation_is_decided_one_time_for_a_term() {
        let tables = TableReferences::new_empty();
        let resolver = Resolver::empty_for_tests();
        let context = ExprContext::new(Some(&tables), &resolver);
        let expr = binary(text("a"), ast::Operator::Equals, text("b"));
        let comparison = comparison_of(&expr).unwrap().unwrap();

        let mut slot = None;
        comparison.collation(&context, &mut slot).unwrap();
        assert_eq!(slot, Some(CollationSeq::BINARY));

        // A later reader of the term gets what the slot holds.
        let mut slot = Some(CollationSeq::RTRIM);
        let key_use = comparison
            .key_use(BinaryExprSide::Lhs, &context, &mut slot)
            .unwrap()
            .unwrap();
        assert_eq!(key_use.collation, Some(CollationSeq::RTRIM));
    }
}
