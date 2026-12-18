// Translated from PostgreSQL 18.4, src/backend/parser/parse_expr.c. See licenses/postgres-license.md.

//! The type decisions of each kind of expression node (`transformExpr`).
//!
//! PostgreSQL transforms an expression from the top: each `transform`
//! function transforms the children of its node and then types the node.
//! Name binding of the engine walks the other way and gives the typer one
//! node whose children are typed, so each function here is the part of a
//! `transform` function that follows the transformation of the children.

use turso_ast::typed::{BooleanTest, SqlValueFunction};
use turso_ast::{
    self as ast, CoercionForm, CollationId, Datum, Expr, FunctionId, InColumnTest, Operator,
    OperatorId, OperatorName, SubqueryType, TypeId, Typed, UnaryOperator, Unresolved, ValueType,
};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::error::{Error, Result};
use crate::typing::namespace::{get_collation_oid, QualifiedName};
use crate::typing::nodes::{
    as_typed, dialect_type, expression_returns_set, for_each_child, for_each_child_mut,
    make_bool_const, make_bool_expr, make_const, make_not, typed,
};
use crate::typing::oids::*;
use crate::typing::typer::Parse;

/// The comparison of the columns of a subquery with the left side of an
/// ANY, ALL or IN (`SubLink.testexpr`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SubLinkTest {
    /// One comparison for each column of the subquery, in the order of the
    /// columns. Its right side reads the value of the column as a
    /// [Typed::CaseTest].
    pub(super) columns: Vec<Expr>,
    /// How the comparisons of several columns give one result: true when
    /// one comparison that is true is enough (OR, for `<>`), false when all
    /// must be true (AND, for `=`).
    pub(super) any_column: bool,
}

/// What an operator means in the btree operator families that hold it
/// (`CompareType`). The order is the order of PostgreSQL's values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CompareType {
    Lt = 1,
    Le = 2,
    Eq = 3,
    Ge = 4,
    Gt = 5,
    Ne = 6,
}

impl Parse<'_> {
    /// `transformExprRecurse` for one node whose children are typed.
    pub(super) fn transform_expr(&mut self, node: &mut Expr) -> Result<()> {
        if matches!(
            node,
            Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
        ) {
            self.transform_func_call(node)?;
            return Ok(());
        }
        let expr = std::mem::take(node);
        *node = self.transform_node(expr)?;
        Ok(())
    }

    fn transform_node(&mut self, expr: Expr) -> Result<Expr> {
        match expr {
            Expr::Literal(literal) => self.make_const(&literal),
            Expr::Parameter(parameter) => self.make_param(&parameter),
            // A column has the type of its table. A typed node is done.
            // DEFAULT gets its type from the column that it is assigned to.
            Expr::Column { .. } | Expr::Typed(_) | Expr::Default => Ok(expr),
            Expr::SubqueryResult {
                subquery_id,
                lhs: Some(lhs),
                not_in,
                query_type,
            } => {
                let SubqueryType::In {
                    cursor_id,
                    affinity_str,
                    tests: _tests,
                } = query_type
                else {
                    unreachable!("only an IN subquery has a left side");
                };
                let (lhs, tests) = self.transform_in_subquery(subquery_id, *lhs)?;
                Ok(Expr::SubqueryResult {
                    subquery_id,
                    lhs: Some(Box::new(lhs)),
                    not_in,
                    query_type: SubqueryType::In {
                        cursor_id,
                        affinity_str,
                        tests,
                    },
                })
            }
            Expr::SubqueryResult {
                subquery_id,
                lhs: None,
                query_type: SubqueryType::Array { .. },
                ..
            } => self.transform_array_sublink(subquery_id, expr),
            // EXISTS is a boolean, and a subquery that gives one value has
            // the type of the column that it reads. Name binding checks the
            // number of columns of the subquery.
            Expr::SubqueryResult { lhs: None, .. } => Ok(expr),
            // Parentheses around one expression only group.
            Expr::Parenthesized(mut exprs) if exprs.len() == 1 => {
                Ok(*exprs.pop().expect("the list has one expression"))
            }
            Expr::Qualified(_, column) if column.as_str() == "*" => {
                // FIXME(pg-composite): `t.*` in an expression is a whole-row
                // Var of the row type of the table. The typed tree has no
                // node for a whole row.
                Err(Error::unsupported(
                    "a reference to a whole row is not supported",
                ))
            }
            Expr::Unresolved(node) => self.transform_unresolved(*node),
            Expr::Binary(left, Operator::And, right) => {
                self.transform_bool_expr(false, *left, *right)
            }
            Expr::Binary(left, Operator::Or, right) => {
                self.transform_bool_expr(true, *left, *right)
            }
            // `Is` is IS NOT DISTINCT FROM, and `IsNot` is IS DISTINCT FROM.
            Expr::Binary(left, Operator::Is, right) => {
                self.transform_a_expr_distinct(*left, *right, true)
            }
            Expr::Binary(left, Operator::IsNot, right) => {
                self.transform_a_expr_distinct(*left, *right, false)
            }
            Expr::Unary(UnaryOperator::Not, arg) => {
                let arg = self.coerce_to_boolean(*arg, "NOT")?;
                Ok(make_not(arg))
            }
            Expr::IsNull(arg) => self.transform_null_test(*arg, true),
            Expr::NotNull(arg) => self.transform_null_test(*arg, false),
            Expr::InList { lhs, not, rhs } => {
                self.transform_a_expr_in(*lhs, not, rhs.into_iter().map(|expr| *expr).collect())
            }
            Expr::Between {
                lhs,
                not,
                start,
                end,
            } => self.transform_a_expr_between(&lhs, not, false, &start, &end),
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => self.transform_case_expr(
                base.map(|base| *base),
                when_then_pairs
                    .into_iter()
                    .map(|(when, then)| (*when, *then))
                    .collect(),
                else_expr.map(|else_expr| *else_expr),
            ),
            Expr::Cast { expr, type_name } => {
                let Some(type_name) = type_name else {
                    return Err(Error::internal("a cast names no type"));
                };
                self.transform_type_cast(*expr, &type_name)
            }
            Expr::Collate(arg, collname) => self.transform_collate_clause(*arg, &collname),
            Expr::Array { elements } => {
                self.transform_array_expr(elements, INVALID_OID, INVALID_OID, -1)
            }
            other => {
                let name: &'static str = (&other).into();
                Err(Error::internal(format!("unrecognized node type: {name}")))
            }
        }
    }

    fn transform_unresolved(&mut self, node: Unresolved) -> Result<Expr> {
        match node {
            Unresolved::Operator { name, left, right } => {
                self.transform_a_expr_op(&name, left, right)
            }
            Unresolved::Quantified {
                name,
                all,
                left,
                right,
            } => {
                if matches!(right, Expr::SubqueryResult { .. } | Expr::Subquery(_)) {
                    // FIXME(pg-typer-contract): `left op ANY (subquery)` is
                    // a SubLink with the comparison of each column
                    // ([Parse::sublink_test]). The node of the engine for
                    // the result of a subquery has no place for the
                    // comparison, and it reads one value of the subquery.
                    return Err(Error::unsupported(
                        "a comparison with ANY or ALL of a subquery is not supported",
                    ));
                }
                self.make_scalar_array_op(&name, !all, left, right)
            }
            Unresolved::BooleanTest { arg, test } => {
                let clausename = match test {
                    BooleanTest::IsTrue => "IS TRUE",
                    BooleanTest::IsNotTrue => "IS NOT TRUE",
                    BooleanTest::IsFalse => "IS FALSE",
                    BooleanTest::IsNotFalse => "IS NOT FALSE",
                    BooleanTest::IsUnknown => "IS UNKNOWN",
                    BooleanTest::IsNotUnknown => "IS NOT UNKNOWN",
                };
                let arg = self.coerce_to_boolean(arg, clausename)?;
                Ok(typed(Typed::BooleanTest { arg, test }))
            }
            Unresolved::NullIf { left, right } => self.transform_a_expr_null_if(left, right),
            Unresolved::Coalesce(args) => {
                let (ty, args) = self.coerce_to_common("COALESCE", args)?;
                Ok(typed(Typed::Coalesce {
                    ty: TypeId(ty),
                    collation: CollationId::NONE,
                    args,
                }))
            }
            Unresolved::MinMax { greatest, args } => self.transform_min_max_expr(greatest, args),
            Unresolved::BetweenSymmetric {
                lhs,
                not,
                start,
                end,
            } => self.transform_a_expr_between(&lhs, not, true, &start, &end),
            Unresolved::Row(args) => {
                if args.len() > MAX_TUPLE_ATTRIBUTE_NUMBER {
                    return Err(Error::new(
                        errcodes::ERRCODE_TOO_MANY_COLUMNS,
                        format!(
                            "ROW expressions can have at most {MAX_TUPLE_ATTRIBUTE_NUMBER} entries"
                        ),
                    ));
                }
                // Without a cast, a row has the type record.
                // transformRowExpr: a cast can give the row another type
                // and form later.
                Ok(typed(Typed::Row {
                    args,
                    ty: TypeId(RECORDOID),
                    format: CoercionForm::ImplicitCast,
                }))
            }
            Unresolved::BitString(text) => self.make_bit_string_const(&text),
            Unresolved::SqlValueFunction {
                function,
                precision,
            } => transform_sql_value_function(function, precision),
            Unresolved::Subscript { base, indices } => {
                self.transform_container_subscripts(base, indices)
            }
            Unresolved::SqlSyntaxCall(mut call) => {
                // With inlining of SQL functions on, the binder can have put
                // the body of the function in place of the call. The form
                // only tells a printer how to show the call, and a printer
                // reads a tree with inlining off.
                if let Expr::Typed(typed) = &mut call {
                    if let Typed::Func { format, .. } = &mut **typed {
                        *format = CoercionForm::SqlSyntax;
                    }
                }
                Ok(call)
            }
            Unresolved::ArraySubLink(_) => Err(Error::internal(
                "the binder replaces an ARRAY sublink with the result of its subquery",
            )),
        }
    }

    /// The ARRAY_SUBLINK case of `transformSubLink`, and the type that
    /// `exprType` gives the SubLink: the array type over the type of the one
    /// column of the subquery.
    fn transform_array_sublink(
        &mut self,
        subquery_id: ast::TableInternalId,
        subquery: Expr,
    ) -> Result<Expr> {
        let columns = self.cx.subquery_columns(subquery_id);
        let [column] = columns.as_slice() else {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "subquery must return only one column",
            ));
        };
        let element_type = column.ty.id.0;
        let array_type = self.get_promoted_array_type(element_type);
        if !oid_is_valid(array_type) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "could not find array type for data type {}",
                    self.format_type_be(element_type)?
                ),
            ));
        }
        Ok(typed(Typed::ArraySubLink {
            subquery,
            ty: TypeId(array_type),
            // assign_expr_collations sets it.
            collation: CollationId::NONE,
        }))
    }

    /// `transformAExprOp`.
    fn transform_a_expr_op(
        &mut self,
        name: &OperatorName,
        lexpr: Option<Expr>,
        rexpr: Expr,
    ) -> Result<Expr> {
        if let Some(lexpr) = &lexpr {
            if is_row_expr(lexpr) {
                if matches!(
                    rexpr,
                    Expr::SubqueryResult {
                        query_type: SubqueryType::RowValue { .. },
                        ..
                    }
                ) {
                    // FIXME(pg-row-compare): `(a, b) = (SELECT ...)` is a
                    // SubLink of the kind ROWCOMPARE in PostgreSQL, which
                    // compares the row with every column of the subquery.
                    // The node of the engine reads one column of the
                    // subquery. A subquery node that carries the comparison
                    // of each column replaces this.
                    return Err(Error::unsupported(
                        "the comparison of a row with a subquery is not supported",
                    ));
                }
                if is_row_expr(&rexpr) {
                    let (largs, rargs) = (row_args(lexpr.clone()), row_args(rexpr));
                    return self.make_row_comparison_op(name, largs, rargs);
                }
            }
        }
        self.make_op(name, lexpr, rexpr)
    }

    /// The part of `transformSubLink` for `lhs IN (subquery)`, which the
    /// grammar writes as `lhs = ANY (subquery)`: chooses the `=` operator
    /// that compares `lhs` with each column of the subquery. Gives `lhs`
    /// converted for the comparison, and the comparison of each column with
    /// the conversion of the column.
    fn transform_in_subquery(
        &mut self,
        subquery_id: ast::TableInternalId,
        lhs: Expr,
    ) -> Result<(Expr, Vec<InColumnTest>)> {
        let columns = self.cx.subquery_columns(subquery_id);
        let is_row = is_row_expr(&lhs);
        // The test reports a wrong number of columns first, as PostgreSQL.
        let test = self.sublink_test(&OperatorName::unqualified("="), lhs, &columns)?;
        if is_row {
            // FIXME(pg-row-compare): `(a, b) IN (SELECT ...)` is a SubLink of
            // the kind ANY that compares each field of the row with one
            // column of the subquery. The node of the engine keeps the left
            // side as one typed value, and the typed tree has no row value
            // that the engine can read field by field. A row node that the
            // engine reads so replaces this refusal.
            return Err(Error::unsupported(
                "IN of a row with a subquery is not supported",
            ));
        }
        let [comparison] = <[Expr; 1]>::try_from(test.columns)
            .expect("one comparison for a left side that is not a row");
        let Expr::Typed(node) = comparison else {
            unreachable!("make_op makes an operator node");
        };
        let Typed::Op {
            operator,
            mut args,
            input_collation,
            ..
        } = *node
        else {
            unreachable!("make_op makes an operator node");
        };
        let value = args.pop().expect("an infix operator has two operands");
        let left = args.pop().expect("an infix operator has two operands");
        Ok((
            left,
            vec![InColumnTest {
                operator,
                input_collation,
                value,
            }],
        ))
    }

    /// `transformAExprDistinct`: IS DISTINCT FROM, or IS NOT DISTINCT FROM
    /// with `not_distinct`.
    fn transform_a_expr_distinct(
        &mut self,
        lexpr: Expr,
        rexpr: Expr,
        not_distinct: bool,
    ) -> Result<Expr> {
        // A comparison with the constant NULL is a null test. The standard
        // says so, and the test needs no equality operator.
        if expr_is_null_constant(&rexpr) {
            return Ok(make_nulltest_from_distinct(lexpr, not_distinct));
        }
        if expr_is_null_constant(&lexpr) {
            return Ok(make_nulltest_from_distinct(rexpr, not_distinct));
        }
        let opname = OperatorName::unqualified("=");
        let result = if is_row_expr(&lexpr) && is_row_expr(&rexpr) {
            self.make_row_distinct_op(&opname, row_args(lexpr), row_args(rexpr))?
        } else {
            self.make_distinct_op(&opname, lexpr, rexpr)?
        };
        // IS NOT DISTINCT FROM is the negation.
        Ok(if not_distinct {
            make_not(result)
        } else {
            result
        })
    }

    /// `make_distinct_op`: the DistinctExpr of `ltree IS DISTINCT FROM
    /// rtree`, which runs the `=` operator of the operands.
    fn make_distinct_op(
        &mut self,
        opname: &OperatorName,
        ltree: Expr,
        rtree: Expr,
    ) -> Result<Expr> {
        let (operator, function, left, right, result) =
            op_parts(self.make_op(opname, Some(ltree), rtree)?);
        if result != BOOLOID {
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                "IS DISTINCT FROM requires = operator to yield boolean",
            ));
        }
        Ok(typed(Typed::DistinctFrom {
            operator,
            function,
            left,
            right,
            input_collation: CollationId::NONE,
        }))
    }

    /// `make_row_distinct_op`: two rows are distinct when a pair of their
    /// fields is distinct.
    fn make_row_distinct_op(
        &mut self,
        opname: &OperatorName,
        largs: Vec<Expr>,
        rargs: Vec<Expr>,
    ) -> Result<Expr> {
        if largs.len() != rargs.len() {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "unequal number of entries in row expressions",
            ));
        }
        let mut result: Option<Expr> = None;
        for (larg, rarg) in largs.into_iter().zip(rargs) {
            let cmp = self.make_distinct_op(opname, larg, rarg)?;
            result = Some(match result {
                None => cmp,
                Some(result) => make_bool_expr(true, result, cmp),
            });
        }
        // Two rows of no fields are not distinct.
        Ok(result.unwrap_or_else(|| make_bool_const(false)))
    }

    /// `make_row_comparison_op`: the comparison of two rows, field by
    /// field. `largs` and `rargs` are the fields.
    fn make_row_comparison_op(
        &mut self,
        opname: &OperatorName,
        largs: Vec<Expr>,
        rargs: Vec<Expr>,
    ) -> Result<Expr> {
        let (mut opexprs, cmptype) = self.row_comparison_columns(opname, largs, rargs)?;
        if opexprs.len() == 1 {
            return Ok(opexprs.remove(0));
        }
        let cmptype = cmptype.expect("several columns have a common comparison type");
        // `=` is true when every pair is equal, and `<>` when one pair is
        // not.
        let or = match cmptype {
            CompareType::Eq => false,
            CompareType::Ne => true,
            CompareType::Lt | CompareType::Le | CompareType::Ge | CompareType::Gt => {
                return Err(row_compare_unsupported());
            }
        };
        let mut opexprs = opexprs.into_iter();
        let first = opexprs.next().expect("more than one comparison");
        Ok(opexprs.fold(first, |result, cmp| make_bool_expr(or, result, cmp)))
    }

    /// The first part of `make_row_comparison_op`: the comparison of each
    /// pair of fields, and for more than one pair what the operator means in
    /// the btree operator families that hold all of the chosen operators.
    fn row_comparison_columns(
        &mut self,
        opname: &OperatorName,
        largs: Vec<Expr>,
        rargs: Vec<Expr>,
    ) -> Result<(Vec<Expr>, Option<CompareType>)> {
        let nopers = largs.len();
        if nopers != rargs.len() {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "unequal number of entries in row expressions",
            ));
        }
        if nopers == 0 {
            return Err(Error::unsupported("cannot compare rows of zero length"));
        }
        let mut opexprs = Vec::with_capacity(nopers);
        for (larg, rarg) in largs.into_iter().zip(rargs) {
            let cmp = self.make_op(opname, Some(larg), rarg)?;
            let Some(Typed::Op { result, .. }) = as_typed(&cmp) else {
                unreachable!("make_op makes an operator node");
            };
            if result.0 != BOOLOID {
                return Err(Error::new(
                    errcodes::ERRCODE_DATATYPE_MISMATCH,
                    format!(
                        "row comparison operator must yield type boolean, not type {}",
                        self.format_type_be(result.0)?
                    ),
                ));
            }
            if expression_returns_set(&cmp) {
                return Err(Error::new(
                    errcodes::ERRCODE_DATATYPE_MISMATCH,
                    "row comparison operator must not return a set",
                ));
            }
            opexprs.push(cmp);
        }
        if nopers == 1 {
            return Ok((opexprs, None));
        }
        // The operators must mean the same in btree operator families:
        // all `=`, all `<>`, or all the same inequality.
        let mut cmptypes: Option<Vec<CompareType>> = None;
        for cmp in &opexprs {
            let Some(Typed::Op { operator, .. }) = as_typed(cmp) else {
                unreachable!("make_op makes an operator node");
            };
            let this_cmptypes = self.get_op_index_interpretation(operator.0)?;
            cmptypes = Some(match cmptypes {
                None => this_cmptypes,
                Some(cmptypes) => cmptypes
                    .into_iter()
                    .filter(|cmptype| this_cmptypes.contains(cmptype))
                    .collect(),
            });
        }
        let Some(cmptype) = cmptypes.unwrap_or_default().into_iter().min() else {
            return Err(Error::unsupported(format!(
                "could not determine interpretation of row comparison operator {}",
                opname.name
            ))
            .with_hint(
                "Row comparison operators must be associated with btree operator families.",
            ));
        };
        Ok((opexprs, Some(cmptype)))
    }

    /// `get_op_index_interpretation`: what the operator `opno` means in the
    /// btree operator families that hold it. An operator that is in none
    /// and whose negator is the equality of one means `<>`.
    fn get_op_index_interpretation(&self, opno: Oid) -> Result<Vec<CompareType>> {
        let mut result = Vec::new();
        for amop in self.catalog.amops_of_operator(opno) {
            // Only a btree index orders its keys.
            if amop.amopmethod != BTREE_AM_OID {
                continue;
            }
            result.push(match amop.amopstrategy {
                BT_LESS_STRATEGY => CompareType::Lt,
                BT_LESS_EQUAL_STRATEGY => CompareType::Le,
                BT_EQUAL_STRATEGY => CompareType::Eq,
                BT_GREATER_EQUAL_STRATEGY => CompareType::Ge,
                BT_GREATER_STRATEGY => CompareType::Gt,
                _ => continue,
            });
        }
        if result.is_empty() {
            let op_negator = self.operator_row(opno)?.oprnegate;
            if oid_is_valid(op_negator) {
                for amop in self.catalog.amops_of_operator(op_negator) {
                    if amop.amopmethod == BTREE_AM_OID && amop.amopstrategy == BT_EQUAL_STRATEGY {
                        result.push(CompareType::Ne);
                    }
                }
            }
        }
        Ok(result)
    }

    /// `transformAExprNullIf`: NULLIF runs the `=` operator of its
    /// arguments and has the type of the first one.
    fn transform_a_expr_null_if(&mut self, lexpr: Expr, rexpr: Expr) -> Result<Expr> {
        let opname = OperatorName::unqualified("=");
        let (operator, function, left, right, result) =
            op_parts(self.make_op(&opname, Some(lexpr), rexpr)?);
        if result != BOOLOID {
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                "NULLIF requires = operator to yield boolean",
            ));
        }
        // The result is the first argument after its conversion for the
        // operator.
        let result = dialect_type(self.expr_type(&left)?, self.expr_typmod(&left)?);
        Ok(typed(Typed::NullIf {
            operator,
            function,
            left,
            right,
            result,
            collation: CollationId::NONE,
            input_collation: CollationId::NONE,
        }))
    }

    /// `transformAExprIn`: `lexpr IN (rexprs)`, or NOT IN with `not`.
    fn transform_a_expr_in(&mut self, lexpr: Expr, not: bool, rexprs: Vec<Expr>) -> Result<Expr> {
        // The grammar names IN `=` and NOT IN `<>`.
        let opname = OperatorName::unqualified(if not { "<>" } else { "=" });
        let use_or = !not;
        let mut lexpr = lexpr;

        // The items that read no column of the query become one array, so
        // that the list is compared with one ScalarArrayOpExpr. An item
        // that reads a column is compared alone, so that the planner can
        // use an index for it.
        let has_var: Vec<bool> = rexprs.iter().map(contain_vars_of_level).collect();
        let nonvars = has_var.iter().filter(|has_var| !**has_var).count();

        let mut result: Option<Expr> = None;
        let mut rest = rexprs;
        if nonvars > 1 {
            // The array needs a common type for the left side and all the
            // items, and that type needs an array type.
            let mut all_types = vec![self.expr_type(&lexpr)?];
            for (rexpr, has_var) in rest.iter().zip(&has_var) {
                if !has_var {
                    all_types.push(self.expr_type(rexpr)?);
                }
            }
            let mut scalar_type = self.select_common_type(&all_types, None)?;
            // The type must accept every input; a type of the right
            // category can still accept none of them.
            if oid_is_valid(scalar_type) && !self.verify_common_type(scalar_type, &all_types)? {
                scalar_type = INVALID_OID;
            }
            // A row type has no ScalarArrayOpExpr.
            let array_type = if oid_is_valid(scalar_type) && scalar_type != RECORDOID {
                self.get_array_type(scalar_type)
            } else {
                INVALID_OID
            };
            if array_type != INVALID_OID {
                let mut aexprs = Vec::with_capacity(nonvars);
                let mut rvars = Vec::new();
                for (rexpr, has_var) in rest.into_iter().zip(&has_var) {
                    if *has_var {
                        rvars.push(rexpr);
                    } else {
                        aexprs.push(self.coerce_to_common_type(rexpr, scalar_type, "IN")?);
                    }
                }
                let newa = typed(Typed::Array {
                    ty: TypeId(array_type),
                    element: TypeId(scalar_type),
                    elements: aexprs,
                    multidims: false,
                    collation: CollationId::NONE,
                });
                result = Some(self.make_scalar_array_op(&opname, use_or, lexpr.clone(), newa)?);
                // PostgreSQL gives the left side itself to the array
                // comparison, and a parameter with no type takes its type
                // there, in the node. The comparisons below copy that node.
                self.refresh_coerced_param(&mut lexpr);
                rest = rvars;
            }
        }

        // The other items are compared one by one.
        for rexpr in rest {
            let cmp = if is_row_expr(&lexpr) && is_row_expr(&rexpr) {
                let largs = row_args(lexpr.clone());
                self.make_row_comparison_op(&opname, largs, row_args(rexpr))?
            } else {
                self.make_op(&opname, Some(lexpr.clone()), rexpr)?
            };
            let cmp = self.coerce_to_boolean(cmp, "IN")?;
            result = Some(match result {
                None => cmp,
                Some(result) => make_bool_expr(use_or, result, cmp),
            });
        }
        // The grammar gives IN at least one item.
        result.ok_or_else(|| Error::internal("IN with an empty list"))
    }

    /// `transformAExprBetween`. PostgreSQL writes BETWEEN as comparisons
    /// that it then transforms, so it transforms each operand once for each
    /// comparison that reads it.
    fn transform_a_expr_between(
        &mut self,
        aexpr: &Expr,
        not: bool,
        symmetric: bool,
        bexpr: &Expr,
        cexpr: &Expr,
    ) -> Result<Expr> {
        // BETWEEN is `a >= b AND a <= c`, and NOT BETWEEN is
        // `a < b OR a > c`.
        let inner_or = not;
        let sub1 = self.between_pair(aexpr, not, bexpr, cexpr)?;
        if !symmetric {
            return Ok(sub1);
        }
        // SYMMETRIC accepts the bounds in the other order too.
        let outer = if inner_or { "AND" } else { "OR" };
        let sub1 = self.coerce_to_boolean(sub1, outer)?;
        let sub2 = self.between_pair(aexpr, not, cexpr, bexpr)?;
        let sub2 = self.coerce_to_boolean(sub2, outer)?;
        Ok(make_bool_expr(!inner_or, sub1, sub2))
    }

    /// One pair of comparisons of BETWEEN: `a >= low AND a <= high`, or
    /// `a < low OR a > high` with `not`.
    fn between_pair(&mut self, aexpr: &Expr, not: bool, low: &Expr, high: &Expr) -> Result<Expr> {
        let (first, second, name) = if not {
            ("<", ">", "OR")
        } else {
            (">=", "<=", "AND")
        };
        let cmp1 = self.between_comparison(first, aexpr, low)?;
        let cmp1 = self.coerce_to_boolean(cmp1, name)?;
        let cmp2 = self.between_comparison(second, aexpr, high)?;
        let cmp2 = self.coerce_to_boolean(cmp2, name)?;
        Ok(make_bool_expr(not, cmp1, cmp2))
    }

    /// One comparison of BETWEEN on copies of its operands.
    fn between_comparison(&mut self, opname: &str, left: &Expr, right: &Expr) -> Result<Expr> {
        // PostgreSQL transforms the operand again for this comparison. The
        // result differs from the typed operand only in a parameter that an
        // earlier comparison gave a type: its node has that type now.
        // FIXME(pg-typer-hooks): a call inside the operand that PostgreSQL
        // would resolve again with the type of the parameter keeps the
        // function of its first resolution. Typing the syntax of the operand
        // again replaces this.
        let (mut left, mut right) = (left.clone(), right.clone());
        self.refresh_params(&mut left);
        self.refresh_params(&mut right);
        self.transform_a_expr_op(&OperatorName::unqualified(opname), Some(left), right)
    }

    /// Gives each parameter node of `expr` that has no type the type that
    /// the statement found for the parameter since the node was made.
    fn refresh_params(&self, expr: &mut Expr) {
        self.refresh_coerced_param(expr);
        let mut visit = |child: &mut Expr| -> Result<()> {
            self.refresh_params(child);
            Ok(())
        };
        for_each_child_mut(expr, &mut visit).expect("the visitor does not fail");
    }

    /// [Parse::refresh_params] for the nodes that `coerce_type` changes in
    /// place: a parameter, also under COLLATE.
    fn refresh_coerced_param(&self, expr: &mut Expr) {
        let Expr::Typed(node) = expr else {
            return;
        };
        match &mut **node {
            Typed::Param {
                parameter,
                ty,
                collation,
            } if ty.id.0 == UNKNOWNOID => {
                let paramno = parameter.index.get() as usize;
                let known = self.params.types[paramno - 1];
                if known != UNKNOWNOID {
                    *ty = dialect_type(known, -1);
                    *collation = CollationId(self.get_typcollation(known));
                }
            }
            Typed::Collate { arg, .. } => self.refresh_coerced_param(arg),
            _ => {}
        }
    }

    /// `transformBoolExpr` for AND and OR.
    fn transform_bool_expr(&mut self, or: bool, left: Expr, right: Expr) -> Result<Expr> {
        let opname = if or { "OR" } else { "AND" };
        let left = self.coerce_to_boolean(left, opname)?;
        let right = self.coerce_to_boolean(right, opname)?;
        // PostgreSQL simplifies the arms of AND and OR from left to right
        // when it plans the statement (simplify_or_arguments and
        // simplify_and_arguments in clauses.c): after a constant TRUE of OR
        // or a constant FALSE of AND, it drops the other arms and never
        // computes them. The arm on the right has its types, so the errors
        // of typing it come first, as in PostgreSQL.
        //
        // FIXME(pg-const-fold): PostgreSQL also folds each call of an
        // immutable function with constant arguments before it looks at
        // the arm (eval_const_expressions), so `1 = 1 OR x` drops x and
        // `1/0 = 1 OR true` fails when the statement is planned. Here only
        // a written TRUE or FALSE on the left drops the arm on the right.
        // Folding calls needs the typer to run functions when it plans.
        if constant_bool(&left) == Some(or) && can_drop_arm(&right) {
            return Ok(left);
        }
        Ok(make_bool_expr(or, left, right))
    }

    /// The NullTest case of `transformExprRecurse`: a null test of a row
    /// tests each field. The argument can have any type, so it is not
    /// converted.
    fn transform_null_test(&mut self, arg: Expr, is_null: bool) -> Result<Expr> {
        if self.type_is_rowtype(self.expr_type(&arg)?)? {
            return Ok(typed(Typed::RowNullTest { arg, is_null }));
        }
        Ok(if is_null {
            Expr::IsNull(Box::new(arg))
        } else {
            Expr::NotNull(Box::new(arg))
        })
    }

    /// `transformCaseExpr`.
    fn transform_case_expr(
        &mut self,
        arg: Option<Expr>,
        whens: Vec<(Expr, Expr)>,
        defresult: Option<Expr>,
    ) -> Result<Expr> {
        let mut arg = arg;
        let mut placeholder = None;
        if let Some(test) = arg.take() {
            let mut test = test;
            // A test value with no type is text, as a string would be, so
            // that each `=` has an operand with a type.
            if self.expr_type(&test)? == UNKNOWNOID {
                test = self.coerce_to_common_type(test, TEXTOID, "CASE")?;
            }
            // The comparisons read the value as a placeholder, which must
            // have the collation of the value. So the value gets its
            // collations now.
            self.assign_expr_collations(&mut test)?;
            placeholder = Some(Typed::CaseTest {
                ty: dialect_type(self.expr_type(&test)?, self.expr_typmod(&test)?),
                collation: CollationId(self.expr_collation(&test)?),
            });
            arg = Some(test);
        }

        let mut newargs = Vec::with_capacity(whens.len());
        let mut results = Vec::with_capacity(whens.len());
        for (warg, wresult) in whens {
            // `CASE x WHEN y` is `CASE WHEN x = y`.
            let condition = match &placeholder {
                Some(placeholder) => self.transform_a_expr_op(
                    &OperatorName::unqualified("="),
                    Some(typed(placeholder.clone())),
                    warg,
                )?,
                None => warg,
            };
            newargs.push(self.coerce_to_boolean(condition, "CASE/WHEN")?);
            results.push(wresult);
        }

        // No ELSE is ELSE NULL.
        let defresult =
            defresult.unwrap_or_else(|| make_const(UNKNOWNOID, -1, INVALID_OID, Datum::Null));

        // The ELSE result is the first input of the common type, so that an
        // unknown-type ELSE does not decide it.
        let mut resulttypes = vec![self.expr_type(&defresult)?];
        for result in &results {
            resulttypes.push(self.expr_type(result)?);
        }
        let ptype = self.select_common_type(&resulttypes, Some("CASE"))?;
        assert!(oid_is_valid(ptype));
        let defresult = self.coerce_to_common_type(defresult, ptype, "CASE/ELSE")?;
        let mut whens = Vec::with_capacity(newargs.len());
        for (condition, result) in newargs.into_iter().zip(results) {
            let result = self.coerce_to_common_type(result, ptype, "CASE/WHEN")?;
            whens.push((condition, result));
        }
        Ok(typed(Typed::Case {
            ty: TypeId(ptype),
            collation: CollationId::NONE,
            arg,
            whens,
            default: Some(defresult),
        }))
    }

    /// `transformArrayExpr`: `ARRAY[elements]`. With `array_type`, the
    /// array is the operand of a cast to that type, and each element is cast
    /// to `element_type` with `typmod`. An element that is an `ARRAY[]` of
    /// the syntax is a sub-array and takes the same types.
    // The AST holds the elements of an array in this form.
    #[allow(clippy::vec_box)]
    fn transform_array_expr(
        &mut self,
        elements: Vec<Box<Expr>>,
        array_type: Oid,
        element_type: Oid,
        typmod: i32,
    ) -> Result<Expr> {
        let (mut array_type, mut element_type) = (array_type, element_type);
        let mut multidims = false;
        let mut newelems = Vec::with_capacity(elements.len());
        for e in elements {
            let newe = match *e {
                Expr::Array { elements } => {
                    let newe =
                        self.transform_array_expr(elements, array_type, element_type, typmod)?;
                    assert!(array_type == INVALID_OID || array_type == self.expr_type(&newe)?);
                    multidims = true;
                    newe
                }
                newe => {
                    // An element of an array type is a sub-array too. The
                    // types int2vector and oidvector are arrays that are
                    // used as scalars.
                    if !multidims {
                        let newetype = self.expr_type(&newe)?;
                        if newetype != INT2VECTOROID
                            && newetype != OIDVECTOROID
                            && self.type_is_array(newetype)
                        {
                            multidims = true;
                        }
                    }
                    newe
                }
            };
            newelems.push(newe);
        }

        let coerce_type;
        let coerce_hard;
        if oid_is_valid(array_type) {
            // The cast gives the type, and each element is cast to it.
            assert!(oid_is_valid(element_type));
            coerce_type = if multidims { array_type } else { element_type };
            coerce_hard = true;
        } else {
            if newelems.is_empty() {
                return Err(Error::new(
                    errcodes::ERRCODE_INDETERMINATE_DATATYPE,
                    "cannot determine type of empty array",
                )
                .with_hint(
                    "Explicitly cast to the desired type, for example ARRAY[]::integer[].",
                ));
            }
            // The elements give the type.
            let mut types = Vec::with_capacity(newelems.len());
            for newe in &newelems {
                types.push(self.expr_type(newe)?);
            }
            coerce_type = self.select_common_type(&types, Some("ARRAY"))?;
            if multidims {
                array_type = coerce_type;
                element_type = self.get_element_type(array_type);
                if !oid_is_valid(element_type) {
                    return Err(Error::new(
                        errcodes::ERRCODE_UNDEFINED_OBJECT,
                        format!(
                            "could not find element type for data type {}",
                            self.format_type_be(array_type)?
                        ),
                    ));
                }
            } else {
                element_type = coerce_type;
                array_type = self.get_array_type(element_type);
                if !oid_is_valid(array_type) {
                    return Err(Error::new(
                        errcodes::ERRCODE_UNDEFINED_OBJECT,
                        format!(
                            "could not find array type for data type {}",
                            self.format_type_be(element_type)?
                        ),
                    ));
                }
            }
            coerce_hard = false;
        }

        let mut newcoercedelems = Vec::with_capacity(newelems.len());
        for e in newelems {
            let newe = if coerce_hard {
                let etype = self.expr_type(&e)?;
                match self.coerce_to_target_type(
                    e,
                    etype,
                    coerce_type,
                    typmod,
                    CoercionContext::Explicit,
                    CoercionForm::ExplicitCast,
                )? {
                    Some(newe) => newe,
                    None => {
                        return Err(Error::new(
                            errcodes::ERRCODE_CANNOT_COERCE,
                            format!(
                                "cannot cast type {} to {}",
                                self.format_type_be(etype)?,
                                self.format_type_be(coerce_type)?
                            ),
                        ))
                    }
                }
            } else {
                self.coerce_to_common_type(e, coerce_type, "ARRAY")?
            };
            newcoercedelems.push(newe);
        }
        Ok(typed(Typed::Array {
            ty: TypeId(array_type),
            element: TypeId(element_type),
            elements: newcoercedelems,
            multidims,
            collation: CollationId::NONE,
        }))
    }

    /// The common part of `transformCoalesceExpr` and `transformMinMaxExpr`:
    /// the common type of `args`, and `args` converted to it. `name` names
    /// the construct in an error.
    fn coerce_to_common(&mut self, name: &str, args: Vec<Expr>) -> Result<(Oid, Vec<Expr>)> {
        let mut types = Vec::with_capacity(args.len());
        for arg in &args {
            types.push(self.expr_type(arg)?);
        }
        let common = self.select_common_type(&types, Some(name))?;
        let mut newcoercedargs = Vec::with_capacity(args.len());
        for arg in args {
            newcoercedargs.push(self.coerce_to_common_type(arg, common, name)?);
        }
        Ok((common, newcoercedargs))
    }

    /// `transformMinMaxExpr`. PostgreSQL finds the comparison function of
    /// the type when the executor starts (ExecInitExprRec); the typed node
    /// names it, so the lookup and its error are here.
    fn transform_min_max_expr(&mut self, greatest: bool, args: Vec<Expr>) -> Result<Expr> {
        let funcname = if greatest { "GREATEST" } else { "LEAST" };
        let (minmaxtype, args) = self.coerce_to_common(funcname, args)?;
        let cmp_proc = self.lookup_type_cache(minmaxtype)?.cmp_proc;
        if !oid_is_valid(cmp_proc) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify a comparison function for type {}",
                    self.format_type_be(minmaxtype)?
                ),
            ));
        }
        self.require_implementation(cmp_proc)?;
        Ok(typed(Typed::MinMax {
            greatest,
            ty: TypeId(minmaxtype),
            compare: FunctionId(cmp_proc),
            args,
            collation: CollationId::NONE,
            input_collation: CollationId::NONE,
        }))
    }

    /// `transformTypeCast`: `CAST(arg AS type_name)`. `arg` is typed, or is
    /// an `ARRAY[]` of the syntax whose elements are typed.
    fn transform_type_cast(&mut self, arg: Expr, type_name: &ast::Type) -> Result<Expr> {
        let (target_type, target_typmod) = self.typename_type_id_and_mod(type_name)?;
        // An ARRAY[] that is cast to an array type gets the element type of
        // the cast for its elements, and not their common type: an array of
        // constants with no type needs it, and so does an empty array.
        let expr = match arg {
            Expr::Array { elements } => {
                let mut target_base_typmod = target_typmod;
                let target_base_type =
                    self.get_base_type_and_typmod(target_type, &mut target_base_typmod)?;
                let element_type = self.get_element_type(target_base_type);
                if oid_is_valid(element_type) {
                    self.transform_array_expr(
                        elements,
                        target_base_type,
                        element_type,
                        target_base_typmod,
                    )?
                } else {
                    self.transform_array_expr(elements, INVALID_OID, INVALID_OID, -1)?
                }
            }
            arg => arg,
        };
        let input_type = self.expr_type(&expr)?;
        match self.coerce_to_target_type(
            expr,
            input_type,
            target_type,
            target_typmod,
            CoercionContext::Explicit,
            CoercionForm::ExplicitCast,
        )? {
            Some(result) => Ok(result),
            None => Err(Error::new(
                errcodes::ERRCODE_CANNOT_COERCE,
                format!(
                    "cannot cast type {} to {}",
                    self.format_type_be(input_type)?,
                    self.format_type_be(target_type)?
                ),
            )),
        }
    }

    /// `transformCollateClause`: `arg COLLATE collname`.
    fn transform_collate_clause(&mut self, arg: Expr, collname: &ast::Name) -> Result<Expr> {
        let argtype = self.expr_type(&arg)?;
        // A constant with no type takes the collation too: it becomes a
        // string.
        if !self.type_is_collatable(argtype) && argtype != UNKNOWNOID {
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "collations are not supported by type {}",
                    self.format_type_be(argtype)?
                ),
            ));
        }
        // FIXME(pg-search-path): the collation name has no schema in the
        // AST, so it is searched in the search path.
        let coll_oid = get_collation_oid(
            &*self.catalog,
            &*self.env,
            &self.path,
            QualifiedName::unqualified(collname.as_str()),
        )?;
        let ty = dialect_type(argtype, self.expr_typmod(&arg)?);
        Ok(typed(Typed::Collate {
            arg,
            ty,
            collation: CollationId(coll_oid),
        }))
    }

    /// The part of `transformSubLink` for ANY, ALL and IN: the comparison
    /// of `lefthand` with the columns of the subquery. `lefthand` is typed;
    /// a row compares each of its fields with one column. Each comparison
    /// has its collations.
    pub(super) fn sublink_test(
        &mut self,
        opname: &OperatorName,
        lefthand: Expr,
        columns: &[ValueType],
    ) -> Result<SubLinkTest> {
        let left_list = if is_row_expr(&lefthand) {
            row_args(lefthand)
        } else {
            vec![lefthand]
        };
        // The value of each column, as PostgreSQL's Param of the kind
        // PARAM_SUBLINK.
        let right_list: Vec<Expr> = columns
            .iter()
            .map(|column| {
                typed(Typed::CaseTest {
                    ty: column.ty,
                    collation: column.collation,
                })
            })
            .collect();
        if left_list.len() < right_list.len() {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "subquery has too many columns",
            ));
        }
        if left_list.len() > right_list.len() {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "subquery has too few columns",
            ));
        }
        let (mut columns, cmptype) = self.row_comparison_columns(opname, left_list, right_list)?;
        let any_column = match cmptype {
            None | Some(CompareType::Eq) => false,
            Some(CompareType::Ne) => true,
            Some(CompareType::Lt | CompareType::Le | CompareType::Ge | CompareType::Gt) => {
                return Err(row_compare_unsupported());
            }
        };
        for column in &mut columns {
            self.assign_expr_collations(column)?;
        }
        Ok(SubLinkTest {
            columns,
            any_column,
        })
    }
}

/// `transformSQLValueFunction`.
fn transform_sql_value_function(
    function: SqlValueFunction,
    precision: Option<i32>,
) -> Result<Expr> {
    let (type_oid, is_time, istz) = match function {
        SqlValueFunction::CurrentDate => (DATEOID, None, false),
        SqlValueFunction::CurrentTime => (TIMETZOID, Some(true), true),
        SqlValueFunction::CurrentTimestamp => (TIMESTAMPTZOID, Some(false), true),
        SqlValueFunction::LocalTime => (TIMEOID, Some(true), false),
        SqlValueFunction::LocalTimestamp => (TIMESTAMPOID, Some(false), false),
        SqlValueFunction::CurrentRole
        | SqlValueFunction::CurrentUser
        | SqlValueFunction::User
        | SqlValueFunction::SessionUser
        | SqlValueFunction::CurrentCatalog
        | SqlValueFunction::CurrentSchema => (NAMEOID, None, false),
    };
    let typmod = match (precision, is_time) {
        (None, _) => -1,
        (Some(typmod), Some(is_time)) => {
            // anytime_typmod_check and anytimestamp_typmod_check.
            let name = if is_time { "TIME" } else { "TIMESTAMP" };
            if typmod < 0 {
                return Err(Error::new(
                    errcodes::ERRCODE_INVALID_PARAMETER_VALUE,
                    format!(
                        "{name}({typmod}){} precision must not be negative",
                        if istz { " WITH TIME ZONE" } else { "" }
                    ),
                ));
            }
            // PostgreSQL warns that it reduces a larger precision. The
            // typer has no way to give a warning.
            typmod.min(MAX_TIME_PRECISION)
        }
        (Some(_), None) => {
            return Err(Error::internal(
                "a keyword function that has no precision got one",
            ))
        }
    };
    Ok(typed(Typed::SqlValueFunction {
        function,
        ty: dialect_type(type_oid, typmod),
    }))
}

/// The largest precision of a time or timestamp value
/// (`MAX_TIME_PRECISION` and `MAX_TIMESTAMP_PRECISION`).
const MAX_TIME_PRECISION: i32 = 6;

/// `exprIsNullConstant`: whether the statement writes the constant NULL.
// FIXME(pg-typer-hooks): PostgreSQL tests the syntax node. The typer gets
// the typed node, where `NULL::unknown` and `NULL` are the same constant. A
// test in name binding before it types the operand replaces this.
fn expr_is_null_constant(arg: &Expr) -> bool {
    matches!(
        as_typed(arg),
        Some(Typed::Const {
            value: Datum::Null,
            ty,
            ..
        }) if ty.id.0 == UNKNOWNOID
    )
}

/// `make_nulltest_from_distinct`: `arg IS DISTINCT FROM NULL` is
/// `arg IS NOT NULL`. The test is of the whole value, also for a row.
fn make_nulltest_from_distinct(arg: Expr, not_distinct: bool) -> Expr {
    if not_distinct {
        Expr::IsNull(Box::new(arg))
    } else {
        Expr::NotNull(Box::new(arg))
    }
}

/// `IsA(node, RowExpr)`.
fn is_row_expr(expr: &Expr) -> bool {
    matches!(as_typed(expr), Some(Typed::Row { .. }))
}

/// The fields of a RowExpr.
fn row_args(expr: Expr) -> Vec<Expr> {
    let Expr::Typed(node) = expr else {
        unreachable!("the caller checked that the node is a RowExpr");
    };
    let Typed::Row { args, .. } = *node else {
        unreachable!("the caller checked that the node is a RowExpr");
    };
    args
}

/// The parts of the OpExpr of an infix operator that `make_op` made.
fn op_parts(expr: Expr) -> (OperatorId, FunctionId, Expr, Expr, Oid) {
    let Expr::Typed(node) = expr else {
        unreachable!("make_op makes an operator node");
    };
    let Typed::Op {
        operator,
        function,
        mut args,
        result,
        ..
    } = *node
    else {
        unreachable!("make_op makes an operator node");
    };
    let right = args.pop().expect("an infix operator has two operands");
    let left = args.pop().expect("an infix operator has two operands");
    (operator, function, left, right, result.0)
}

/// `contain_vars_of_level(node, 0)`: whether `expr` reads a column of the
/// query that it is in.
// FIXME(pg-typer-contract): the typing context does not say which query a
// column belongs to, nor whether a subquery reads a column of this query.
// So a column of an outer query and every subquery count as reading a
// column. The only effect is on the form of an IN list: such an item is
// compared alone and not in the array.
fn contain_vars_of_level(expr: &Expr) -> bool {
    if matches!(expr, Expr::Column { .. } | Expr::SubqueryResult { .. }) {
        return true;
    }
    let mut found = false;
    for_each_child(expr, &mut |child| {
        found = found || contain_vars_of_level(child)
    });
    found
}

/// The refusal of a row comparison with `<`, `<=`, `>` or `>=`.
fn row_compare_unsupported() -> Error {
    // FIXME(pg-row-compare): PostgreSQL writes a RowCompareExpr with the
    // operator and the btree operator family of each pair of fields. The
    // typed tree has no RowCompareExpr node.
    Error::unsupported("row comparisons with <, <=, > and >= are not supported")
}

/// The value of `expr` when it is a constant of type boolean that is not
/// NULL.
fn constant_bool(expr: &Expr) -> Option<bool> {
    match as_typed(expr)? {
        Typed::Const {
            value: Datum::Integer(value),
            ty,
            ..
        } if ty.id == TypeId(BOOLOID) => Some(*value != 0),
        _ => None,
    }
}

/// Whether the arm `expr` of AND or OR can be dropped from the typed tree.
/// The engine planned each subquery, aggregate and window call that it
/// bound, and gave each parameter a type at its first use, so an arm with
/// one of them stays.
fn can_drop_arm(expr: &Expr) -> bool {
    match expr {
        Expr::Typed(node) => {
            let kind_can_drop = matches!(
                &**node,
                Typed::Const { .. }
                    | Typed::Func { .. }
                    | Typed::Op { .. }
                    | Typed::DistinctFrom { .. }
                    | Typed::NullIf { .. }
                    | Typed::ScalarArrayOp { .. }
                    | Typed::Relabel { .. }
                    | Typed::CoerceViaIo { .. }
                    | Typed::Collate { .. }
                    | Typed::Case { .. }
                    | Typed::CaseTest { .. }
                    | Typed::Coalesce { .. }
                    | Typed::MinMax { .. }
                    | Typed::BooleanTest { .. }
            );
            let mut children_can_drop = true;
            node.for_each_child(&mut |child| children_can_drop &= can_drop_arm(child));
            kind_can_drop && children_can_drop
        }
        Expr::Column { .. } => true,
        Expr::Binary(left, Operator::And | Operator::Or, right) => {
            can_drop_arm(left) && can_drop_arm(right)
        }
        Expr::Unary(UnaryOperator::Not, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) => {
            can_drop_arm(arg)
        }
        _ => false,
    }
}
