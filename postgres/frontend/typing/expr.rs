// Translated from PostgreSQL 18.4, src/backend/parser/parse_expr.c. See licenses/postgres-license.md.

//! Port of parse_expr.c: the type rules of each kind of expression node.
//!
//! The binder calls the typer on a node after its children are typed. So each function here
//! is the part of a PostgreSQL `transform*` function that runs after the children.

use std::cmp::Ordering;
use std::num::NonZeroU32;

use turso_ast::typed::{BooleanTest, SqlValueFunction, Strategy};
use turso_ast::{
    self as ast, CoercionForm, CollationId, ColumnTypes, Datum, Expr, FunctionId,
    InSubqueryColumnTest, Operator, OperatorId, OperatorName, SubqueryType, TypeId, Typed,
    UnaryOperator, Unresolved,
};
use turso_pg_catalog::PG_CATALOG_NAMESPACE;
use turso_pg_parser::errcodes;

use crate::functions::anytime_typmod_check;
use crate::functions::anytimestamp_typmod_check;
use crate::functions::error::Report;
use crate::functions::lsyscache::{
    builtin_relation_attributes, existing_type_row, format_type_be, get_array_type,
    get_base_type_and_typmod, get_element_type, lookup_type_cache, type_is_array, type_is_rowtype,
    BOOLOID, BTORDER_PROC, BTREE_AM_OID, BT_EQUAL_STRATEGY_NUMBER,
    BT_GREATER_EQUAL_STRATEGY_NUMBER, BT_GREATER_STRATEGY_NUMBER, BT_LESS_EQUAL_STRATEGY_NUMBER,
    BT_LESS_STRATEGY_NUMBER, DATEOID, INT2VECTOROID, NAMEOID, OIDVECTOROID, RECORDOID, TEXTOID,
    TIMEOID, TIMESTAMPOID, TIMESTAMPTZOID, TIMETZOID, UNKNOWNOID,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{AmopRow, Oid};
use crate::typing::coerce::CoercionContext;
use crate::typing::func::FuncDetailCode;
use crate::typing::namespace::{get_collation_oid, QualifiedName};
use crate::typing::nodes::{
    as_typed, dialect_type, expression_returns_set, for_each_child, for_each_child_mut,
    make_bool_const, make_bool_expr, make_const_node, make_not, typed,
};
use crate::typing::oids::*;
use crate::typing::typer::ParseState;
use turso_core::dialect::FunctionVolatility;
use turso_core::{LimboError, Result};

/// What an operator means in a btree operator family. Ordered as PostgreSQL's `CompareType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CompareType {
    Lt = 1,
    Le = 2,
    Eq = 3,
    Ge = 4,
    Gt = 5,
    Ne = 6,
}

impl CompareType {
    /// The order that a row comparison with this meaning tests, such as `Less` for `<`.
    /// None for `=` and `<>`, which test each pair of fields.
    fn row_order(self) -> Option<Strategy> {
        match self {
            CompareType::Lt => Some(Strategy::Less),
            CompareType::Le => Some(Strategy::LessEqual),
            CompareType::Ge => Some(Strategy::GreaterEqual),
            CompareType::Gt => Some(Strategy::Greater),
            CompareType::Eq | CompareType::Ne => None,
        }
    }
}

/// What an operator means in one btree family (`OpIndexInterpretation`).
/// Example: `<` on int4 is `Lt` in the family `integer_ops`.
#[derive(Debug, Clone, Copy)]
struct OpIndexInterpretation {
    cmptype: CompareType,
    opfamily_id: Oid,
    oplefttype: Oid,
    oprighttype: Oid,
}

impl OpIndexInterpretation {
    fn new(cmptype: CompareType, amop: &AmopRow) -> Self {
        Self {
            cmptype,
            opfamily_id: amop.amopfamily,
            oplefttype: amop.amoplefttype,
            oprighttype: amop.amoprighttype,
        }
    }
}

/// The result of [ParseState::row_comparison_columns]: the comparison of each pair of fields,
/// and for two or more pairs the btree meaning that all operators share and the btree families
/// of each operator.
type RowComparisonColumns = (
    Vec<Expr>,
    Option<(CompareType, Vec<Vec<OpIndexInterpretation>>)>,
);

/// The result of [ParseState::sublink_comparisons]: the test of each pair of a field and a
/// subquery column, and how these tests give the test of the row. With
/// [ast::SubqueryColumnTests::Order], each test comes with the comparison function of its pair.
type SublinkComparisons = (Vec<(Expr, Option<FunctionId>)>, ast::SubqueryColumnTests);

impl ParseState<'_> {
    /// Port of `transformExprRecurse` for one node whose children are typed.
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
            // DEFAULT gets its type later, from the column that it is assigned to.
            Expr::Column { .. } | Expr::RowId { .. } | Expr::Typed(_) | Expr::Default => Ok(expr),
            Expr::SubqueryResult {
                subquery_id,
                lhs: Some(lhs),
                not_in,
                query_type: SubqueryType::In { tests, .. },
            } => {
                assert!(tests.is_empty(), "a subquery comparison is typed once");
                let equals = OperatorName::unqualified("=");
                let (lhs, query_type) =
                    self.transform_any_all_sublink(&equals, false, *lhs, subquery_id)?;
                Ok(Expr::SubqueryResult {
                    subquery_id,
                    lhs: Some(Box::new(lhs)),
                    not_in,
                    query_type,
                })
            }
            Expr::SubqueryResult { lhs: Some(_), .. } => {
                unreachable!("only an IN subquery has a left side")
            }
            Expr::SubqueryResult {
                subquery_id,
                lhs: None,
                query_type: SubqueryType::Array { .. },
                ..
            } => self.transform_array_sublink(subquery_id, expr),
            // EXISTS is boolean, and a scalar subquery has the type of its column.
            Expr::SubqueryResult { lhs: None, .. } => Ok(expr),
            Expr::Parenthesized(mut exprs) if exprs.len() == 1 => {
                Ok(*exprs.pop().expect("the list has one expression"))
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
                self.transform_a_expr_distinct(*left, *right, false)
            }
            Expr::Binary(left, Operator::IsNot, right) => {
                self.transform_a_expr_distinct(*left, *right, true)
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
                let type_name = type_name.expect("PostgreSQL's grammar gives each cast a type");
                self.transform_type_cast(*expr, &type_name)
            }
            Expr::Collate(arg, collname) => self.transform_collate_clause(*arg, &collname),
            other => {
                let name: &'static str = (&other).into();
                Err(Report::unsupported(format!("the expression {name} is not supported")).into())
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
            } => self.make_scalar_array_op(&name, !all, left, right),
            Unresolved::QuantifiedSubLink {
                name,
                all,
                left,
                subquery,
            } => self.transform_quantified_sublink(&name, all, left, subquery),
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
            Unresolved::Array(elements) => {
                self.transform_array_expr(elements, INVALID_OID, INVALID_OID, -1)
            }
            Unresolved::Row(args) => {
                if args.len() > MAX_TUPLE_ATTRIBUTE_NUMBER {
                    return Err(Report::new(
                        errcodes::ERRCODE_TOO_MANY_COLUMNS,
                        format!(
                            "ROW expressions can have at most {MAX_TUPLE_ATTRIBUTE_NUMBER} entries"
                        ),
                    )
                    .into());
                }
                // Without a cast, a row has the type record: `pg_typeof(ROW(1, 2))` is record.
                Ok(typed(Typed::Row {
                    args,
                    ty: TypeId(RECORDOID),
                    format: CoercionForm::ImplicitCast,
                }))
            }
            Unresolved::WholeRow(row) => self.transform_whole_row_ref(row),
            Unresolved::BitString(text) => self.make_bit_string_const(&text),
            Unresolved::SqlValueFunction {
                function,
                precision,
            } => transform_sql_value_function(function, precision),
            Unresolved::FieldSelect { base, field } => self.transform_field_selection(base, &field),
            Unresolved::Subscript { base, indices } => {
                self.transform_container_subscripts(base, indices)
            }
            Unresolved::SqlSyntaxCall(mut call) => {
                // The binder can inline a SQL function's body here. Printers read the
                // tree with inlining off, so mark the call as SQL syntax.
                if let Expr::Typed(typed) = &mut call {
                    if let Typed::Func { format, .. } = &mut **typed {
                        *format = CoercionForm::SqlSyntax;
                    }
                }
                Ok(call)
            }
            Unresolved::ArraySubLink(_) => {
                unreachable!("the binder replaces an ARRAY sublink with the result of its subquery")
            }
        }
    }

    /// `transformWholeRowRef` with `makeWholeRowVar`: the row of a table of the query as one
    /// value. Example: `t` in `SELECT to_json(t) FROM t`.
    fn transform_whole_row_ref(&mut self, mut row: ast::WholeRow) -> Result<Expr> {
        refuse_row_in_stored_expression(&row)?;
        let mut colnames = None;
        let ty = match &row.source {
            // FIXME(pg-composite): the catalog of the typer has the relations of the main database
            // only, so a table that the engine stores for itself has no row type. A pg_class row
            // for each stored table replaces this refusal.
            ast::RowSource::Stored(stored) => {
                // The engine sees a row that an outer join left out by its row id.
                assert!(
                    row.row_id.is_some(),
                    "each table of a user has a row id: the frontend refuses a table without one"
                );
                self.catalog
                    .reltype_of_stored_table(stored)
                    .ok_or_else(|| {
                        Report::unsupported(format!(
                            "a reference to the row of \"{}\" is not supported",
                            stored.name
                        ))
                    })?
            }
            // The value of a function that returns no row type is the value of its one column.
            ast::RowSource::Function(TypeId(ty)) if !type_is_rowtype(self, *ty)? => {
                assert_eq!(
                    row.fields.len(),
                    1,
                    "a function gives a scalar in one column"
                );
                return Ok(row.fields.remove(0));
            }
            // FIXME(pg-composite): makeWholeRowVar gives the row of a view the row type of the view.
            // No statement of tursopg makes a view. CREATE VIEW needs a pg_type row for the view,
            // and a RowSource that tells the view from a subquery.
            ast::RowSource::Function(TypeId(RECORDOID)) | ast::RowSource::Query => {
                colnames = Some(row.colnames);
                RECORDOID
            }
            ast::RowSource::Virtual(name) => {
                let (reltype, fields) = self.row_of_catalog(name, &row.fields, &row.colnames)?;
                row.fields = fields;
                reltype
            }
            // FIXME(pg-composite): makeWholeRowVar gives the row of a function with a named row
            // type that type. The session has the columns of the row type of a table only
            // (CatalogLookup::relation_attributes). A catalog with the pg_attribute rows of each
            // relation replaces this refusal.
            ast::RowSource::Function(_) => {
                return Err(Report::unsupported(
                    "a reference to the row of a function that returns a named row type is not supported",
                )
                .into());
            }
        };
        Ok(typed(Typed::WholeRow {
            table: row.table,
            row_id: row.row_id,
            fields: row.fields,
            colnames,
            ty: TypeId(ty),
        }))
    }

    /// `makeWholeRowVar` for the catalog `name`, such as `pg_class`: the row type of the catalog,
    /// and those of `fields`, with the names `colnames`, that are its columns.
    fn row_of_catalog(
        &self,
        name: &str,
        fields: &[Expr],
        colnames: &[String],
    ) -> Result<(Oid, Vec<Expr>)> {
        // FIXME(pg-composite): the built-in rows of pg_type have no row type for a view of
        // information_schema, and a catalog can have fewer columns here than in PostgreSQL. A
        // pg_type row and a pg_attribute row for each relation and column replace this refusal.
        // Example: `SELECT to_json(x) FROM information_schema.tables x`.
        let refused = || {
            LimboError::from(Report::unsupported(format!(
                "a reference to the row of the catalog {name} is not supported"
            )))
        };
        let reltype = self
            .catalog
            .type_by_name(name, PG_CATALOG_NAMESPACE)
            .ok_or_else(refused)?;
        let relid = existing_type_row(self, reltype)?.typrelid;
        let attributes = builtin_relation_attributes(relid);
        if attributes.is_empty() {
            return Err(refused());
        }
        let mut row = Vec::with_capacity(attributes.len());
        for attribute in &attributes {
            let index = colnames
                .iter()
                .position(|column| *column == attribute.attname)
                .ok_or_else(refused)?;
            if self.expr_type(&fields[index])? != attribute.atttypid {
                return Err(refused());
            }
            row.push(fields[index].clone());
        }
        Ok((reltype, row))
    }

    /// Port of the column case of `ParseFuncOrColumn`, with `ParseComplexProjection` and
    /// `unknown_attribute`: `(base).field`. PostgreSQL makes a field of the row of a table of the
    /// query the plain column, so `(t).a` is `t.a`.
    fn transform_field_selection(&mut self, base: Expr, field: &str) -> Result<Expr> {
        let mut row_name = None;
        let base = if let Expr::Unresolved(node) = base {
            let Unresolved::WholeRow(mut row) = *node else {
                unreachable!("the binder typed the value {node:?}");
            };
            refuse_row_in_stored_expression(&row)?;
            let has_fields = match row.source {
                ast::RowSource::Function(TypeId(ty)) => type_is_rowtype(self, ty)?,
                ast::RowSource::Stored(_) | ast::RowSource::Query | ast::RowSource::Virtual(_) => {
                    true
                }
            };
            if has_fields {
                let mut found = (0..row.colnames.len()).filter(|&i| row.colnames[i] == field);
                match (found.next(), found.next()) {
                    (Some(_), Some(_)) => {
                        return Err(Report::new(
                            errcodes::ERRCODE_AMBIGUOUS_COLUMN,
                            format!("column reference \"{field}\" is ambiguous"),
                        )
                        .into())
                    }
                    (Some(index), None) => return Ok(row.fields.swap_remove(index)),
                    (None, _) => row_name = Some(row.refname.clone()),
                }
            }
            self.transform_whole_row_ref(row)?
        } else {
            base
        };
        let base_type = self.expr_type(&base)?;
        // FIXME(pg-field-select): PostgreSQL calls the function `field` with the value, so
        // `(t).row_to_json` is `row_to_json(t)`. The binder resolves only a call node, so the
        // typer cannot return a call here. A binder that types a call which the typer writes
        // replaces this refusal.
        let function = self.func_get_detail(
            QualifiedName::unqualified(field),
            Some(&base),
            &[base_type],
            true,
        )?;
        if !matches!(
            function.code,
            FuncDetailCode::NotFound | FuncDetailCode::Multiple
        ) {
            return Err(Report::unsupported(format!(
                "a call of the function {field} that is written as the field of a value is not supported"
            ))
            .into());
        }
        if let Some(table) = row_name {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_COLUMN,
                format!("column {table}.{field} does not exist"),
            )
            .into());
        }
        if type_is_rowtype(self, base_type)? {
            // FIXME(pg-field-select): PostgreSQL reads the field of a computed row with a
            // FieldSelect node. The typed tree has none. Example: `(ROW(1, 2)).f1`.
            return Err(Report::unsupported(
                "the selection of a field of a composite value is not supported",
            )
            .into());
        }
        Err(Report::new(
            errcodes::ERRCODE_WRONG_OBJECT_TYPE,
            format!(
                "column notation .{field} applied to type {}, which is not a composite type",
                format_type_be(self, base_type)?
            ),
        )
        .into())
    }

    /// Port of the ARRAY_SUBLINK case of `transformSubLink`. Returns an array of the column's
    /// type. Example: `ARRAY(SELECT 1)` is int4[].
    fn transform_array_sublink(
        &mut self,
        subquery_id: ast::TableInternalId,
        subquery: Expr,
    ) -> Result<Expr> {
        let columns = self.cx.subquery_columns(subquery_id);
        let [column] = columns.as_slice() else {
            return Err(Report::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "subquery must return only one column",
            )
            .into());
        };
        let element_type = column.ty.id.0;
        let array_type = self.get_promoted_array_type(element_type)?;
        if !oid_is_valid(array_type) {
            return Err(self.no_array_type(element_type)?);
        }
        Ok(typed(Typed::ArraySubLink {
            subquery,
            ty: TypeId(array_type),
            collation: CollationId::NONE,
        }))
    }

    /// Port of `transformAExprOp`.
    fn transform_a_expr_op(
        &mut self,
        name: &OperatorName,
        lexpr: Option<Expr>,
        rexpr: Expr,
    ) -> Result<Expr> {
        if let Some(lexpr) = &lexpr {
            if is_row_expr(lexpr) {
                if let Some(columns) = rexpr.row_subquery_columns() {
                    // A ROWCOMPARE SubLink compares the row with the subquery's columns as with
                    // a row constructor: `(a, b) < (SELECT 1, 2)` is like `(a, b) < (1, 2)`.
                    let largs = row_args(lexpr.clone());
                    check_sublink_column_count(largs.len(), columns.len())?;
                    return self.make_row_comparison_op(name, largs, columns.collect());
                }
                if is_row_expr(&rexpr) {
                    let (largs, rargs) = (row_args(lexpr.clone()), row_args(rexpr));
                    return self.make_row_comparison_op(name, largs, rargs);
                }
            }
        }
        self.make_op(name, lexpr, rexpr)
    }

    /// `left name ANY (subquery)` or `left name ALL (subquery)`, except `= ANY` with no schema on
    /// the operator, which is an IN.
    fn transform_quantified_sublink(
        &mut self,
        name: &OperatorName,
        all: bool,
        left: Expr,
        subquery: Expr,
    ) -> Result<Expr> {
        let Expr::SubqueryResult { subquery_id, .. } = subquery else {
            // In the condition of a policy, the one value of `(SELECT value)` is here. ANY and ALL
            // of one row are the comparison with that row.
            let (mut comparisons, _) = self.sublink_comparisons(name, left, vec![subquery])?;
            return Ok(comparisons.remove(0).0);
        };
        let (lhs, query_type) = self.transform_any_all_sublink(name, all, left, subquery_id)?;
        if self.can_change_between_subquery_rows(&lhs)? {
            // FIXME(pg-subplan): PostgreSQL computes the left side again for each row that it
            // compares. Core computes it once and compares it with each different row. A scan of
            // all rows that computes the left side for each one would replace this.
            return Err(Report::unsupported(
                "a volatile function on the left of ANY or ALL of a subquery is not supported, except with = ANY",
            )
            .into());
        }
        Ok(Expr::SubqueryResult {
            subquery_id,
            lhs: Some(Box::new(lhs)),
            // When the subquery has no row, ALL is true, as NOT IN is.
            not_in: all,
            query_type,
        })
    }

    /// Port of the ANY_SUBLINK and ALL_SUBLINK part of `transformSubLink`, for `lhs opname ANY
    /// (subquery)`, or ALL with `all`. IN and NOT IN use the tests of `= ANY`.
    /// Returns `lhs` converted for the operator, and the [SubqueryType::In] with the tests.
    fn transform_any_all_sublink(
        &mut self,
        opname: &OperatorName,
        all: bool,
        lhs: Expr,
        subquery_id: ast::TableInternalId,
    ) -> Result<(Expr, SubqueryType)> {
        // PostgreSQL reads each column as a PARAM_SUBLINK Param. Core reads it as this CaseTest,
        // and a cast can wrap it. Example: in `1.5 IN (SELECT int4col ..)`, numeric(CaseTest).
        let columns = self
            .cx
            .subquery_columns(subquery_id)
            .into_iter()
            .map(|column| {
                typed(Typed::CaseTest {
                    ty: column.ty,
                    collation: column.collation,
                })
            })
            .collect();
        let is_row = is_row_expr(&lhs);
        let (comparisons, column_tests) = self.sublink_comparisons(opname, lhs, columns)?;
        let mut lefts = Vec::with_capacity(comparisons.len());
        let mut tests = Vec::with_capacity(comparisons.len());
        for (mut comparison, compare) in comparisons {
            self.assign_expr_collations(&mut comparison)?;
            let (operator, function, left, value, _, input_collation) = op_parts(comparison);
            lefts.push(left);
            tests.push(InSubqueryColumnTest {
                operator,
                // A test of the order calls the comparison function of the pair.
                function: compare.unwrap_or(function),
                input_collation,
                value,
            });
        }
        let lhs = if is_row {
            typed(Typed::Row {
                args: lefts,
                ty: TypeId(RECORDOID),
                format: CoercionForm::ImplicitCast,
            })
        } else {
            lefts
                .pop()
                .expect("one comparison for a left side that is not a row")
        };
        let query_type = SubqueryType::In {
            cursor_id: 0,
            affinity_str: Default::default(),
            tests,
            scan: false,
            row_test: ast::SubqueryRowTest {
                columns: column_tests,
                all_rows: all,
            },
        };
        Ok((lhs, query_type))
    }

    /// Whether `expr`, on the left of ANY or ALL of a subquery, can have different values for two
    /// rows of the subquery in PostgreSQL, as `nextval('s')` has. Unlike
    /// `contain_volatile_functions`, this skips what is computed once before the comparison:
    /// aggregates, and a subquery that reads no column of the queries around it.
    fn can_change_between_subquery_rows(&self, expr: &Expr) -> Result<bool> {
        match expr {
            Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. } => {
                unreachable!("name binding types or refuses each call before the node around it")
            }
            Expr::SubqueryResult { subquery_id, .. }
                if !self.cx.subquery_outer_tables(*subquery_id).is_empty()
                    && self.cx.subquery_calls_volatile_function(*subquery_id) =>
            {
                return Ok(true);
            }
            Expr::Typed(node) => match node.as_ref() {
                Typed::Aggregate { .. } => return Ok(false),
                // A CoerceViaIo names no function. The input and output functions of its types
                // are stable or immutable.
                node => {
                    for function in node.functions() {
                        if self.function_info(*function)?.volatility == FunctionVolatility::Volatile
                        {
                            return Ok(true);
                        }
                    }
                }
            },
            _ => {}
        }
        let mut found = Ok(false);
        for_each_child(expr, &mut |child| {
            if matches!(found, Ok(false)) {
                found = self.can_change_between_subquery_rows(child);
            }
        });
        found
    }

    /// Port of `transformAExprDistinct`. `distinct` is true for IS DISTINCT FROM.
    fn transform_a_expr_distinct(
        &mut self,
        lexpr: Expr,
        rexpr: Expr,
        distinct: bool,
    ) -> Result<Expr> {
        // Comparing with a NULL constant is a null test, as the standard says.
        // Example: `x IS DISTINCT FROM NULL` becomes `x IS NOT NULL`.
        if expr_is_null_constant(&rexpr) {
            return Ok(make_nulltest_from_distinct(lexpr, distinct));
        }
        if expr_is_null_constant(&lexpr) {
            return Ok(make_nulltest_from_distinct(rexpr, distinct));
        }
        let opname = OperatorName::unqualified("=");
        let result = if is_row_expr(&lexpr) && is_row_expr(&rexpr) {
            self.make_row_distinct_op(&opname, row_args(lexpr), row_args(rexpr))?
        } else {
            self.make_distinct_op(&opname, lexpr, rexpr)?
        };
        Ok(if distinct { result } else { make_not(result) })
    }

    /// Port of `make_distinct_op`.
    fn make_distinct_op(
        &mut self,
        opname: &OperatorName,
        ltree: Expr,
        rtree: Expr,
    ) -> Result<Expr> {
        let (operator, function, left, right, result, _) =
            op_parts(self.make_op(opname, Some(ltree), rtree)?);
        if result != BOOLOID {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                "IS DISTINCT FROM requires = operator to yield boolean",
            )
            .into());
        }
        Ok(typed(Typed::DistinctFrom {
            operator,
            function,
            left,
            right,
            input_collation: CollationId::NONE,
        }))
    }

    /// Port of `make_row_distinct_op`: rows are distinct when one pair of fields is.
    fn make_row_distinct_op(
        &mut self,
        opname: &OperatorName,
        largs: Vec<Expr>,
        rargs: Vec<Expr>,
    ) -> Result<Expr> {
        if largs.len() != rargs.len() {
            return Err(Report::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "unequal number of entries in row expressions",
            )
            .into());
        }
        let mut result: Option<Expr> = None;
        for (larg, rarg) in largs.into_iter().zip(rargs) {
            let cmp = self.make_distinct_op(opname, larg, rarg)?;
            result = Some(match result {
                None => cmp,
                Some(result) => make_bool_expr(true, result, cmp),
            });
        }
        Ok(result.unwrap_or_else(|| make_bool_const(false)))
    }

    /// Port of `make_row_comparison_op`.
    fn make_row_comparison_op(
        &mut self,
        opname: &OperatorName,
        largs: Vec<Expr>,
        rargs: Vec<Expr>,
    ) -> Result<Expr> {
        let (mut opexprs, interpretation) = self.row_comparison_columns(opname, largs, rargs)?;
        let Some((cmptype, opinfo_lists)) = interpretation else {
            return Ok(opexprs.remove(0));
        };
        let Some(strategy) = cmptype.row_order() else {
            // `=` needs every pair equal. `<>` needs one pair not equal.
            let or = cmptype == CompareType::Ne;
            let mut opexprs = opexprs.into_iter();
            let first = opexprs.next().expect("more than one comparison");
            return Ok(opexprs.fold(first, |result, cmp| make_bool_expr(or, result, cmp)));
        };
        let nopers = opexprs.len();
        let mut operators = Vec::with_capacity(nopers);
        let mut compares = Vec::with_capacity(nopers);
        let mut left = Vec::with_capacity(nopers);
        let mut right = Vec::with_capacity(nopers);
        for (opexpr, opinfos) in opexprs.into_iter().zip(opinfo_lists) {
            compares.push(self.row_compare_function(cmptype, opinfos)?);
            let (operator, _, larg, rarg, _, _) = op_parts(opexpr);
            operators.push(operator);
            left.push(larg);
            right.push(rarg);
        }
        Ok(typed(Typed::RowCompare {
            strategy,
            operators,
            compares,
            // Placeholders. Collation assignment sets the collation of each pair.
            input_collations: vec![CollationId::NONE; nopers],
            left,
            right,
        }))
    }

    /// The comparison function of one pair of fields of a row comparison that tests an order,
    /// such as `<`. It is the comparison function of the first btree family that lists the
    /// operator of the pair with the meaning `cmptype`, as in PostgreSQL (ExecInitExprRec).
    /// - `opinfos`: what the operator of the pair means in each btree family.
    fn row_compare_function(
        &self,
        cmptype: CompareType,
        opinfos: Vec<OpIndexInterpretation>,
    ) -> Result<FunctionId> {
        let opinfo = opinfos
            .into_iter()
            .find(|opinfo| opinfo.cmptype == cmptype)
            .expect("each operator has the common meaning");
        let proc = self.get_opfamily_proc(
            opinfo.opfamily_id,
            opinfo.oplefttype,
            opinfo.oprighttype,
            BTORDER_PROC,
        );
        if !oid_is_valid(proc) {
            return Err(Report::internal(format!(
                "missing support function {BTORDER_PROC}({},{}) in opfamily {}",
                opinfo.oplefttype, opinfo.oprighttype, opinfo.opfamily_id
            ))
            .into());
        }
        Ok(FunctionId(proc))
    }

    /// Types the comparison of each pair of fields (the first part of `make_row_comparison_op`).
    /// For two or more pairs, also returns the btree meaning that all operators share, such as
    /// `<`, and the btree families of each operator.
    fn row_comparison_columns(
        &mut self,
        opname: &OperatorName,
        largs: Vec<Expr>,
        rargs: Vec<Expr>,
    ) -> Result<RowComparisonColumns> {
        let nopers = largs.len();
        if nopers != rargs.len() {
            return Err(Report::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                "unequal number of entries in row expressions",
            )
            .into());
        }
        if nopers == 0 {
            return Err(Report::unsupported("cannot compare rows of zero length").into());
        }
        let mut opexprs = Vec::with_capacity(nopers);
        for (larg, rarg) in largs.into_iter().zip(rargs) {
            let cmp = self.make_op(opname, Some(larg), rarg)?;
            let Some(Typed::Op { result, .. }) = as_typed(&cmp) else {
                unreachable!("make_op makes an operator node");
            };
            if result.0 != BOOLOID {
                return Err(Report::new(
                    errcodes::ERRCODE_DATATYPE_MISMATCH,
                    format!(
                        "row comparison operator must yield type boolean, not type {}",
                        format_type_be(self, result.0)?
                    ),
                )
                .into());
            }
            if expression_returns_set(&cmp) {
                return Err(Report::new(
                    errcodes::ERRCODE_DATATYPE_MISMATCH,
                    "row comparison operator must not return a set",
                )
                .into());
            }
            opexprs.push(cmp);
        }
        if nopers == 1 {
            return Ok((opexprs, None));
        }
        // All operators must mean the same: all `=`, all `<>`, or all the same inequality.
        let mut cmptypes: Option<Vec<CompareType>> = None;
        let mut opinfo_lists = Vec::with_capacity(nopers);
        for cmp in &opexprs {
            let Some(Typed::Op { operator, .. }) = as_typed(cmp) else {
                unreachable!("make_op makes an operator node");
            };
            let opinfos = self.get_op_index_interpretation(operator.0)?;
            let this_cmptypes: Vec<CompareType> =
                opinfos.iter().map(|opinfo| opinfo.cmptype).collect();
            cmptypes = Some(match cmptypes {
                None => this_cmptypes,
                Some(cmptypes) => cmptypes
                    .into_iter()
                    .filter(|cmptype| this_cmptypes.contains(cmptype))
                    .collect(),
            });
            opinfo_lists.push(opinfos);
        }
        let Some(cmptype) = cmptypes.unwrap_or_default().into_iter().min() else {
            return Err(Report::unsupported(format!(
                "could not determine interpretation of row comparison operator {}",
                opname.name
            ))
            .hint("Row comparison operators must be associated with btree operator families.")
            .into());
        };
        Ok((opexprs, Some((cmptype, opinfo_lists))))
    }

    /// Port of `get_op_index_interpretation`.
    fn get_op_index_interpretation(&self, opno: Oid) -> Result<Vec<OpIndexInterpretation>> {
        let mut result = Vec::new();
        for amop in self.catalog.amops_of_operator(opno) {
            if amop.amopmethod != BTREE_AM_OID {
                continue;
            }
            let cmptype = match amop.amopstrategy {
                BT_LESS_STRATEGY_NUMBER => CompareType::Lt,
                BT_LESS_EQUAL_STRATEGY_NUMBER => CompareType::Le,
                BT_EQUAL_STRATEGY_NUMBER => CompareType::Eq,
                BT_GREATER_EQUAL_STRATEGY_NUMBER => CompareType::Ge,
                BT_GREATER_STRATEGY_NUMBER => CompareType::Gt,
                _ => continue,
            };
            result.push(OpIndexInterpretation::new(cmptype, &amop));
        }
        if result.is_empty() {
            let op_negator = self.operator_row(opno)?.oprnegate;
            if oid_is_valid(op_negator) {
                for amop in self.catalog.amops_of_operator(op_negator) {
                    if amop.amopmethod == BTREE_AM_OID
                        && amop.amopstrategy == BT_EQUAL_STRATEGY_NUMBER
                    {
                        result.push(OpIndexInterpretation::new(CompareType::Ne, &amop));
                    }
                }
            }
        }
        Ok(result)
    }

    /// Port of `transformAExprNullIf`.
    fn transform_a_expr_null_if(&mut self, lexpr: Expr, rexpr: Expr) -> Result<Expr> {
        let opname = OperatorName::unqualified("=");
        let (operator, function, left, right, result, _) =
            op_parts(self.make_op(&opname, Some(lexpr), rexpr)?);
        if result != BOOLOID {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                "NULLIF requires = operator to yield boolean",
            )
            .into());
        }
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

    /// Port of `transformAExprIn`.
    fn transform_a_expr_in(&mut self, lexpr: Expr, not: bool, rexprs: Vec<Expr>) -> Result<Expr> {
        let opname = OperatorName::unqualified(if not { "<>" } else { "=" });
        let use_or = !not;
        let mut lexpr = lexpr;

        // Constant items go into one array and one ScalarArrayOpExpr. An item that reads a
        // column is compared alone, so the planner can use an index for it.
        // Example: `x IN (1, 2, y)` becomes `x = ANY (ARRAY[1, 2]) OR x = y`.
        let has_var: Vec<bool> = rexprs
            .iter()
            .map(|rexpr| contain_vars_of_level(self.cx, rexpr))
            .collect();
        let nonvars = has_var.iter().filter(|has_var| !**has_var).count();

        let mut result: Option<Expr> = None;
        let mut rest = rexprs;
        if nonvars > 1 {
            let mut all_types = vec![self.expr_type(&lexpr)?];
            for (rexpr, has_var) in rest.iter().zip(&has_var) {
                if !has_var {
                    all_types.push(self.expr_type(rexpr)?);
                }
            }
            let mut scalar_type = self.select_common_type(&all_types, None)?;
            // A type of the right category can still fail to accept every input.
            if oid_is_valid(scalar_type) && !self.verify_common_type(scalar_type, &all_types)? {
                scalar_type = INVALID_OID;
            }
            let array_type = if oid_is_valid(scalar_type) && scalar_type != RECORDOID {
                get_array_type(self, scalar_type)?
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
                // PostgreSQL types an untyped parameter inside the array comparison's node.
                // The comparisons below copy that node, so give them the new type.
                self.refresh_coerced_param(&mut lexpr);
                rest = rvars;
            }
        }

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
        Ok(result.expect("PostgreSQL's grammar gives IN at least one value"))
    }

    /// Port of `transformAExprBetween`.
    fn transform_a_expr_between(
        &mut self,
        aexpr: &Expr,
        not: bool,
        symmetric: bool,
        bexpr: &Expr,
        cexpr: &Expr,
    ) -> Result<Expr> {
        // BETWEEN is `a >= b AND a <= c`. NOT BETWEEN is `a < b OR a > c`.
        let inner_or = not;
        let sub1 = self.between_pair(aexpr, not, bexpr, cexpr)?;
        if !symmetric {
            return Ok(sub1);
        }
        let outer = if inner_or { "AND" } else { "OR" };
        let sub1 = self.coerce_to_boolean(sub1, outer)?;
        let sub2 = self.between_pair(aexpr, not, cexpr, bexpr)?;
        let sub2 = self.coerce_to_boolean(sub2, outer)?;
        Ok(make_bool_expr(!inner_or, sub1, sub2))
    }

    /// Returns `a >= low AND a <= high`, or `a < low OR a > high` with `not`.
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

    fn between_comparison(&mut self, opname: &str, left: &Expr, right: &Expr) -> Result<Expr> {
        // FIXME(pg-typer-hooks): PostgreSQL types the operand again here. A call inside it
        // keeps its first resolution, even if a parameter now has a type. Typing the
        // operand's syntax again replaces this.
        let (mut left, mut right) = (left.clone(), right.clone());
        for operand in [&mut left, &mut right] {
            self.refresh_coerced_param(operand);
            self.refresh_params(operand);
        }
        self.transform_a_expr_op(&OperatorName::unqualified(opname), Some(left), right)
    }

    /// `expr` is a second copy of an operand. Gives each parameter in it the type that the
    /// statement has found since the copy was made. A parameter in the first copy keeps no type, so
    /// `($1 IS NULL) BETWEEN true AND $1 = 1` still fails.
    fn refresh_params(&self, expr: &mut Expr) {
        let mut visit = |child: &mut Expr| -> Result<()> {
            self.set_found_type(child);
            self.refresh_params(child);
            Ok(())
        };
        for_each_child_mut(expr, &mut visit).expect("the visitor does not fail");
    }

    /// If `expr` is a parameter that got its type through another copy of it, gives `expr` that type
    /// too. PostgreSQL has only one node there, so it does not need this.
    fn refresh_coerced_param(&mut self, expr: &mut Expr) {
        let untyped_use = self.set_found_type(expr);
        self.params.remove_untyped_use(untyped_use);
    }

    /// If `expr` is a parameter without a type, gives it the type that the statement has found.
    /// Returns the `untyped_use` of the parameter if it now has a type.
    fn set_found_type(&self, expr: &mut Expr) -> Option<NonZeroU32> {
        let Expr::Typed(node) = expr else {
            return None;
        };
        match &mut **node {
            Typed::Param {
                parameter,
                ty,
                collation,
                untyped_use,
            } if ty.id.0 == UNKNOWNOID => {
                let known = self.params.types[parameter.index.get() as usize - 1];
                if known == UNKNOWNOID {
                    return None;
                }
                *ty = dialect_type(known, -1);
                *collation = CollationId(self.get_typcollation(known));
                untyped_use.take()
            }
            Typed::Collate { arg, .. } => self.set_found_type(arg),
            _ => None,
        }
    }

    /// Port of `transformBoolExpr` for AND and OR.
    fn transform_bool_expr(&mut self, or: bool, left: Expr, right: Expr) -> Result<Expr> {
        let opname = if or { "OR" } else { "AND" };
        let left = self.coerce_to_boolean(left, opname)?;
        let right = self.coerce_to_boolean(right, opname)?;
        Ok(make_bool_expr(or, left, right))
    }

    /// Port of the NullTest case of `transformExprRecurse`. A row tests each field.
    fn transform_null_test(&mut self, arg: Expr, is_null: bool) -> Result<Expr> {
        if type_is_rowtype(self, self.expr_type(&arg)?)? {
            return Ok(typed(Typed::RowNullTest { arg, is_null }));
        }
        Ok(if is_null {
            Expr::IsNull(Box::new(arg))
        } else {
            Expr::NotNull(Box::new(arg))
        })
    }

    /// Port of `transformCaseExpr`.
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
            // An untyped test value is text, so each `=` has a typed operand.
            if self.expr_type(&test)? == UNKNOWNOID {
                test = self.coerce_to_common_type(test, TEXTOID, "CASE")?;
            }
            // The comparisons read the value through a placeholder, which needs its collation.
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

        let defresult =
            defresult.unwrap_or_else(|| make_const_node(UNKNOWNOID, -1, INVALID_OID, Datum::Null));

        // ELSE goes first, so its type wins a tie.
        // Example: `CASE WHEN c THEN 'a'::varchar ELSE 'b'::char END` is bpchar.
        let mut resulttypes = vec![self.expr_type(&defresult)?];
        for result in &results {
            resulttypes.push(self.expr_type(result)?);
        }
        let ptype = self.select_common_type(&resulttypes, Some("CASE"))?;
        assert!(oid_is_valid(ptype), "select_common_type returns a type");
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

    /// Port of `transformArrayExpr`. With `array_type`, the array is cast to that type, and
    /// each element is cast to `element_type`. A nested `ARRAY[]` gets the same types.
    fn transform_array_expr(
        &mut self,
        elements: Vec<Expr>,
        array_type: Oid,
        element_type: Oid,
        typmod: i32,
    ) -> Result<Expr> {
        let (mut array_type, mut element_type) = (array_type, element_type);
        let mut multidims = false;
        let mut newelems = Vec::with_capacity(elements.len());
        for mut e in elements {
            let newe = match take_array_elements(&mut e) {
                Some(elements) => {
                    let newe =
                        self.transform_array_expr(elements, array_type, element_type, typmod)?;
                    assert!(
                        array_type == INVALID_OID || array_type == self.expr_type(&newe)?,
                        "an inner ARRAY has the type of the outer one"
                    );
                    multidims = true;
                    newe
                }
                None => {
                    let newe = e;
                    // int2vector and oidvector are arrays that are used as scalars.
                    if !multidims {
                        let newetype = self.expr_type(&newe)?;
                        if newetype != INT2VECTOROID
                            && newetype != OIDVECTOROID
                            && type_is_array(self, newetype)?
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
            assert!(
                oid_is_valid(element_type),
                "an array type has an element type"
            );
            coerce_type = if multidims { array_type } else { element_type };
            coerce_hard = true;
        } else {
            if newelems.is_empty() {
                return Err(Report::new(
                    errcodes::ERRCODE_INDETERMINATE_DATATYPE,
                    "cannot determine type of empty array",
                )
                .hint("Explicitly cast to the desired type, for example ARRAY[]::integer[].")
                .into());
            }
            let mut types = Vec::with_capacity(newelems.len());
            for newe in &newelems {
                types.push(self.expr_type(newe)?);
            }
            coerce_type = self.select_common_type(&types, Some("ARRAY"))?;
            if multidims {
                array_type = coerce_type;
                element_type = get_element_type(self, array_type)?;
                if !oid_is_valid(element_type) {
                    return Err(Report::new(
                        errcodes::ERRCODE_UNDEFINED_OBJECT,
                        format!(
                            "could not find element type for data type {}",
                            format_type_be(self, array_type)?
                        ),
                    )
                    .into());
                }
            } else {
                element_type = coerce_type;
                array_type = get_array_type(self, element_type)?;
                if !oid_is_valid(array_type) {
                    return Err(self.no_array_type(element_type)?);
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
                        return Err(Report::new(
                            errcodes::ERRCODE_CANNOT_COERCE,
                            format!(
                                "cannot cast type {} to {}",
                                format_type_be(self, etype)?,
                                format_type_be(self, coerce_type)?
                            ),
                        )
                        .into());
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

    /// The shared part of `transformCoalesceExpr` and `transformMinMaxExpr`.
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

    /// Port of `transformMinMaxExpr`. Also looks up the comparison function, which
    /// PostgreSQL does in the executor, because the typed node names it.
    fn transform_min_max_expr(&mut self, greatest: bool, args: Vec<Expr>) -> Result<Expr> {
        let funcname = if greatest { "GREATEST" } else { "LEAST" };
        let (minmaxtype, args) = self.coerce_to_common(funcname, args)?;
        let cmp_proc = lookup_type_cache(self, minmaxtype)?.cmp_proc;
        if !oid_is_valid(cmp_proc) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify a comparison function for type {}",
                    format_type_be(self, minmaxtype)?
                ),
            )
            .into());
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

    /// Port of `transformTypeCast`. `arg` is typed, or is an `ARRAY[]` with typed elements.
    fn transform_type_cast(&mut self, mut arg: Expr, type_name: &ast::Type) -> Result<Expr> {
        let (target_type, target_typmod) = self.typename_type_id_and_mod(type_name)?;
        // A cast `ARRAY[]` takes the cast's element type, not the common type. Needed for
        // untyped constants and for an empty array: `ARRAY['1']::int4[]`, `ARRAY[]::int4[]`.
        let expr = match take_array_elements(&mut arg) {
            Some(elements) => {
                let (target_base_type, target_base_typmod) =
                    get_base_type_and_typmod(self, target_type, target_typmod)?;
                let element_type = get_element_type(self, target_base_type)?;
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
            None => arg,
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
            None => Err(Report::new(
                errcodes::ERRCODE_CANNOT_COERCE,
                format!(
                    "cannot cast type {} to {}",
                    format_type_be(self, input_type)?,
                    format_type_be(self, target_type)?
                ),
            )
            .into()),
        }
    }

    /// Port of `transformCollateClause`.
    fn transform_collate_clause(&mut self, arg: Expr, collname: &ast::Name) -> Result<Expr> {
        let argtype = self.expr_type(&arg)?;
        // An untyped constant becomes a string, so it accepts COLLATE too.
        if !self.type_is_collatable(argtype) && argtype != UNKNOWNOID {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "collations are not supported by type {}",
                    format_type_be(self, argtype)?
                ),
            )
            .into());
        }
        // FIXME(pg-search-path): hand-codes a collation name with no schema. In `x COLLATE s.c`,
        // the AST keeps only `c`. A schema in the AST's COLLATE node replaces this search.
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

    /// The test of an ANY or ALL sublink for one row of the subquery: `lefthand opname column` for
    /// each of `right_list`, the subquery's columns. A row compares each field with one column.
    /// Also returns how the tests of the fields give the test of the row. For a test of the order,
    /// such as `(a, b) < ANY (SELECT x, y ..)`, each test comes with the comparison function of its
    /// pair, as PostgreSQL's RowCompareExpr has it. Else each test comes with `None`.
    fn sublink_comparisons(
        &mut self,
        opname: &OperatorName,
        lefthand: Expr,
        right_list: Vec<Expr>,
    ) -> Result<SublinkComparisons> {
        let left_list = if is_row_expr(&lefthand) {
            row_args(lefthand)
        } else {
            vec![lefthand]
        };
        check_sublink_column_count(left_list.len(), right_list.len())?;
        let (comparisons, interpretation) =
            self.row_comparison_columns(opname, left_list, right_list)?;
        let pairs = comparisons.len();
        let (column_tests, compares) = match interpretation {
            None => (ast::SubqueryColumnTests::All, vec![None; pairs]),
            Some((cmptype, opinfo_lists)) => match cmptype.row_order() {
                // `(a, b) = (x, y)` is `a = x AND b = y`, and `(a, b) <> (x, y)` is
                // `a <> x OR b <> y`.
                None if cmptype == CompareType::Ne => {
                    (ast::SubqueryColumnTests::Any, vec![None; pairs])
                }
                None => (ast::SubqueryColumnTests::All, vec![None; pairs]),
                Some(strategy) => {
                    assert_eq!(
                        opinfo_lists.len(),
                        pairs,
                        "a row comparison has the btree families of each pair"
                    );
                    let compares = opinfo_lists
                        .into_iter()
                        .map(|opinfos| self.row_compare_function(cmptype, opinfos).map(Some))
                        .collect::<Result<_>>()?;
                    (ast::SubqueryColumnTests::Order(strategy), compares)
                }
            },
        };
        Ok((
            comparisons.into_iter().zip(compares).collect(),
            column_tests,
        ))
    }
}

/// The check in `transformSubLink` that the left side has one value for each subquery column.
fn check_sublink_column_count(left: usize, columns: usize) -> Result<()> {
    let message = match left.cmp(&columns) {
        Ordering::Equal => return Ok(()),
        Ordering::Less => "subquery has too many columns",
        Ordering::Greater => "subquery has too few columns",
    };
    Err(Report::new(errcodes::ERRCODE_SYNTAX_ERROR, message).into())
}

/// Refuses the row of the table of a stored expression, such as a CHECK constraint.
fn refuse_row_in_stored_expression(row: &ast::WholeRow) -> Result<()> {
    // FIXME(pg-stored-text): PostgreSQL accepts the row in a CHECK constraint, a policy,
    // an index expression and a generated column of `(t).a`. It stores the expression as a tree.
    // The engine stores the text, where a later column with the name of the table hides the row,
    // and a rename of the table does not change the name. A stored tree replaces this refusal.
    // Example: `CREATE TABLE t (a int CHECK (t IS NOT NULL))`.
    if row.table.is_self_table() {
        return Err(Report::unsupported(format!(
            "a reference to the row of table \"{}\" in a stored expression is not supported",
            row.refname
        ))
        .into());
    }
    Ok(())
}

/// Port of `transformSQLValueFunction`.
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
        // FIXME(pg-warnings): for `CURRENT_TIME(7)`, PostgreSQL also raises the WARNING
        // "TIME(7) WITH TIME ZONE precision reduced to maximum allowed, 6". The typer has no
        // way to raise a warning. A way to raise one from the typer replaces this.
        (Some(typmod), Some(true)) => anytime_typmod_check(istz, typmod)?,
        (Some(typmod), Some(false)) => anytimestamp_typmod_check(istz, typmod)?,
        (Some(_), None) => {
            unreachable!("the grammar gives a precision only to a function that has one")
        }
    };
    Ok(typed(Typed::SqlValueFunction {
        function,
        ty: dialect_type(type_oid, typmod),
    }))
}

/// Port of `exprIsNullConstant`.
// FIXME(pg-typer-hooks): PostgreSQL tests the syntax, where `NULL::unknown` differs
// from `NULL`. A test in the binder before typing replaces this.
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

/// Port of `make_nulltest_from_distinct`. Tests the whole value, also for a row.
fn make_nulltest_from_distinct(arg: Expr, distinct: bool) -> Expr {
    if distinct {
        Expr::NotNull(Box::new(arg))
    } else {
        Expr::IsNull(Box::new(arg))
    }
}

fn is_row_expr(expr: &Expr) -> bool {
    matches!(as_typed(expr), Some(Typed::Row { .. }))
}

fn row_args(expr: Expr) -> Vec<Expr> {
    let Expr::Typed(node) = expr else {
        unreachable!("the caller checked that the node is a RowExpr");
    };
    let Typed::Row { args, .. } = *node else {
        unreachable!("the caller checked that the node is a RowExpr");
    };
    args
}

/// Splits an infix operator's OpExpr from `make_op` into its operator, function, operands,
/// result type and input collation.
fn op_parts(expr: Expr) -> (OperatorId, FunctionId, Expr, Expr, Oid, CollationId) {
    let Expr::Typed(node) = expr else {
        unreachable!("make_op makes an operator node");
    };
    let Typed::Op {
        operator,
        function,
        mut args,
        result,
        input_collation,
        ..
    } = *node
    else {
        unreachable!("make_op makes an operator node");
    };
    let right = args.pop().expect("an infix operator has two operands");
    let left = args.pop().expect("an infix operator has two operands");
    (operator, function, left, right, result.0, input_collation)
}

/// Port of `contain_vars_of_level(node, 0)`: whether `expr` reads a column of its own query.
/// A subquery reads it when the subquery or a subquery in it does.
pub(super) fn contain_vars_of_level(cx: &dyn ColumnTypes, expr: &Expr) -> bool {
    match expr {
        Expr::Column { table, .. } if cx.column_level(*table) == 0 => return true,
        Expr::SubqueryResult { subquery_id, .. }
            if cx
                .subquery_outer_tables(*subquery_id)
                .into_iter()
                .any(|table| cx.column_level(table) == 0) =>
        {
            return true;
        }
        _ => {}
    }
    let mut found = false;
    for_each_child(expr, &mut |child| {
        found = found || contain_vars_of_level(cx, child)
    });
    found
}

/// The part of PostgreSQL's planner that core needs before it runs a typed expression
/// (`eval_const_expressions`). Core always computes an arm that has a constant that can fail, so
/// `SELECT true OR 1 / 0 = 1` would fail. PostgreSQL's planner drops the right arm and returns
/// true. PostgreSQL's parse analysis keeps both arms: pg_depend has the columns of the right
/// arm, and pg_get_expr prints it.
// FIXME(pg-const-fold): hand-codes simplify_or_arguments and simplify_and_arguments for a
// written TRUE or FALSE. Constant folding in the planner replaces this, and also folds
// `1 = 1 OR x`.
pub(super) fn simplify_bool_arms(expr: &mut Expr) {
    if let Expr::Typed(node) = expr {
        match &mut **node {
            // Core ran this step on an aggregate call, a window call and the body of an SQL
            // function when it bound them, and then it inlined the SQL function calls in them.
            // PostgreSQL computes a constant argument before it inlines a body, so an arm that
            // has an argument in the place of a `$n` must stay.
            Typed::Aggregate { .. } | Typed::WindowFunc { .. } => return,
            Typed::InlinableCall { call, body: _ } => return simplify_bool_arms(call),
            _ => {}
        }
    }
    let mut visit = |child: &mut Expr| -> Result<()> {
        simplify_bool_arms(child);
        Ok(())
    };
    for_each_child_mut(expr, &mut visit).expect("the visitor does not fail");
    let Expr::Binary(left, operator @ (Operator::And | Operator::Or), right) = expr else {
        return;
    };
    let or = matches!(operator, Operator::Or);
    if constant_bool(left) == Some(or) && can_drop_arm(right) {
        *expr = std::mem::take(&mut **left);
    }
}

/// Returns the value of a non-NULL boolean constant.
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

/// True when an AND or OR arm can be dropped. An arm with a subquery, aggregate,
/// window call or parameter stays, because the binder already planned or typed it.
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
                    | Typed::RowCompare { .. }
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

/// Takes the elements out of `ARRAY[...]` and leaves an empty array. `None` for another
/// expression, which stays as it is.
fn take_array_elements(expr: &mut Expr) -> Option<Vec<Expr>> {
    match expr {
        Expr::Unresolved(node) => match &mut **node {
            Unresolved::Array(elements) => Some(std::mem::take(elements)),
            _ => None,
        },
        _ => None,
    }
}
