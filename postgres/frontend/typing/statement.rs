// Translated from PostgreSQL 18.4, src/backend/parser/analyze.c, parse_clause.c, parse_target.c, parse_cte.c, src/backend/catalog/heap.c and src/backend/optimizer/util/clauses.c. See licenses/postgres-license.md.

//! The typer hooks that the binder calls (`core/dialect/typer.rs`). Each one makes the type
//! decision that PostgreSQL's parse analysis makes at the same point.

use turso_ast::typed::{
    AssignKind, AssignTarget, CallResolution, ExprClauseKind, FunctionProperties,
    FunctionVolatility, ResultListUse, UnifyKind,
};
use turso_ast::{
    CoercionForm, ColumnTypes, DialectType, Expr, FunctionId, NullsOrder, OperatorName, SortOrder,
    TypeId, Typed, ValueType,
};
use turso_pg_catalog::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_be, get_equality_op_for_ordering_op, get_typtype, lookup_type_cache,
    type_is_rowtype, BOOLOID, INT8OID, TEXTOID, TYPTYPE_BASE, TYPTYPE_DOMAIN, TYPTYPE_ENUM,
    TYPTYPE_MULTIRANGE, TYPTYPE_RANGE, UNKNOWNOID,
};
use crate::functions::pg_locale::DEFAULT_COLLATION_OID;
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::collate::CollationState;
use crate::typing::namespace::get_collation_name;
use crate::typing::nodes::{self, dialect_type, select_common_typmod, typed};
use crate::typing::oids::*;
use crate::typing::oper::operator_name;
use crate::typing::typer::{StatementTyperState, TyperState};
use turso_core::{LimboError, Result};

impl TyperState {
    /// Returns the type id of boolean, the type that WHERE, HAVING and CHECK require.
    pub(crate) fn boolean_type(&self) -> TypeId {
        TypeId(BOOLOID)
    }

    /// Reads the strictness, volatility, leakproof flag and return type of `function` from
    /// pg_proc. [FunctionProperties::sequence] is always None here. Fails only for an id with no
    /// pg_proc row. Core's hook returns no Result, so the dialect asserts that this succeeds.
    pub(crate) fn function_info(&self, function: FunctionId) -> Result<FunctionProperties> {
        let procform = self.proc_row(function.0)?;
        let volatility = match procform.provolatile {
            'i' => FunctionVolatility::Immutable,
            's' => FunctionVolatility::Stable,
            'v' => FunctionVolatility::Volatile,
            other => unreachable!("pg_proc has no provolatile {other}"),
        };
        Ok(FunctionProperties {
            strict: procform.proisstrict,
            volatility,
            leakproof: procform.proleakproof,
            result: DialectType::plain(TypeId(procform.prorettype)),
            sequence: None,
        })
    }
}

impl StatementTyperState {
    /// Types one node whose children are typed.
    pub(crate) fn type_node(&mut self, node: &mut Expr, context: &dyn ColumnTypes) -> Result<()> {
        self.parse_state(context).transform_expr(node)
    }

    /// Picks the pg_proc row of a call whose arguments are typed.
    /// Example: `abs(x)` with an int8 `x` picks `abs(bigint)`, which runs `int8abs`.
    pub(crate) fn resolve_call(
        &mut self,
        call: &mut Expr,
        context: &dyn ColumnTypes,
    ) -> Result<CallResolution> {
        self.parse_state(context).transform_func_call(call)
    }

    /// Applies the rule of the clause that `expr` is in (`place`).
    /// Example: PostgreSQL has no truthy values. `WHERE 't'` is cast to boolean and `WHERE 1`
    /// is an error. `LIMIT 2.5` is cast to int8 and returns 3 rows.
    pub(crate) fn finish_expr(
        &mut self,
        expr: &mut Expr,
        place: ExprClauseKind,
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        refuse_row_value(expr)?;
        let mut parse = self.parse_state(context);
        match place {
            ExprClauseKind::Condition { clause } => {
                let node = std::mem::take(expr);
                *expr = parse.coerce_to_boolean(node, clause)?;
            }
            ExprClauseKind::LimitOffset { clause } => {
                let node = std::mem::take(expr);
                *expr = parse.coerce_to_specific_type(node, INT8OID, clause)?;
            }
            // An untyped key is text, and a key needs one collation.
            ExprClauseKind::SortOrGroup => {
                parse.coerce_unknown_to_text(expr)?;
                return parse.assign_sort_key_collations(expr);
            }
            ExprClauseKind::Result
            | ExprClauseKind::FromFunction
            | ExprClauseKind::IndexKey
            | ExprClauseKind::Stored
            | ExprClauseKind::ValuesRow => {}
        }
        parse.assign_expr_collations(expr)
    }

    /// Port of the `SORTBY_USING` case of `addTargetToSortList`: the order and the NULL order of
    /// the sort key `key USING operator`. `nulls` is the key's NULLS FIRST or NULLS LAST, if any.
    /// Example: `ORDER BY x USING >` on an int4 column sorts as `ORDER BY x DESC NULLS FIRST`.
    pub(crate) fn sort_operator_order(
        &mut self,
        key: &Expr,
        operator: &OperatorName,
        nulls: Option<NullsOrder>,
        context: &dyn ColumnTypes,
    ) -> Result<(SortOrder, NullsOrder)> {
        let parse = self.parse_state(context);
        // The finish of the key made an untyped key text.
        let restype = parse.expr_type(key)?;
        let sortop = parse.compatible_oper_opid(operator_name(operator), restype, restype)?;
        let Some((_eqop, reverse)) = get_equality_op_for_ordering_op(sortop) else {
            return Err(Report::new(
                errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                format!(
                    "operator {} is not a valid ordering operator",
                    operator.name
                ),
            )
            .hint("Ordering operators must be \"<\" or \">\" members of btree operator families.")
            .into());
        };
        // Core sorts a key with the btree family of its type's default operator class, in the
        // order of that family's `<` (ASC) or `>` (DESC).
        // FIXME(pg-opfamily): an operator of another family, such as `~<~` of text_pattern_ops,
        // needs a sort with that family's comparison function. A sort key that carries its
        // family replaces this refusal.
        let typentry = lookup_type_cache(&*parse, restype)?;
        let default_operator = if reverse {
            typentry.gt_opr
        } else {
            typentry.lt_opr
        };
        if sortop != default_operator {
            return Err(LimboError::NotSupported(format!(
                "ORDER BY ... USING {}, which is not an operator of the default btree operator \
                 class of type {}, is not supported",
                operator.name,
                format_type_be(&*parse, restype)?
            )));
        }
        let order = if reverse {
            SortOrder::Desc
        } else {
            SortOrder::Asc
        };
        // With no NULLS clause, NULLs sort as the largest value.
        let nulls = nulls.unwrap_or(if reverse {
            NullsOrder::First
        } else {
            NullsOrder::Last
        });
        Ok((order, nulls))
    }

    /// Converts `expr` to the type of the column `target`.
    /// Port of `transformAssignedExpr` and `cookDefault`.
    /// Example: `INSERT INTO t (i) VALUES (2.5)` stores 3 in an int4 column.
    pub(crate) fn coerce_to_column(
        &mut self,
        expr: &mut Expr,
        target: &AssignTarget<'_>,
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        // Core puts the column's default in place of DEFAULT.
        if matches!(expr, Expr::Default) {
            return Ok(());
        }
        let mut parse = self.parse_state(context);
        let type_id = parse.expr_type(expr)?;
        let (attrtype, attrtypmod) = (target.ty.ty.id.0, target.ty.ty.modifier.0);
        let node = std::mem::take(expr);
        let coerced = parse.coerce_to_target_type(
            node,
            type_id,
            attrtype,
            attrtypmod,
            CoercionContext::Assignment,
            CoercionForm::ImplicitCast,
        )?;
        let Some(coerced) = coerced else {
            let what = match target.kind {
                AssignKind::Insert | AssignKind::Update => "expression",
                AssignKind::Default | AssignKind::Generated => "default expression",
            };
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "column \"{}\" is of type {} but {what} is of type {}",
                    target.column,
                    format_type_be(&parse, attrtype)?,
                    format_type_be(&parse, type_id)?
                ),
            )
            .hint("You will need to rewrite or cast the expression.")
            .into());
        };
        *expr = coerced;
        Ok(())
    }

    /// Converts the typed body of an inlined SQL function to `result`, the call's type.
    /// The body is one SELECT of one expression (`check_sql_fn_retval`).
    pub(crate) fn coerce_sql_body_to_result(
        &mut self,
        body: &mut Expr,
        result: ValueType,
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        let mut parse = self.parse_state(context);
        let rettype = result.ty.id.0;
        let restype = parse.coerce_unknown_to_text(body)?;
        if rettype == VOIDOID {
            // Core can inline the call of a void function only when its body is void too.
            // FIXME(pg-fmgr-sql): PostgreSQL runs such a function in an SQL function executor and
            // discards the value. Core has no such executor.
            if restype != VOIDOID {
                return Err(Report::unsupported(format!(
                    "a call of a function that returns void, whose body is of type {}, is not supported",
                    format_type_be(&parse, restype)?
                )).into());
            }
            return Ok(());
        }
        if !matches!(
            get_typtype(&parse, rettype)?,
            TYPTYPE_BASE | TYPTYPE_DOMAIN | TYPTYPE_ENUM | TYPTYPE_RANGE | TYPTYPE_MULTIRANGE
        ) {
            // FIXME(pg-composite): a row result needs each column converted, and PostgreSQL
            // does not inline it.
            return Err(Report::unsupported(format!(
                "a call of an SQL function that returns type {} is not supported",
                format_type_be(&parse, rettype)?
            ))
            .into());
        }
        let node = std::mem::take(body);
        let Some(coerced) = parse.coerce_to_target_type(
            node,
            restype,
            rettype,
            -1,
            CoercionContext::Assignment,
            CoercionForm::ImplicitCast,
        )?
        else {
            return Err(Report::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                format!(
                    "return type mismatch in function declared to return {}",
                    format_type_be(&parse, rettype)?
                ),
            )
            .detail(format!(
                "Actual return type is {}.",
                format_type_be(&parse, restype)?
            ))
            .into());
        };
        *body = coerced;
        Ok(())
    }

    /// Wraps the inlined body of a strict SQL function so that it returns NULL when an argument
    /// is NULL: `CASE WHEN $1 IS NOT NULL AND ... THEN body END`. `parameters[n - 1]` types `$n`.
    // Workaround for the missing SQL function executor. A subquery in the body still runs
    // for a NULL argument. No pg_catalog body has one that fails then.
    // FIXME(pg-fmgr-sql): the SQL function executor replaces this.
    pub(crate) fn make_sql_body_strict(
        &mut self,
        body: &mut Expr,
        parameters: &[DialectType],
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        let parse = self.parse_state(context);
        if parameters.is_empty() {
            return Ok(());
        }
        let mut read = vec![false; parameters.len()];
        mark_parameters_read(body, &mut read);
        if read.iter().all(|read| *read) && !parse.contain_nonstrict_functions(body)? {
            return Ok(());
        }
        let mut condition = None;
        for (position, ty) in parameters.iter().enumerate() {
            if type_is_rowtype(&parse, ty.id.0)? {
                // FIXME(pg-composite): a row of all NULLs is not a NULL argument, but
                // `IS NOT NULL` tests each field. A test of the row value itself replaces this.
                return Err(Report::unsupported(
                    "a call of a strict SQL function with a parameter of a row type, whose body is not strict, is not supported",
                ).into());
            }
            let index = u32::try_from(position + 1)
                .ok()
                .and_then(std::num::NonZeroU32::new)
                .expect("the position of a parameter is in 1..=FUNC_MAX_ARGS");
            let test = Expr::NotNull(Box::new(typed(Typed::Param {
                parameter: turso_ast::Parameter {
                    index,
                    kind: turso_ast::ParameterKind::Numbered,
                },
                ty: *ty,
                collation: turso_ast::CollationId::NONE,
            })));
            condition = Some(match condition {
                Some(tests) => nodes::make_bool_expr(false, tests, test),
                None => test,
            });
        }
        let ty = TypeId(parse.expr_type(body)?);
        *body = typed(Typed::Case {
            ty,
            collation: turso_ast::CollationId::NONE,
            arg: None,
            whens: vec![(
                condition.expect("the function has a parameter"),
                std::mem::take(body),
            )],
            default: None,
        });
        Ok(())
    }

    /// Picks the common type of `inputs` and converts each to it.
    /// Example: the column of `SELECT 1 UNION SELECT 2.5` is numeric.
    /// - `contexts`: the typing context of each input.
    pub(crate) fn unify(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn ColumnTypes],
        place: UnifyKind,
    ) -> Result<ValueType> {
        assert!(!inputs.is_empty(), "a column has at least one input");
        assert_eq!(
            inputs.len(),
            contexts.len(),
            "each input has its typing context"
        );
        match place {
            UnifyKind::Values => self.unify_values(inputs, contexts),
            UnifyKind::Union => self.unify_set_operation(inputs, contexts, "UNION", false),
            UnifyKind::UnionAll => self.unify_set_operation(inputs, contexts, "UNION", true),
            UnifyKind::Intersect => self.unify_set_operation(inputs, contexts, "INTERSECT", false),
            UnifyKind::Except => self.unify_set_operation(inputs, contexts, "EXCEPT", false),
            UnifyKind::JoinUsing => self.unify_join_using(inputs, contexts),
        }
    }

    /// Port of the part of `transformValuesClause` that types one column of a VALUES list.
    fn unify_values(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn ColumnTypes],
    ) -> Result<ValueType> {
        let types = self.input_types(inputs, contexts)?;
        let coltype = self.typer.select_common_type(&types, Some("VALUES"))?;
        for (input, context) in inputs.iter_mut().zip(contexts) {
            let node = std::mem::take(&mut **input);
            **input = self
                .parse_state(*context)
                .coerce_to_common_type(node, coltype, "VALUES")?;
        }
        let coltypmod = select_common_typmod(
            coltype,
            contexts
                .iter()
                .copied()
                .zip(inputs.iter().map(|input| &**input)),
        )?;
        // Values with different collations give a column with no collation.
        let colcoll = self
            .common_collation(inputs, contexts)?
            .common_collation(&self.typer, true)?;
        Ok(value_type(coltype, coltypmod, colcoll))
    }

    /// Port of the part of `transformSetOperationTree` that types one column of a set operation.
    /// Types it as a left-deep tree of two-input operations, as PostgreSQL does.
    /// - `inputs`: one input per arm, up to the last operation. The caller makes one call per
    ///   operation, from the left, as core does. Only the call of an operation checks its
    ///   collations. Example: in `tc UNION tp UNION t` the first call fails with 42P21.
    /// - `all`: whether the last operation is UNION ALL.
    fn unify_set_operation(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn ColumnTypes],
        context_name: &str,
        all: bool,
    ) -> Result<ValueType> {
        if inputs.len() == 1 {
            let parse = self.parse_state(contexts[0]);
            parse.assign_expr_collations(inputs[0])?;
            return Ok(value_type(
                parse.expr_type(inputs[0])?,
                parse.expr_typmod(inputs[0])?,
                parse.expr_collation(inputs[0])?,
            ));
        }
        // The column's type after the operations to the left of `index`.
        let mut left: Option<ValueType> = None;
        for index in 1..inputs.len() {
            let (done, rest) = inputs.split_at_mut(index);
            let rcolnode = &mut *rest[0];
            let rcontext = contexts[index];
            let mut placeholder = left.map(|left| {
                typed(Typed::CaseTest {
                    ty: left.ty,
                    collation: left.collation,
                })
            });
            let lcoltype = match &placeholder {
                Some(placeholder) => self.parse_state(contexts[0]).expr_type(placeholder)?,
                None => self.parse_state(contexts[0]).expr_type(done[0])?,
            };
            let rcoltype = self.parse_state(rcontext).expr_type(rcolnode)?;
            let rescoltype = self
                .typer
                .select_common_type(&[lcoltype, rcoltype], Some(context_name))?;

            // PostgreSQL's planner converts the other inputs later (generate_setop_tlist).
            // Core has no such step, so convert every input here.
            match &mut placeholder {
                None => self.convert_set_operation_input(
                    done[0],
                    contexts[0],
                    rescoltype,
                    context_name,
                )?,
                Some(placeholder) => {
                    self.convert_set_operation_input(
                        placeholder,
                        contexts[0],
                        rescoltype,
                        context_name,
                    )?;
                    if lcoltype != rescoltype {
                        for (input, context) in done.iter_mut().zip(contexts) {
                            self.convert_set_operation_input(
                                input,
                                *context,
                                rescoltype,
                                context_name,
                            )?;
                            self.parse_state(*context).assign_expr_collations(input)?;
                        }
                    }
                }
            }
            self.convert_set_operation_input(rcolnode, rcontext, rescoltype, context_name)?;

            let lcolnode: &mut Expr = match &mut placeholder {
                Some(placeholder) => placeholder,
                None => &mut *done[0],
            };
            let mut state = CollationState::new();
            let lparse = self.parse_state(contexts[0]);
            let (ltype, ltypmod) = (lparse.expr_type(lcolnode)?, lparse.expr_typmod(lcolnode)?);
            lparse.merge_expr_collation(lcolnode, &mut state)?;
            let rparse = self.parse_state(rcontext);
            let (rtype, rtypmod) = (rparse.expr_type(rcolnode)?, rparse.expr_typmod(rcolnode)?);
            rparse.merge_expr_collation(rcolnode, &mut state)?;
            let rescoltypmod = if ltype == rescoltype && rtype == rescoltype && ltypmod == rtypmod {
                ltypmod
            } else {
                -1
            };
            // Only UNION ALL accepts different implicit collations, and then the column has none.
            // The earlier call of an operation to the left checked it, with its own kind.
            let none_ok = all || index + 1 < inputs.len();
            let rescolcoll = state.common_collation(&self.typer, none_ok)?;
            left = Some(value_type(rescoltype, rescoltypmod, rescolcoll));
        }
        Ok(left.expect("the loop ran for two or more inputs"))
    }

    fn convert_set_operation_input(
        &mut self,
        input: &mut Expr,
        context: &dyn ColumnTypes,
        rescoltype: Oid,
        context_name: &str,
    ) -> Result<()> {
        let mut parse = self.parse_state(context);
        let node = std::mem::take(input);
        *input = parse.coerce_to_common_type(node, rescoltype, context_name)?;
        Ok(())
    }

    /// Port of `buildMergedJoinVar`: converts the two JOIN USING columns to the merged type.
    /// Example: `a JOIN b USING (x)` with an int2 `a.x` and an int8 `b.x` has an int8 `x`.
    fn unify_join_using(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn ColumnTypes],
    ) -> Result<ValueType> {
        assert_eq!(inputs.len(), 2, "JOIN USING merges two columns");
        let types = self.input_types(inputs, contexts)?;
        let outcoltype = self.typer.select_common_type(&types, Some("JOIN/USING"))?;
        let outcoltypmod = select_common_typmod(
            outcoltype,
            contexts
                .iter()
                .copied()
                .zip(inputs.iter().map(|input| &**input)),
        )?;
        for ((input, context), vartype) in inputs.iter_mut().zip(contexts).zip(types) {
            let mut parse = self.parse_state(*context);
            let node = std::mem::take(&mut **input);
            **input = if vartype != outcoltype {
                parse.coerce_type(
                    node,
                    vartype,
                    outcoltype,
                    outcoltypmod,
                    CoercionContext::Implicit,
                    CoercionForm::ImplicitCast,
                )?
            } else if parse.expr_typmod(&node)? != outcoltypmod {
                typed(Typed::Relabel {
                    arg: node,
                    ty: dialect_type(outcoltype, outcoltypmod),
                    collation: turso_ast::CollationId::NONE,
                    format: CoercionForm::ImplicitCast,
                })
            } else {
                node
            };
            parse.assign_expr_collations(input)?;
        }
        let left = self.parse_state(contexts[0]).expr_collation(inputs[0])?;
        let right = self.parse_state(contexts[1]).expr_collation(inputs[1])?;
        if left != right {
            // FIXME(pg-typer-hooks): the join kind decides the merged column's collation.
            // The hook does not get the join kind, so refuse when the collations differ.
            return Err(Report::unsupported(
                "JOIN USING of columns with different collations is not supported",
            )
            .into());
        }
        Ok(value_type(outcoltype, outcoltypmod, left))
    }

    fn input_types(
        &mut self,
        inputs: &[&mut Expr],
        contexts: &[&dyn ColumnTypes],
    ) -> Result<Vec<Oid>> {
        let mut types = Vec::with_capacity(inputs.len());
        for (input, context) in inputs.iter().zip(contexts) {
            types.push(self.parse_state(*context).expr_type(input)?);
        }
        Ok(types)
    }

    /// Port of `select_common_collation` for inputs that have different typing contexts.
    fn common_collation(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn ColumnTypes],
    ) -> Result<CollationState> {
        let mut state = CollationState::new();
        for (input, context) in inputs.iter_mut().zip(contexts) {
            self.parse_state(*context)
                .merge_expr_collation(input, &mut state)?;
        }
        Ok(state)
    }

    /// Casts each untyped column of a query's result list to text, unless the query is a set
    /// operation arm or an INSERT source (`resolveTargetListUnknowns`).
    /// Example: the column of `SELECT 'a'` is text.
    pub(crate) fn finish_result_list(
        &mut self,
        columns: &mut [&mut Expr],
        usage: ResultListUse,
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        match usage {
            ResultListUse::Query | ResultListUse::SetOperationInput => {}
            // The UNION or the INSERT target decides the column's type later.
            ResultListUse::SetOperationArm | ResultListUse::InsertSource => return Ok(()),
        }
        let mut parse = self.parse_state(context);
        for column in columns {
            if parse.expr_type(column)? == UNKNOWNOID {
                // FIXME(pg-setop-leaf): PostgreSQL analyses such an input with
                // resolve_unknowns = false, and then converts the unknown constant inside the
                // input to the set operation's common type. That conversion replaces this refusal.
                if usage == ResultListUse::SetOperationInput {
                    return Err(Report::unsupported(
                        "a column of unknown type in an input of a set operation that has ORDER BY, LIMIT, OFFSET or WITH is not supported",
                    )
                    .into());
                }
                parse.coerce_unknown_to_text(column)?;
                parse.assign_expr_collations(column)?;
            }
        }
        Ok(())
    }

    /// Returns the type, typmod and collation of a typed `expr`. Fails for a node with no type,
    /// such as a window call. Core's hook returns no Result and does not ask for such a node, so
    /// the dialect asserts that this succeeds.
    pub(crate) fn value_type(&self, expr: &Expr, context: &dyn ColumnTypes) -> Result<ValueType> {
        Ok(value_type(
            nodes::expr_type(context, expr)?,
            nodes::expr_typmod(context, expr)?,
            nodes::expr_collation(context, expr)?,
        ))
    }

    /// The type that the recursive term of a recursive CTE reads for a column.
    /// An untyped column is text. It keeps its collation, as in `'foo' COLLATE "bar"`.
    pub(crate) fn recursive_column_type(&self, non_recursive: ValueType) -> ValueType {
        if non_recursive.ty.id.0 != UNKNOWNOID {
            return non_recursive;
        }
        let collation = match non_recursive.collation.0 {
            INVALID_OID => DEFAULT_COLLATION_OID,
            collation => collation,
        };
        value_type(TEXTOID, -1, collation)
    }

    /// Port of the column check of `analyzeCTE` for a recursive CTE.
    /// Example: `WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1.5 FROM r ...)` fails
    /// because `x` is integer in the first term but numeric overall.
    /// - `overall`: the column's type after the union of both terms.
    pub(crate) fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ValueType,
        overall: ValueType,
    ) -> Result<()> {
        let varattno = index + 1;
        if declared.ty != overall.ty {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "recursive query \"{name}\" column {varattno} has type {} in non-recursive term but type {} overall",
                    self.typer
                        .format_type_with_typemod(declared.ty.id.0, declared.ty.modifier.0)?,
                    self.typer
                        .format_type_with_typemod(overall.ty.id.0, overall.ty.modifier.0)?
                ),
            )
            .hint("Cast the output of the non-recursive term to the correct type.").into());
        }
        if declared.collation != overall.collation {
            return Err(Report::new(
                errcodes::ERRCODE_COLLATION_MISMATCH,
                format!(
                    "recursive query \"{name}\" column {varattno} has collation \"{}\" in non-recursive term but collation \"{}\" overall",
                    get_collation_name(&*self.typer.catalog, declared.collation.0),
                    get_collation_name(&*self.typer.catalog, overall.collation.0)
                ),
            )
            .hint("Use the COLLATE clause to set the collation of the non-recursive term.").into());
        }
        Ok(())
    }

    /// Returns each parameter's type. Fails when a parameter has no type.
    pub(crate) fn finish_statement(&mut self) -> Result<Vec<DialectType>> {
        // FIXME(pg-typer-hooks): PostgreSQL refuses `$1 IS NULL AND $1 = 1` here with 42P08
        // (check_variable_parameters). This hook gets no tree. A hook with the tree fixes it.
        let mut types = Vec::with_capacity(self.params.types.len());
        for (index, ptype) in self.params.types.iter().enumerate() {
            if *ptype == INVALID_OID || *ptype == UNKNOWNOID {
                return Err(Report::new(
                    errcodes::ERRCODE_INDETERMINATE_DATATYPE,
                    format!("could not determine data type of parameter ${}", index + 1),
                )
                .into());
            }
            types.push(dialect_type(*ptype, -1));
        }
        Ok(types)
    }
}

impl crate::typing::typer::ParseState<'_> {
    /// Port of `contain_nonstrict_functions`. False means that `expr` is NULL when a
    /// parameter that it reads is NULL.
    fn contain_nonstrict_functions(&self, expr: &Expr) -> Result<bool> {
        let mut args_only: Option<&Expr> = None;
        match expr {
            // AND and OR are not strict, NOT is.
            Expr::Unary(turso_ast::UnaryOperator::Not, _) => {}
            // A function body has no columns.
            Expr::Column { .. } => {}
            Expr::Typed(node) => match node.as_ref() {
                Typed::Func { function, .. }
                | Typed::Op { function, .. }
                | Typed::ScalarArrayOp { function, .. } => {
                    if !self.proc_row(function.0)?.proisstrict {
                        return Ok(true);
                    }
                }
                // CoerceViaIO and ArrayCoerceExpr are strict whatever they call.
                Typed::CoerceViaIo { arg, .. } | Typed::ArrayCoerce { arg, .. } => {
                    args_only = Some(arg);
                }
                // Every pg_catalog subscript fetch is strict.
                Typed::SubscriptingRef { .. }
                | Typed::Const { .. }
                | Typed::Param { .. }
                | Typed::ExecParam { .. }
                | Typed::Relabel { .. }
                | Typed::Collate { .. }
                | Typed::CaseTest { .. }
                | Typed::CoerceToDomain { .. }
                | Typed::CoerceToDomainValue { .. }
                | Typed::SqlValueFunction { .. } => {}
                Typed::DistinctFrom { .. }
                | Typed::NullIf { .. }
                | Typed::Case { .. }
                | Typed::Array { .. }
                | Typed::Row { .. }
                | Typed::Coalesce { .. }
                | Typed::MinMax { .. }
                | Typed::BooleanTest { .. }
                | Typed::RowNullTest { .. }
                | Typed::Aggregate { .. }
                | Typed::ArraySubLink { .. }
                // The binder inlines such a call before this runs.
                | Typed::InlinableCall { .. } => return Ok(true),
            },
            _ => return Ok(true),
        }
        if let Some(arg) = args_only {
            return self.contain_nonstrict_functions(arg);
        }
        let mut found = Ok(false);
        nodes::for_each_child(expr, &mut |child| {
            if matches!(found, Ok(false)) {
                found = self.contain_nonstrict_functions(child);
            }
        });
        found
    }
}

/// Sets `read[n - 1]` for each parameter n that an SQL function body reads outside a subquery.
fn mark_parameters_read(expr: &Expr, read: &mut [bool]) {
    if let Some(Typed::Param { parameter, .. }) = nodes::as_typed(expr) {
        if let Some(read) = read.get_mut(parameter.index.get() as usize - 1) {
            *read = true;
        }
    }
    nodes::for_each_child(expr, &mut |child| mark_parameters_read(child, read));
}

fn value_type(typid: Oid, typmod: i32, collation: Oid) -> ValueType {
    ValueType {
        ty: dialect_type(typid, typmod),
        collation: turso_ast::CollationId(collation),
    }
}

/// Refuses a row constructor used as a value.
// FIXME(pg-composite): PostgreSQL computes a record value. Core has no stored
// form for a record and fails with "row value misused".
fn refuse_row_value(expr: &Expr) -> Result<()> {
    let Expr::Typed(node) = expr else {
        return Ok(());
    };
    match node.as_ref() {
        Typed::Row { .. } => {
            return Err(Report::unsupported("a row value as a value is not supported").into());
        }
        Typed::RowNullTest { .. } => return Ok(()),
        _ => {}
    }
    let mut result = Ok(());
    node.for_each_child(&mut |child| {
        if result.is_ok() {
            result = refuse_row_value(child);
        }
    });
    result
}
