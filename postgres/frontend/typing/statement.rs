// Translated from PostgreSQL 18.4, src/backend/parser/analyze.c, parse_clause.c, parse_target.c, parse_cte.c, src/backend/catalog/heap.c and src/backend/optimizer/util/clauses.c. See licenses/postgres-license.md.

//! The hooks that the engine's name binding calls
//! (`core/dialect/typer.rs`). Each one is the type decision that PostgreSQL
//! makes at the same point of parse analysis.

use turso_ast::typed::{
    AssignKind, AssignTarget, CallShape, ChosenCall, ExprPlace, FunctionProperties,
    FunctionVolatility, ResultListUse, UnifyPlace,
};
use turso_ast::{
    BoundTypes, CoercionForm, DialectType, Expr, FunctionId, TypeId, Typed, ValueType,
};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::collate::CollationState;
use crate::typing::error::{Error, Result};
use crate::typing::namespace::get_collation_name;
use crate::typing::nodes::{self, dialect_type, typed};
use crate::typing::oids::*;
use crate::typing::typer::{StatementTyper, Typer};

impl Typer {
    /// The boolean type: the type of a condition.
    pub(crate) fn boolean(&self) -> TypeId {
        TypeId(BOOLOID)
    }

    /// What the planner and the code generator know of `function` from its
    /// pg_proc row. pg_proc does not say which code runs a function, so
    /// [FunctionProperties::sequence] is None here: the frontend, which has the
    /// code of the engine, names the functions of a sequence.
    pub(crate) fn function(&self, function: FunctionId) -> Result<FunctionProperties> {
        let procform = self.proc_row(function.0)?;
        let volatility = match procform.provolatile {
            'i' => FunctionVolatility::Immutable,
            's' => FunctionVolatility::Stable,
            'v' => FunctionVolatility::Volatile,
            other => {
                return Err(Error::internal(format!(
                    "unrecognized provolatile value {other} of function {}",
                    function.0
                )))
            }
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

impl StatementTyper {
    /// Types `node`, whose children are typed (`transformExprRecurse` for
    /// one node).
    pub(crate) fn type_node(&mut self, node: &mut Expr, context: &dyn BoundTypes) -> Result<()> {
        self.parse(context).transform_expr(node)
    }

    /// Chooses the function of the call node `call`, whose arguments are
    /// typed (`ParseFuncOrColumn`). The node has every part that `shape`
    /// names, so the typer reads the node.
    pub(crate) fn call(
        &mut self,
        call: &mut Expr,
        _shape: CallShape,
        context: &dyn BoundTypes,
    ) -> Result<ChosenCall> {
        self.parse(context).transform_func_call(call)
    }

    /// Completes `expr`, which is typed, for `place`.
    pub(crate) fn finish(
        &mut self,
        expr: &mut Expr,
        place: ExprPlace,
        context: &dyn BoundTypes,
    ) -> Result<()> {
        refuse_row_value(expr)?;
        let mut parse = self.parse(context);
        match place {
            // transformWhereClause and its siblings.
            ExprPlace::Condition { clause } => {
                let node = std::mem::take(expr);
                *expr = parse.coerce_to_boolean(node, clause)?;
            }
            // transformLimitClause.
            ExprPlace::RowCount { clause } => {
                let node = std::mem::take(expr);
                *expr = parse.coerce_to_specific_type(node, INT8OID, clause)?;
            }
            // addTargetToSortList and addTargetToGroupList: a key with no
            // type is text, and a key needs one collation.
            ExprPlace::SortOrGroup => {
                let restype = parse.expr_type(expr)?;
                if restype == UNKNOWNOID {
                    let node = std::mem::take(expr);
                    *expr = parse.coerce_type(
                        node,
                        restype,
                        TEXTOID,
                        -1,
                        CoercionContext::Implicit,
                        CoercionForm::ImplicitCast,
                    )?;
                }
                return parse.assign_sort_key_collations(expr);
            }
            ExprPlace::Result
            | ExprPlace::FromFunction
            | ExprPlace::IndexKey
            | ExprPlace::Stored
            | ExprPlace::ValuesRow => {}
        }
        parse.assign_expr_collations(expr)
    }

    /// Converts `expr` to the type of the column `target` that stores it
    /// (`transformAssignedExpr`, and `cookDefault` for a default or a
    /// generation expression).
    pub(crate) fn assign(
        &mut self,
        expr: &mut Expr,
        target: &AssignTarget<'_>,
        context: &dyn BoundTypes,
    ) -> Result<()> {
        // DEFAULT takes the type of the column (SetToDefault). The node of
        // the engine has no type, and the engine puts the default of the
        // column in its place.
        if matches!(expr, Expr::Default) {
            return Ok(());
        }
        let mut parse = self.parse(context);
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
                // cookDefault has one message for both.
                AssignKind::Default | AssignKind::Generated => "default expression",
            };
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "column \"{}\" is of type {} but {what} is of type {}",
                    target.column,
                    parse.format_type_be(attrtype)?,
                    parse.format_type_be(type_id)?
                ),
            )
            .with_hint("You will need to rewrite or cast the expression."));
        };
        *expr = coerced;
        Ok(())
    }

    /// Converts `body`, the typed expression of the body of an SQL function
    /// that a call puts in its place, to `result`, the type of the call
    /// (`check_sql_fn_retval` for a body that is one SELECT of one
    /// expression, after `resolveTargetListUnknowns` made the column text
    /// when it had no type).
    pub(crate) fn function_result(
        &mut self,
        body: &mut Expr,
        result: ValueType,
        context: &dyn BoundTypes,
    ) -> Result<()> {
        let mut parse = self.parse(context);
        let rettype = result.ty.id.0;
        let mut restype = parse.expr_type(body)?;
        if restype == UNKNOWNOID {
            let node = std::mem::take(body);
            *body = parse.coerce_type(
                node,
                restype,
                TEXTOID,
                -1,
                CoercionContext::Implicit,
                CoercionForm::ImplicitCast,
            )?;
            restype = TEXTOID;
        }
        if rettype == VOIDOID {
            // check_sql_fn_retval does not look at the body of a function
            // that returns void, and inline_function puts only a body of
            // type void in place of the call.
            // FIXME(pg-fmgr-sql): PostgreSQL runs such a function with the
            // executor of functions.c and discards the value of the body.
            // The engine has no such executor.
            if restype != VOIDOID {
                return Err(Error::unsupported(format!(
                    "a call of a function that returns void, whose body is of type {}, is not supported",
                    parse.format_type_be(restype)?
                )));
            }
            return Ok(());
        }
        if !matches!(
            parse.get_typtype(rettype),
            TYPTYPE_BASE | TYPTYPE_DOMAIN | TYPTYPE_ENUM | TYPTYPE_RANGE | TYPTYPE_MULTIRANGE
        ) {
            // FIXME(pg-composite): check_sql_fn_retval converts each column
            // of a row result, and inline_function does not inline it.
            return Err(Error::unsupported(format!(
                "a call of an SQL function that returns type {} is not supported",
                parse.format_type_be(rettype)?
            )));
        }
        // coerce_fn_result_column, with the type modifier -1.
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
            return Err(Error::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                format!(
                    "return type mismatch in function declared to return {}",
                    parse.format_type_be(rettype)?
                ),
            )
            .with_detail(format!(
                "Actual return type is {}.",
                parse.format_type_be(restype)?
            )));
        };
        *body = coerced;
        Ok(())
    }

    /// Makes `body`, the typed body of a strict SQL function that a call
    /// puts in its place, give NULL when an argument of the call is NULL.
    /// Parameter n of the function is a Param node of the type
    /// `parameters[n - 1]`. PostgreSQL does not call a strict function with
    /// a NULL argument: the result is NULL and the body does not run
    /// (ExecInterpExpr, EEOP_FUNCEXPR_STRICT). inline_function keeps the
    /// call, and so this check, when the body is not strict or does not
    /// read each parameter. Here the body takes the place of every call, so
    /// in these two cases it becomes
    /// `CASE WHEN $1 IS NOT NULL AND ... THEN body END`.
    // Workaround for the missing executor of SQL functions (functions.c).
    // The engine computes a subquery of `body` for a NULL argument too, and
    // the CASE then drops its value. That differs from PostgreSQL only when
    // the subquery raises an error for a NULL argument. No body of
    // pg_catalog does.
    // FIXME(pg-fmgr-sql): the executor of SQL functions replaces this.
    pub(crate) fn strict_function_body(
        &mut self,
        body: &mut Expr,
        parameters: &[DialectType],
        context: &dyn BoundTypes,
    ) -> Result<()> {
        let parse = self.parse(context);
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
            if parse.type_is_rowtype(ty.id.0)? {
                // FIXME(pg-composite): a row whose fields are all NULL is
                // not a NULL argument, but `IS NOT NULL` of a row tests
                // each field (NullTest with argisrow). A test of the row
                // value itself replaces this refusal.
                return Err(Error::unsupported(
                    "a call of a strict SQL function with a parameter of a row type, whose body is not strict, is not supported",
                ));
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

    /// Chooses the common type of `inputs` and converts each of them to it.
    /// `contexts` has the typing context of each input.
    pub(crate) fn unify(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn BoundTypes],
        place: UnifyPlace,
    ) -> Result<ValueType> {
        assert!(!inputs.is_empty(), "a column has at least one input");
        assert_eq!(inputs.len(), contexts.len());
        match place {
            UnifyPlace::Values => self.unify_values(inputs, contexts),
            UnifyPlace::Union => self.unify_set_operation(inputs, contexts, "UNION", false),
            UnifyPlace::UnionAll => self.unify_set_operation(inputs, contexts, "UNION", true),
            UnifyPlace::Intersect => self.unify_set_operation(inputs, contexts, "INTERSECT", false),
            UnifyPlace::Except => self.unify_set_operation(inputs, contexts, "EXCEPT", false),
            UnifyPlace::JoinUsing => self.unify_join_using(inputs, contexts),
        }
    }

    /// The part of `transformValuesClause` for one column of a VALUES list.
    fn unify_values(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn BoundTypes],
    ) -> Result<ValueType> {
        let types = self.input_types(inputs, contexts)?;
        let coltype = self.typer.select_common_type(&types, Some("VALUES"))?;
        for (input, context) in inputs.iter_mut().zip(contexts) {
            let node = std::mem::take(&mut **input);
            **input = self
                .parse(*context)
                .coerce_to_common_type(node, coltype, "VALUES")?;
        }
        let coltypmod = self.common_typmod(inputs, contexts, coltype)?;
        // The values of a column can have different collations: the column
        // has no collation then.
        let colcoll = self
            .common_collation(inputs, contexts)?
            .common_collation(&self.typer, true)?;
        Ok(value_type(coltype, coltypmod, colcoll))
    }

    /// The part of `transformSetOperationTree` for one column of a set
    /// operation. PostgreSQL types a set operation of more than two queries
    /// as a tree of operations of two inputs, from the left: so does this
    /// function, with a placeholder for the column of the operations to the
    /// left. `all` says whether the last operation is UNION ALL. The engine
    /// called the hook for each operation to the left before, with the
    /// operation that it is.
    fn unify_set_operation(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn BoundTypes],
        context_name: &str,
        all: bool,
    ) -> Result<ValueType> {
        if inputs.len() == 1 {
            // One input: the column has its type.
            let parse = self.parse(contexts[0]);
            parse.assign_expr_collations(inputs[0])?;
            return Ok(value_type(
                parse.expr_type(inputs[0])?,
                parse.expr_typmod(inputs[0])?,
                parse.expr_collation(inputs[0])?,
            ));
        }
        // The column of the operations so far (the SetToDefault node of
        // PostgreSQL's dummy target list).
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
                Some(placeholder) => self.parse(contexts[0]).expr_type(placeholder)?,
                None => self.parse(contexts[0]).expr_type(done[0])?,
            };
            let rcoltype = self.parse(rcontext).expr_type(rcolnode)?;
            let rescoltype = self
                .typer
                .select_common_type(&[lcoltype, rcoltype], Some(context_name))?;

            // PostgreSQL checks here that each input can be converted, and
            // converts a constant or a parameter with no type. Its planner
            // converts the other inputs to the type of the column when it
            // builds the target lists (generate_setop_tlist). The engine
            // has no such step, so every input is converted here.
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
                            self.parse(*context).assign_expr_collations(input)?;
                        }
                    }
                }
            }
            self.convert_set_operation_input(rcolnode, rcontext, rescoltype, context_name)?;

            // select_common_typmod and select_common_collation on the two
            // converted inputs.
            let lcolnode: &mut Expr = match &mut placeholder {
                Some(placeholder) => placeholder,
                None => &mut *done[0],
            };
            let mut state = CollationState::new();
            let lparse = self.parse(contexts[0]);
            let (ltype, ltypmod) = (lparse.expr_type(lcolnode)?, lparse.expr_typmod(lcolnode)?);
            lparse.merge_expr_collation(lcolnode, &mut state)?;
            let rparse = self.parse(rcontext);
            let (rtype, rtypmod) = (rparse.expr_type(rcolnode)?, rparse.expr_typmod(rcolnode)?);
            rparse.merge_expr_collation(rcolnode, &mut state)?;
            let rescoltypmod = if ltype == rescoltype && rtype == rescoltype && ltypmod == rtypmod {
                ltypmod
            } else {
                -1
            };
            // Only UNION ALL accepts inputs of different implicit
            // collations, and its column then has no collation. An earlier
            // call checked an operation to the left of the last one, so it
            // gives its collation here and no error.
            let none_ok = all || index + 1 < inputs.len();
            let rescolcoll = state.common_collation(&self.typer, none_ok)?;
            left = Some(value_type(rescoltype, rescoltypmod, rescolcoll));
        }
        Ok(left.expect("the loop ran for two or more inputs"))
    }

    /// Converts one input of a set operation to the type of its column.
    fn convert_set_operation_input(
        &mut self,
        input: &mut Expr,
        context: &dyn BoundTypes,
        rescoltype: Oid,
        context_name: &str,
    ) -> Result<()> {
        let mut parse = self.parse(context);
        let node = std::mem::take(input);
        *input = parse.coerce_to_common_type(node, rescoltype, context_name)?;
        Ok(())
    }

    /// `buildMergedJoinVar` without the choice of the output: the two
    /// columns that JOIN USING merges, each converted to the type of the
    /// merged column.
    fn unify_join_using(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn BoundTypes],
    ) -> Result<ValueType> {
        assert_eq!(inputs.len(), 2, "JOIN USING merges two columns");
        let types = self.input_types(inputs, contexts)?;
        let outcoltype = self.typer.select_common_type(&types, Some("JOIN/USING"))?;
        let outcoltypmod = self.common_typmod(inputs, contexts, outcoltype)?;
        for ((input, context), vartype) in inputs.iter_mut().zip(contexts).zip(types) {
            let mut parse = self.parse(*context);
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
        let left = self.parse(contexts[0]).expr_collation(inputs[0])?;
        let right = self.parse(contexts[1]).expr_collation(inputs[1])?;
        if left != right {
            // FIXME(pg-typer-contract): the merged column is the left
            // column, the right column or a COALESCE of both, which the kind
            // of the join decides. The hook does not say the kind of the
            // join, so it cannot give the collation of the merged column
            // when the two columns differ in it.
            return Err(Error::unsupported(
                "JOIN USING of columns with different collations is not supported",
            ));
        }
        Ok(value_type(outcoltype, outcoltypmod, left))
    }

    /// The type of each input, in its own context.
    fn input_types(
        &mut self,
        inputs: &[&mut Expr],
        contexts: &[&dyn BoundTypes],
    ) -> Result<Vec<Oid>> {
        let mut types = Vec::with_capacity(inputs.len());
        for (input, context) in inputs.iter().zip(contexts) {
            types.push(self.parse(*context).expr_type(input)?);
        }
        Ok(types)
    }

    /// `select_common_typmod` for inputs of different contexts.
    fn common_typmod(
        &mut self,
        inputs: &[&mut Expr],
        contexts: &[&dyn BoundTypes],
        common_type: Oid,
    ) -> Result<i32> {
        let mut result = -1;
        for (index, (input, context)) in inputs.iter().zip(contexts).enumerate() {
            let parse = self.parse(*context);
            if parse.expr_type(input)? != common_type {
                return Ok(-1);
            }
            let typmod = parse.expr_typmod(input)?;
            if index == 0 {
                result = typmod;
            } else if result != typmod {
                return Ok(-1);
            }
        }
        Ok(result)
    }

    /// The walk of `select_common_collation` for inputs of different
    /// contexts.
    fn common_collation(
        &mut self,
        inputs: &mut [&mut Expr],
        contexts: &[&dyn BoundTypes],
    ) -> Result<CollationState> {
        let mut state = CollationState::new();
        for (input, context) in inputs.iter_mut().zip(contexts) {
            self.parse(*context)
                .merge_expr_collation(input, &mut state)?;
        }
        Ok(state)
    }

    /// Completes the result list of a query. A column of a query that is no
    /// arm of a set operation and no source of an INSERT, and that still has
    /// no type, becomes text (`resolveTargetListUnknowns`).
    pub(crate) fn finish_result_list(
        &mut self,
        columns: &mut [&mut Expr],
        usage: ResultListUse,
        context: &dyn BoundTypes,
    ) -> Result<()> {
        match usage {
            ResultListUse::Query => {}
            // The set operation or the assignment gives the column the type
            // of its target.
            ResultListUse::SetOperationArm | ResultListUse::InsertSource => return Ok(()),
        }
        let mut parse = self.parse(context);
        for column in columns {
            let restype = parse.expr_type(column)?;
            if restype == UNKNOWNOID {
                let node = std::mem::take(&mut **column);
                **column = parse.coerce_type(
                    node,
                    restype,
                    TEXTOID,
                    -1,
                    CoercionContext::Implicit,
                    CoercionForm::ImplicitCast,
                )?;
                // The engine completed the column before, so the new node
                // gets its collation here.
                parse.assign_expr_collations(column)?;
            }
        }
        Ok(())
    }

    /// The type and the collation of `expr`, which is typed (`exprType`,
    /// `exprTypmod` and `exprCollation`).
    pub(crate) fn value_type(&self, expr: &Expr, context: &dyn BoundTypes) -> Result<ValueType> {
        Ok(value_type(
            nodes::expr_type(context, expr)?,
            nodes::expr_typmod(context, expr)?,
            nodes::expr_collation(context, expr)?,
        ))
    }

    /// The type that the recursive term of a recursive CTE reads for a
    /// column that has the type `non_recursive` in the non-recursive term
    /// (`analyzeCTETargetList`). A column with no type yet is text. It
    /// keeps a collation that it has, because the column can be
    /// `'foo' COLLATE "bar"`.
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

    /// The check of `analyzeCTE` for column `index` of the recursive CTE
    /// `name`: `declared` is its type in the non-recursive term, and
    /// `overall` is the type that the union of both terms gave it.
    pub(crate) fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ValueType,
        overall: ValueType,
    ) -> Result<()> {
        let varattno = index + 1;
        if declared.ty != overall.ty {
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "recursive query \"{name}\" column {varattno} has type {} in non-recursive term but type {} overall",
                    self.typer
                        .format_type_with_typemod(declared.ty.id.0, declared.ty.modifier.0)?,
                    self.typer
                        .format_type_with_typemod(overall.ty.id.0, overall.ty.modifier.0)?
                ),
            )
            .with_hint("Cast the output of the non-recursive term to the correct type."));
        }
        if declared.collation != overall.collation {
            return Err(Error::new(
                errcodes::ERRCODE_COLLATION_MISMATCH,
                format!(
                    "recursive query \"{name}\" column {varattno} has collation \"{}\" in non-recursive term but collation \"{}\" overall",
                    get_collation_name(&*self.typer.catalog, declared.collation.0),
                    get_collation_name(&*self.typer.catalog, overall.collation.0)
                ),
            )
            .with_hint("Use the COLLATE clause to set the collation of the non-recursive term."));
        }
        Ok(())
    }

    /// Ends the statement: the type of each parameter. Fails when a
    /// parameter has no type (the check of `exec_parse_message` and of
    /// PREPARE).
    pub(crate) fn finish_statement(&mut self) -> Result<Vec<DialectType>> {
        // FIXME(pg-typer-contract): here the parameter types are final, and
        // PostgreSQL runs check_variable_parameters over the whole statement
        // (parse_analyze_varparams). It refuses a parameter node whose type
        // is not the final type of its parameter, with SQLSTATE 42P08 "could
        // not determine data type of parameter $n": a use that left the
        // parameter unknown before a later use typed it, as in `$1 IS NULL
        // AND $1 = 1`. This hook gets no tree, so it cannot walk the
        // statement. The port of the check was removed because nothing
        // called it. A hook that gets the typed expressions of the statement
        // would let the check run here.
        let mut types = Vec::with_capacity(self.params.types.len());
        for (index, ptype) in self.params.types.iter().enumerate() {
            if *ptype == INVALID_OID || *ptype == UNKNOWNOID {
                return Err(Error::new(
                    errcodes::ERRCODE_INDETERMINATE_DATATYPE,
                    format!("could not determine data type of parameter ${}", index + 1),
                ));
            }
            types.push(dialect_type(*ptype, -1));
        }
        Ok(types)
    }
}

impl crate::typing::typer::Parse<'_> {
    /// `contain_nonstrict_functions` of clauses.c: whether `expr` has a
    /// node that can give a value that is not NULL for a NULL input. An
    /// answer of false means that `expr` is NULL when a parameter that it
    /// reads is NULL.
    fn contain_nonstrict_functions(&self, expr: &Expr) -> Result<bool> {
        let mut args_only: Option<&Expr> = None;
        match expr {
            // BoolExpr: AND and OR are not strict, NOT is.
            Expr::Unary(turso_ast::UnaryOperator::Not, _) => {}
            // A Var. The body of a function has none.
            Expr::Column { .. } => {}
            Expr::Typed(node) => match node.as_ref() {
                Typed::Func { function, .. }
                | Typed::Op { function, .. }
                | Typed::ScalarArrayOp { function, .. } => {
                    if !self.proc_row(function.0)?.proisstrict {
                        return Ok(true);
                    }
                }
                // CoerceViaIO and ArrayCoerceExpr are strict whatever the
                // functions that they call are, so only `arg` counts.
                Typed::CoerceViaIo { arg, .. } | Typed::ArrayCoerce { arg, .. } => {
                    args_only = Some(arg);
                }
                // The fetch of each subscript handler of pg_catalog is
                // strict (fetch_strict in arraysubs.c and jsonbsubs.c), and
                // the node of an assignment is not a value of a body.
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
                // Name binding puts the body in place of such a call
                // before it gives the expression to this function.
                | Typed::InlinableCall { .. } => return Ok(true),
            },
            // AND, OR, a NullTest, a SubLink, and each node of SQL syntax
            // that the typer gives no typed node.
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

/// Sets `read[n - 1]` for each parameter n that `expr`, the typed body of
/// an SQL function, reads outside of a subquery.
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

/// Refuses a row constructor that `expr` uses as a value. A row comparison,
/// an IN list of rows and a multi-column assignment take the fields of the
/// row before this place, so a row that is left is a value of the type
/// record.
// FIXME(pg-composite): PostgreSQL computes a RowExpr to a record value,
// which a result column, a function argument or an aggregate can take. The
// engine has no stored form for a record, and its code fails with SQLite's
// "row value misused". A record value in the engine replaces this refusal.
fn refuse_row_value(expr: &Expr) -> Result<()> {
    let Expr::Typed(node) = expr else {
        return Ok(());
    };
    match node.as_ref() {
        Typed::Row { .. } => {
            return Err(Error::unsupported(
                "a row value as a value is not supported",
            ));
        }
        // The engine refuses a null test of a row with its own message.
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
