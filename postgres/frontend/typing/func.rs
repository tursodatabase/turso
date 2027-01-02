// Translated from PostgreSQL 18.4, src/backend/parser/parse_func.c and src/backend/parser/parse_agg.c. See licenses/postgres-license.md.

//! Port of parse_func.c and parse_agg.c: picks the pg_proc row of a call from its argument
//! types, and builds the node that runs it. Example: `length('abc')` resolves to `length(text)`.

use turso_ast::typed::{CallKind, CallResolution, CallTarget};
use turso_ast::{
    self as ast, CoercionForm, CollationId, ColumnTypes, Distinctness, Expr, FunctionId,
    NullsOrder, SortOrder, SortedColumn, TypeId, Typed, ValueType,
};
use turso_pg_parser::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_array_type, get_base_type, is_preferred_type, ANYOID,
    RECORDOID, TYPCATEGORY_INVALID, UNKNOWNOID,
};
use crate::functions::regproc::FUNC_MAX_ARGS;
use crate::functions::ruleutils::{
    PROKIND_AGGREGATE, PROKIND_FUNCTION, PROKIND_PROCEDURE, PROKIND_WINDOW,
};
use crate::functions::session::split_constant_list;
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::coerce::{CoercionContext, CoercionPath};
use crate::typing::namespace::{funcname_get_candidates, Candidate, QualifiedName};
use crate::typing::nodes::{
    dialect_type, for_each_child, is_const, is_param, select_common_typmod, typed,
};
use crate::typing::oids::*;
use crate::typing::typer::{ParseState, TyperState};
use turso_core::{LimboError, Result};

/// Port of `FuncDetailCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FuncDetailCode {
    NotFound,
    /// Several functions match, and none is the best.
    Multiple,
    Normal,
    Procedure,
    Aggregate,
    WindowFunc,
    /// The name is a type name, so the call is a cast. Example: `int4('7')` is `'7'::int4`.
    Coercion,
}

/// What `func_get_detail` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FuncDetail {
    pub(super) code: FuncDetailCode,
    pub(super) funcid: Oid,
    rettype: Oid,
    retset: bool,
    /// How many arguments the variadic parameter takes.
    nvargs: usize,
    /// The variadic parameter's element type, or 0.
    vatype: Oid,
    /// The declared argument types, with defaults.
    true_typeids: Vec<Oid>,
    /// How many arguments come from the function's defaults.
    ndargs: usize,
}

impl FuncDetail {
    fn without_function(code: FuncDetailCode) -> Self {
        Self {
            code,
            funcid: INVALID_OID,
            rettype: INVALID_OID,
            retset: false,
            nvargs: 0,
            vatype: INVALID_OID,
            true_typeids: Vec::new(),
            ndargs: 0,
        }
    }
}

impl TyperState {
    /// Port of `func_match_argtypes`.
    pub(super) fn func_match_argtypes(
        &self,
        input_typeids: &[Oid],
        raw_candidates: Vec<Candidate>,
    ) -> Result<Vec<Candidate>> {
        let mut candidates = Vec::new();
        for current_candidate in raw_candidates {
            if self.can_coerce_type(
                input_typeids,
                &current_candidate.args[..input_typeids.len()],
                CoercionContext::Implicit,
            )? {
                candidates.push(current_candidate);
            }
        }
        Ok(candidates)
    }

    /// Port of `func_select_candidate`. Returns None when no rule picks one.
    /// Example: `length('abc')` matches length(text), length(bytea) and others. The untyped
    /// argument prefers the string category, and text is its preferred type.
    pub(super) fn func_select_candidate(
        &self,
        input_typeids: &[Oid],
        candidates: Vec<Candidate>,
    ) -> Result<Option<Candidate>> {
        let nargs = input_typeids.len();
        if nargs > FUNC_MAX_ARGS {
            return Err(too_many_arguments());
        }
        let mut input_base_typeids = Vec::with_capacity(nargs);
        let mut nunknowns = 0;
        for &input_typeid in input_typeids {
            if input_typeid != UNKNOWNOID {
                input_base_typeids.push(get_base_type(self, input_typeid)?);
            } else {
                input_base_typeids.push(UNKNOWNOID);
                nunknowns += 1;
            }
        }

        let mut candidates = keep_best(candidates, |candidate| {
            Ok((0..nargs)
                .filter(|&i| {
                    input_base_typeids[i] != UNKNOWNOID
                        && candidate.args[i] == input_base_typeids[i]
                })
                .count())
        })?;
        if candidates.len() == 1 {
            return Ok(candidates.pop());
        }

        let mut slot_category = Vec::with_capacity(nargs);
        for &input_base_typeid in &input_base_typeids {
            slot_category.push(self.type_category(input_base_typeid)?);
        }
        let mut candidates = keep_best(candidates, |candidate| {
            let mut nmatch = 0;
            for i in 0..nargs {
                if input_base_typeids[i] != UNKNOWNOID
                    && (candidate.args[i] == input_base_typeids[i]
                        || is_preferred_type(self, slot_category[i], candidate.args[i])?)
                {
                    nmatch += 1;
                }
            }
            Ok(nmatch)
        })?;
        if candidates.len() == 1 {
            return Ok(candidates.pop());
        }

        if nunknowns == 0 {
            return Ok(None);
        }

        // An untyped argument looks like a string, so the string category wins. Two other
        // categories are a conflict, and then this rule picks nothing.
        let mut resolved_unknowns = false;
        let mut slot_has_preferred_type = vec![false; nargs];
        for i in 0..nargs {
            if input_base_typeids[i] != UNKNOWNOID {
                continue;
            }
            resolved_unknowns = true;
            slot_category[i] = TYPCATEGORY_INVALID;
            slot_has_preferred_type[i] = false;
            let mut have_conflict = false;
            for current_candidate in &candidates {
                let (current_category, current_is_preferred) =
                    self.get_type_category_preferred(current_candidate.args[i])?;
                if slot_category[i] == TYPCATEGORY_INVALID {
                    slot_category[i] = current_category;
                    slot_has_preferred_type[i] = current_is_preferred;
                } else if current_category == slot_category[i] {
                    slot_has_preferred_type[i] |= current_is_preferred;
                } else if current_category == TYPCATEGORY_STRING {
                    slot_category[i] = current_category;
                    slot_has_preferred_type[i] = current_is_preferred;
                } else {
                    have_conflict = true;
                }
            }
            if have_conflict && slot_category[i] != TYPCATEGORY_STRING {
                resolved_unknowns = false;
                break;
            }
        }
        if resolved_unknowns {
            let mut kept = Vec::new();
            for current_candidate in &candidates {
                let mut keepit = true;
                for i in 0..nargs {
                    if input_base_typeids[i] != UNKNOWNOID {
                        continue;
                    }
                    let (current_category, current_is_preferred) =
                        self.get_type_category_preferred(current_candidate.args[i])?;
                    if current_category != slot_category[i]
                        || (slot_has_preferred_type[i] && !current_is_preferred)
                    {
                        keepit = false;
                        break;
                    }
                }
                if keepit {
                    kept.push(current_candidate.clone());
                }
            }
            if !kept.is_empty() {
                candidates = kept;
            }
            if candidates.len() == 1 {
                return Ok(candidates.pop());
            }
        }

        if nunknowns < nargs {
            let mut known_type = UNKNOWNOID;
            for &input_base_typeid in &input_base_typeids {
                if input_base_typeid == UNKNOWNOID {
                    continue;
                }
                if known_type == UNKNOWNOID {
                    known_type = input_base_typeid;
                } else if known_type != input_base_typeid {
                    known_type = UNKNOWNOID;
                    break;
                }
            }
            if known_type != UNKNOWNOID {
                let assumed = vec![known_type; nargs];
                let mut last_candidate = None;
                let mut ncandidates = 0;
                for current_candidate in &candidates {
                    if self.can_coerce_type(
                        &assumed,
                        &current_candidate.args[..nargs],
                        CoercionContext::Implicit,
                    )? {
                        ncandidates += 1;
                        if ncandidates > 1 {
                            break;
                        }
                        last_candidate = Some(current_candidate.clone());
                    }
                }
                if ncandidates == 1 {
                    return Ok(last_candidate);
                }
            }
        }
        Ok(None)
    }

    /// Port of `func_get_detail` with no argument names, for a call that is not `CALL`. So
    /// `expand_defaults` is true and `include_out_arguments` is false.
    /// - `first_arg`: the call's first argument, if any.
    pub(super) fn func_get_detail(
        &self,
        funcname: QualifiedName<'_>,
        first_arg: Option<&Expr>,
        argtypes: &[Oid],
        expand_variadic: bool,
    ) -> Result<FuncDetail> {
        let nargs = argtypes.len();
        let raw_candidates = funcname_get_candidates(
            &*self.catalog,
            &*self.env,
            &self.path,
            funcname,
            Some(nargs),
            expand_variadic,
            true,
            false,
        )?;

        let mut best_candidate = raw_candidates
            .iter()
            .find(|candidate| nargs == 0 || candidate.args[..nargs] == *argtypes)
            .cloned();

        if best_candidate.is_none() {
            // A one-argument call named after a type can be a cast with no function: a relabel,
            // a conversion through text, or an untyped constant.
            if let (1, Some(arg1)) = (nargs, first_arg) {
                let target_type = self.func_name_as_type(funcname)?;
                if oid_is_valid(target_type) {
                    let source_type = argtypes[0];
                    let iscoercion = if source_type == UNKNOWNOID && is_const(arg1) {
                        true
                    } else {
                        match self.find_coercion_pathway(
                            target_type,
                            source_type,
                            CoercionContext::Explicit,
                        )? {
                            CoercionPath::RelabelType => true,
                            // `rel.text` and `text(rel)` name a column called text.
                            CoercionPath::CoerceViaIo => {
                                !((source_type == RECORDOID || self.is_complex(source_type)?)
                                    && self.type_category(target_type)? == TYPCATEGORY_STRING)
                            }
                            CoercionPath::None
                            | CoercionPath::Func(_)
                            | CoercionPath::ArrayCoerce => false,
                        }
                    };
                    if iscoercion {
                        return Ok(FuncDetail {
                            rettype: target_type,
                            true_typeids: argtypes.to_vec(),
                            ..FuncDetail::without_function(FuncDetailCode::Coercion)
                        });
                    }
                }
            }

            if !raw_candidates.is_empty() {
                let mut current_candidates = self.func_match_argtypes(argtypes, raw_candidates)?;
                if current_candidates.len() == 1 {
                    best_candidate = current_candidates.pop();
                } else if current_candidates.len() > 1 {
                    best_candidate = self.func_select_candidate(argtypes, current_candidates)?;
                    if best_candidate.is_none() {
                        return Ok(FuncDetail::without_function(FuncDetailCode::Multiple));
                    }
                }
            }
        }

        let Some(best_candidate) = best_candidate else {
            return Ok(FuncDetail::without_function(FuncDetailCode::NotFound));
        };
        // An oid of 0 marks two functions that the call cannot tell apart.
        if !oid_is_valid(best_candidate.oid) {
            return Ok(FuncDetail::without_function(FuncDetailCode::Multiple));
        }
        let pform = self.proc_row(best_candidate.oid)?;
        assert!(
            best_candidate.ndargs <= pform.pronargdefaults,
            "a candidate uses only the defaults that pg_proc has"
        );
        let code = match pform.prokind {
            PROKIND_AGGREGATE => FuncDetailCode::Aggregate,
            PROKIND_FUNCTION => FuncDetailCode::Normal,
            PROKIND_PROCEDURE => FuncDetailCode::Procedure,
            PROKIND_WINDOW => FuncDetailCode::WindowFunc,
            other => unreachable!("pg_proc has no prokind {other}"),
        };
        Ok(FuncDetail {
            code,
            funcid: best_candidate.oid,
            rettype: pform.prorettype,
            retset: pform.proretset,
            nvargs: best_candidate.nvargs,
            vatype: pform.provariadic,
            true_typeids: best_candidate.args,
            ndargs: best_candidate.ndargs,
        })
    }

    /// Port of `FuncNameAsType`. Returns 0 when the name is not a type or is a composite type.
    fn func_name_as_type(&self, funcname: QualifiedName<'_>) -> Result<Oid> {
        let typtup = match funcname.schema {
            Some(schema) => {
                let Some(namespace) = self.catalog.namespace_by_name(schema) else {
                    return Ok(INVALID_OID);
                };
                let Some(typoid) = self.catalog.type_by_name(funcname.name, namespace) else {
                    return Ok(INVALID_OID);
                };
                existing_type_row(self, typoid)?
            }
            None => {
                let type_name = ast::Type {
                    namespace: None,
                    name: funcname.name.to_string(),
                    size: None,
                    array_dimensions: 0,
                };
                let Some((typtup, _)) = self.lookup_type_name(&type_name, false)? else {
                    return Ok(INVALID_OID);
                };
                typtup
            }
        };
        if typtup.typisdefined && !oid_is_valid(typtup.typrelid) {
            Ok(typtup.oid)
        } else {
            Ok(INVALID_OID)
        }
    }

    /// Port of `resolve_aggregate_transtype`.
    pub(crate) fn resolve_aggregate_transtype(
        &self,
        aggfuncid: Oid,
        mut aggtranstype: Oid,
        input_types: &[Oid],
    ) -> Result<Oid> {
        if is_polymorphic_type(aggtranstype) {
            let mut declared_arg_types = self.proc_row(aggfuncid)?.proargtypes.to_vec();
            let agg_nargs = declared_arg_types.len();
            assert!(
                agg_nargs <= input_types.len(),
                "the call has the arguments that the aggregate declares"
            );
            aggtranstype = self.enforce_generic_type_consistency(
                &input_types[..agg_nargs],
                &mut declared_arg_types,
                aggtranstype,
            )?;
        }
        Ok(aggtranstype)
    }
}

/// Keeps the candidates with the highest count, in order.
fn keep_best(
    candidates: Vec<Candidate>,
    mut count: impl FnMut(&Candidate) -> Result<usize>,
) -> Result<Vec<Candidate>> {
    let mut best: Vec<Candidate> = Vec::new();
    let mut nbest_match = 0;
    for current_candidate in candidates {
        let nmatch = count(&current_candidate)?;
        if nmatch > nbest_match || best.is_empty() {
            nbest_match = nmatch;
            best.clear();
            best.push(current_candidate);
        } else if nmatch == nbest_match {
            best.push(current_candidate);
        }
    }
    Ok(best)
}

fn too_many_arguments() -> LimboError {
    Report::new(
        errcodes::ERRCODE_TOO_MANY_ARGUMENTS,
        format!("cannot pass more than {FUNC_MAX_ARGS} arguments to a function"),
    )
    .into()
}

/// The parts of a call that `ParseFuncOrColumn` reads.
struct CallParts<'a> {
    funcname: &'a str,
    /// The typed arguments. The WITHIN GROUP arguments follow the direct arguments.
    fargs: Vec<Expr>,
    agg_star: bool,
    agg_distinct: bool,
    /// The number of ORDER BY or WITHIN GROUP terms.
    agg_order_len: usize,
    agg_within_group: bool,
    agg_filter: bool,
    over: bool,
}

/// What `ParseFuncOrColumn` returns.
enum ResolvedCall {
    /// The name is a type name, so the call is a cast.
    Coercion { target: Oid, expr: Expr },
    Function {
        funcid: Oid,
        kind: CallKind,
        rettype: Oid,
        /// Converted to the parameter types. Variadic arguments are one array, and the
        /// defaults that the call uses follow the written arguments.
        fargs: Vec<Expr>,
    },
}

impl ParseState<'_> {
    /// Port of `make_fn_arguments`.
    pub(super) fn make_fn_arguments(
        &mut self,
        fargs: &mut [Expr],
        actual_arg_types: &[Oid],
        declared_arg_types: &[Oid],
    ) -> Result<()> {
        for (i, farg) in fargs.iter_mut().enumerate() {
            if actual_arg_types[i] != declared_arg_types[i] {
                let node = std::mem::take(farg);
                *farg = self.coerce_type(
                    node,
                    actual_arg_types[i],
                    declared_arg_types[i],
                    -1,
                    CoercionContext::Implicit,
                    CoercionForm::ImplicitCast,
                )?;
            }
        }
        Ok(())
    }

    /// Port of `transformFuncCall` for a call whose arguments are typed.
    /// Aggregate, window and set-returning calls keep the call node, because the binder
    /// writes their node. Collations are set later by `assign_expr_collations`.
    pub(super) fn transform_func_call(&mut self, node: &mut Expr) -> Result<CallResolution> {
        let (
            name,
            distinctness,
            args,
            order_by,
            mut within_group,
            filter_over,
            schema_expr,
            agg_star,
        ) = match std::mem::take(node) {
            Expr::FunctionCall {
                name,
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
                schema_expr,
            } => (
                name,
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
                schema_expr,
                false,
            ),
            Expr::FunctionCallStar {
                name,
                filter_over,
                schema_expr,
            } => (
                name,
                None,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                filter_over,
                schema_expr,
                true,
            ),
            other => {
                let node: &'static str = (&other).into();
                unreachable!("transform_func_call gets a call, not {node}");
            }
        };
        let agg_within_group = !within_group.is_empty();
        let agg_distinct = matches!(distinctness, Some(Distinctness::Distinct));
        let over = filter_over.over_clause.is_some();
        // The WITHIN GROUP arguments count as arguments for the lookup and the conversions.
        let mut fargs: Vec<Expr> = args.into_iter().map(|arg| *arg).collect();
        for sorted in &mut within_group {
            fargs.push(std::mem::take(&mut *sorted.expr));
        }
        let resolved = self.parse_func_or_column(CallParts {
            funcname: name.as_str(),
            fargs,
            agg_star,
            agg_distinct,
            agg_order_len: if agg_within_group {
                within_group.len()
            } else {
                order_by.len()
            },
            agg_within_group,
            agg_filter: filter_over.filter_clause.is_some(),
            over,
        })?;
        let (funcid, kind, rettype, mut fargs) = match resolved {
            ResolvedCall::Coercion { target, expr } => {
                // A cast to the type that the call names. It calls no function of that name.
                let result = ValueType {
                    ty: dialect_type(self.expr_type(&expr)?, self.expr_typmod(&expr)?),
                    collation: CollationId::NONE,
                };
                *node = expr;
                return Ok(CallResolution {
                    target: CallTarget::Cast(TypeId(target)),
                    kind: CallKind::Scalar,
                    result,
                    input_collation: CollationId::NONE,
                });
            }
            ResolvedCall::Function {
                funcid,
                kind,
                rettype,
                fargs,
            } => (funcid, kind, rettype, fargs),
        };
        let result = dialect_type(rettype, -1);
        let chosen = CallResolution {
            target: CallTarget::Function(FunctionId(funcid)),
            kind,
            result: ValueType {
                ty: result,
                collation: CollationId::NONE,
            },
            input_collation: CollationId::NONE,
        };
        if kind == CallKind::Scalar {
            *node = typed(Typed::Func {
                function: FunctionId(funcid),
                args: fargs,
                result,
                collation: CollationId::NONE,
                input_collation: CollationId::NONE,
                format: CoercionForm::ExplicitCall,
            });
            return Ok(chosen);
        }
        if agg_within_group {
            let aggregated = fargs.split_off(fargs.len() - within_group.len());
            for (sorted, arg) in within_group.iter_mut().zip(aggregated) {
                *sorted.expr = arg;
            }
        }
        if matches!(kind, CallKind::Window { .. }) {
            let mut found = CallLevels::default();
            for arg in &fargs {
                found.add(self.cx, arg);
            }
            if found.window {
                return Err(Report::new(
                    errcodes::ERRCODE_WINDOWING_ERROR,
                    "window function calls cannot be nested",
                )
                .into());
            }
        }
        // Core makes the Aggregate or WindowFunc node, after it has checked that the call is
        // allowed here.
        // FIXME(pg-typed-call): `SELECT generate_series(1, 3)` returns many rows. PostgreSQL has
        // a node for that (a FuncExpr with funcretset). We do not, so the call gets no type.
        let args: Vec<Box<Expr>> = fargs.into_iter().map(Box::new).collect();
        *node = if agg_star {
            assert!(args.is_empty(), "f(*) has no arguments");
            Expr::FunctionCallStar {
                name,
                filter_over,
                schema_expr,
            }
        } else {
            Expr::FunctionCall {
                name,
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
                schema_expr,
            }
        };
        Ok(chosen)
    }

    /// The part of `transformAggregateCall` that types ORDER BY, WITHIN GROUP and DISTINCT, and
    /// then checks the calls in the parts of the aggregate. `count(DISTINCT sum(a) ORDER BY a)`
    /// fails with 42P10, because the check of DISTINCT comes first.
    pub(super) fn transform_aggregate_call(&mut self, call: &mut Expr) -> Result<()> {
        let (distinctness, args, order_by, within_group, filter_over) = match call {
            Expr::FunctionCall {
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
                ..
            } => (distinctness, args, order_by, within_group, filter_over),
            // `count(*)` has no arguments and no ORDER BY.
            Expr::FunctionCallStar { filter_over, .. } => {
                let filter = filter_over.filter_clause.as_deref();
                return check_agg_arguments(self.cx, [], [], filter, false);
            }
            other => {
                let node: &'static str = (&*other).into();
                unreachable!("transform_aggregate_call gets an aggregate call, not {node}");
            }
        };
        for sorted in order_by.iter_mut().chain(within_group.iter_mut()) {
            self.add_target_to_sort_list(&mut sorted.expr, sorted.order)?;
        }
        if matches!(distinctness, Some(Distinctness::Distinct)) {
            // With DISTINCT, each sort key must be an argument. The typed tree has no text
            // location, as equal() ignores it.
            if order_by.iter().any(|sorted| !args.contains(&sorted.expr)) {
                return Err(Report::new(
                    errcodes::ERRCODE_INVALID_COLUMN_REFERENCE,
                    "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
                )
                .into());
            }
            for arg in args.iter_mut() {
                self.add_distinct_aggregate_argument(arg)?;
            }
            // The input is sorted by the argument, NULLs last: `array_agg(DISTINCT x)`
            // returns `{1,3,NULL}`. Core sorts so for this ORDER BY.
            if let ([arg], true) = (args.as_slice(), order_by.is_empty()) {
                order_by.push(SortedColumn {
                    expr: arg.clone(),
                    order: None,
                    nulls: Some(NullsOrder::Last),
                });
            }
        }
        check_agg_arguments(
            self.cx,
            args.iter().map(|arg| &**arg),
            order_by
                .iter()
                .chain(within_group.iter())
                .map(|sorted| &*sorted.expr),
            filter_over.filter_clause.as_deref(),
            !within_group.is_empty(),
        )
    }

    /// Port of `ParseFuncOrColumn` for a call in function syntax.
    fn parse_func_or_column(&mut self, parts: CallParts<'_>) -> Result<ResolvedCall> {
        let CallParts {
            funcname: funcname_text,
            fargs,
            agg_star,
            agg_distinct,
            agg_order_len,
            agg_within_group,
            agg_filter,
            over,
        } = parts;
        // The AST writes a qualified name as `schema.name`.
        let funcname = match funcname_text.split_once('.') {
            Some((schema, name)) => QualifiedName {
                schema: Some(schema),
                name,
            },
            None => QualifiedName::unqualified(funcname_text),
        };
        if fargs.len() > FUNC_MAX_ARGS {
            return Err(too_many_arguments());
        }
        // A void argument is no argument. A JDBC driver sends one for a procedure's result.
        let mut actual_arg_types: Vec<Oid> = Vec::with_capacity(fargs.len());
        let mut kept: Vec<Expr> = Vec::with_capacity(fargs.len());
        for arg in fargs {
            let argtype = self.expr_type(&arg)?;
            if argtype == VOIDOID && is_param(&arg) && !agg_within_group {
                continue;
            }
            actual_arg_types.push(argtype);
            kept.push(arg);
        }
        let mut fargs = kept;
        let nargs = fargs.len();

        // `name(table)` can select a column.
        let could_be_projection = nargs == 1
            && agg_order_len == 0
            && !agg_filter
            && !agg_star
            && !agg_distinct
            && !over
            && (actual_arg_types[0] == RECORDOID || self.is_complex(actual_arg_types[0])?);

        // FIXME(pg-variadic): the AST does not mark `VARIADIC` on the last argument, so no
        // call has it and the lookup always expands variadic parameters. A flag in the call
        // node replaces this.
        let detail = self.func_get_detail(funcname, fargs.first(), &actual_arg_types, true)?;
        let fdresult = detail.code;
        let signature = self.func_signature_string(funcname_text, &actual_arg_types)?;
        let wrong_object = |message: String| -> LimboError {
            Report::new(errcodes::ERRCODE_WRONG_OBJECT_TYPE, message).into()
        };

        if fdresult == FuncDetailCode::Procedure {
            return Err(Report::new(
                errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                format!("{signature} is a procedure"),
            )
            .hint("To call a procedure, use CALL.")
            .into());
        }

        if matches!(fdresult, FuncDetailCode::Normal | FuncDetailCode::Coercion) {
            if agg_star {
                return Err(wrong_object(format!(
                    "{funcname}(*) specified, but {funcname} is not an aggregate function"
                )));
            }
            if agg_distinct {
                return Err(wrong_object(format!(
                    "DISTINCT specified, but {funcname} is not an aggregate function"
                )));
            }
            if agg_within_group {
                return Err(wrong_object(format!(
                    "WITHIN GROUP specified, but {funcname} is not an aggregate function"
                )));
            }
            if agg_order_len != 0 {
                return Err(wrong_object(format!(
                    "ORDER BY specified, but {funcname} is not an aggregate function"
                )));
            }
            if agg_filter {
                return Err(wrong_object(format!(
                    "FILTER specified, but {funcname} is not an aggregate function"
                )));
            }
            if over {
                return Err(wrong_object(format!(
                    "OVER specified, but {funcname} is not a window function nor an aggregate function"
                )));
            }
        }

        let mut declared_arg_types = detail.true_typeids.clone();
        match fdresult {
            FuncDetailCode::Normal => {}
            FuncDetailCode::Procedure => unreachable!("a procedure failed above"),
            FuncDetailCode::Aggregate => {
                let class_form = self.catalog.aggregate(detail.funcid).ok_or_else(|| {
                    Report::internal(format!(
                        "cache lookup failed for aggregate {}",
                        detail.funcid
                    ))
                })?;
                let aggkind = class_form.aggkind;
                let cat_direct_args = class_form.aggnumdirectargs as usize;
                if aggkind == AGGKIND_ORDERED_SET || aggkind == AGGKIND_HYPOTHETICAL {
                    if !agg_within_group {
                        return Err(wrong_object(format!(
                            "WITHIN GROUP is required for ordered-set aggregate {funcname}"
                        )));
                    }
                    if over {
                        return Err(Report::unsupported(format!(
                            "OVER is not supported for ordered-set aggregate {funcname}"
                        ))
                        .into());
                    }
                    assert!(
                        !agg_distinct,
                        "the grammar refuses DISTINCT with WITHIN GROUP"
                    );
                    let num_aggregated_args = agg_order_len;
                    let num_direct_args = nargs - num_aggregated_args;
                    let not_exist = |hint: String| {
                        Report::new(
                            errcodes::ERRCODE_UNDEFINED_FUNCTION,
                            format!("function {signature} does not exist"),
                        )
                        .hint(hint)
                        .into()
                    };
                    let plural = if cat_direct_args == 1 {
                        "argument"
                    } else {
                        "arguments"
                    };
                    let requires_direct = || {
                        not_exist(format!(
                            "There is an ordered-set aggregate {funcname}, but it requires {cat_direct_args} direct {plural}, not {num_direct_args}."
                        ))
                    };
                    if !oid_is_valid(detail.vatype) {
                        if num_direct_args != cat_direct_args {
                            return Err(requires_direct());
                        }
                    } else {
                        let mut pronargs = nargs;
                        if detail.nvargs > 1 {
                            pronargs -= detail.nvargs - 1;
                        }
                        if cat_direct_args < pronargs {
                            if num_direct_args != cat_direct_args {
                                return Err(requires_direct());
                            }
                        } else if aggkind == AGGKIND_HYPOTHETICAL {
                            // The variadic part has as many hypothetical as aggregated arguments.
                            if detail.nvargs != 2 * num_aggregated_args {
                                return Err(not_exist(format!(
                                    "To use the hypothetical-set aggregate {funcname}, the number of hypothetical direct arguments (here {}) must match the number of ordering columns (here {num_aggregated_args}).",
                                    detail.nvargs as i64 - num_aggregated_args as i64
                                )));
                            }
                        } else if detail.nvargs <= num_aggregated_args {
                            return Err(not_exist(format!(
                                "There is an ordered-set aggregate {funcname}, but it requires at least {cat_direct_args} direct {plural}."
                            )));
                        }
                    }
                    if aggkind == AGGKIND_HYPOTHETICAL {
                        self.unify_hypothetical_args(
                            &mut fargs,
                            num_aggregated_args,
                            &mut actual_arg_types,
                            &declared_arg_types,
                        )?;
                    }
                } else if agg_within_group {
                    return Err(wrong_object(format!(
                        "{funcname} is not an ordered-set aggregate, so it cannot have WITHIN GROUP"
                    )));
                }
            }
            FuncDetailCode::WindowFunc => {
                if !over {
                    return Err(wrong_object(format!(
                        "window function {funcname} requires an OVER clause"
                    )));
                }
                if agg_within_group {
                    return Err(wrong_object(format!(
                        "window function {funcname} cannot have WITHIN GROUP"
                    )));
                }
            }
            FuncDetailCode::Coercion => {
                // `int4('7')` is `'7'::int4`.
                let arg = fargs.remove(0);
                let expr = self.coerce_type(
                    arg,
                    actual_arg_types[0],
                    detail.rettype,
                    -1,
                    CoercionContext::Explicit,
                    CoercionForm::ExplicitCall,
                )?;
                return Ok(ResolvedCall::Coercion {
                    target: detail.rettype,
                    expr,
                });
            }
            FuncDetailCode::Multiple => {
                return Err(Report::new(
                    errcodes::ERRCODE_AMBIGUOUS_FUNCTION,
                    format!("function {signature} is not unique"),
                )
                .hint(
                    "Could not choose a best candidate function. \
                     You might need to add explicit type casts.",
                )
                .into());
            }
            FuncDetailCode::NotFound => {
                if could_be_projection {
                    // FIXME(pg-composite): selecting a column needs pg_attribute and a
                    // FieldSelect node. The typer has neither.
                    return Err(Report::unsupported(format!(
                        "the selection of a column with the call {signature} is not supported"
                    ))
                    .into());
                }
                let hint = if agg_order_len > 1 && !agg_within_group {
                    "No aggregate function matches the given name and argument types. \
                     Perhaps you misplaced ORDER BY; ORDER BY must appear \
                     after all regular arguments of the aggregate."
                } else {
                    "No function matches the given name and argument types. \
                     You might need to add explicit type casts."
                };
                return Err(Report::new(
                    errcodes::ERRCODE_UNDEFINED_FUNCTION,
                    format!("function {signature} does not exist"),
                )
                .hint(hint)
                .into());
            }
        }

        // The types of the used defaults count for the polymorphic types.
        let defaults = if detail.ndargs > 0 {
            self.function_defaults(detail.funcid, detail.ndargs)?
        } else {
            Vec::new()
        };
        if nargs + defaults.len() > FUNC_MAX_ARGS {
            return Err(too_many_arguments());
        }
        for default in &defaults {
            actual_arg_types.push(self.expr_type(default)?);
        }
        let rettype = self.enforce_generic_type_consistency(
            &actual_arg_types,
            &mut declared_arg_types,
            detail.rettype,
        )?;
        self.make_fn_arguments(&mut fargs, &actual_arg_types, &declared_arg_types)?;

        if !oid_is_valid(detail.vatype) {
            assert_eq!(
                detail.nvargs, 0,
                "a call with no VARIADIC element type passes no variadic arguments"
            );
        }
        // Variadic arguments become one array, unless the parameter is VARIADIC "any".
        if detail.nvargs > 0 && detail.vatype != ANYOID {
            let non_var_args = nargs - detail.nvargs;
            let vargs = fargs.split_off(non_var_args);
            let element_typeid = self.expr_type(&vargs[0])?;
            let array_typeid = get_array_type(self, element_typeid)?;
            if !oid_is_valid(array_typeid) {
                return Err(self.no_array_type(element_typeid)?);
            }
            fargs.push(typed(Typed::Array {
                ty: TypeId(array_typeid),
                element: TypeId(element_typeid),
                elements: vargs,
                multidims: false,
                collation: CollationId::NONE,
            }));
        }

        if !defaults.is_empty() {
            // PostgreSQL's planner adds the defaults to the call. Core has no such step,
            // so the node gets them here.
            if fdresult != FuncDetailCode::Normal
                || actual_arg_types[nargs..] != declared_arg_types[nargs..]
            {
                // FIXME(pg-catalog): PostgreSQL resolves a polymorphic argument with the type of
                // its default, and its planner adds the default (expand_function_arguments).
                // A port of both replaces this.
                // No pg_catalog function has such a default, and no aggregate has defaults.
                return Err(Report::unsupported(format!(
                    "the call {signature}, which uses the default of a polymorphic argument, is not supported"
                )).into());
            }
            fargs.extend(defaults);
        }

        let kind = if fdresult == FuncDetailCode::Normal {
            if detail.retset {
                // Core checks where the call is (check_srf_call_placement).
                CallKind::SetReturning
            } else {
                CallKind::Scalar
            }
        } else if fdresult == FuncDetailCode::Aggregate && !over {
            if fargs.is_empty() && !agg_star && !agg_within_group {
                return Err(wrong_object(format!(
                    "{funcname}(*) must be used to call a parameterless aggregate function"
                )));
            }
            if detail.retset {
                return Err(Report::new(
                    errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                    "aggregates cannot return sets",
                )
                .into());
            }
            CallKind::Aggregate
        } else {
            assert!(over, "a window function is called with OVER");
            assert!(!agg_within_group, "a window function has no WITHIN GROUP");
            let winagg = fdresult == FuncDetailCode::Aggregate;
            if agg_distinct {
                return Err(Report::unsupported(
                    "DISTINCT is not implemented for window functions",
                )
                .into());
            }
            if winagg && fargs.is_empty() && !agg_star {
                return Err(wrong_object(format!(
                    "{funcname}(*) must be used to call a parameterless aggregate function"
                )));
            }
            if agg_order_len != 0 {
                return Err(Report::unsupported(
                    "aggregate ORDER BY is not implemented for window functions",
                )
                .into());
            }
            if !winagg && agg_filter {
                return Err(Report::unsupported(
                    "FILTER is not implemented for non-aggregate window functions",
                )
                .into());
            }
            if detail.retset {
                return Err(Report::new(
                    errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                    "window functions cannot return sets",
                )
                .into());
            }
            CallKind::Window { aggregate: winagg }
        };

        // Do not complain about missing code for a window function yet. First the user must hear
        // that `WHERE lag(x) OVER () = 1` is not allowed (42P20).
        if kind != (CallKind::Window { aggregate: false }) {
            self.require_implementation(detail.funcid)?;
        }
        Ok(ResolvedCall::Function {
            funcid: detail.funcid,
            kind,
            rettype,
            fargs,
        })
    }

    /// Port of `unify_hypothetical_args`.
    fn unify_hypothetical_args(
        &mut self,
        fargs: &mut [Expr],
        num_aggregated_args: usize,
        actual_arg_types: &mut [Oid],
        declared_arg_types: &[Oid],
    ) -> Result<()> {
        let num_direct_args = fargs.len() - num_aggregated_args;
        let num_non_hypothetical_args = num_direct_args
            .checked_sub(num_aggregated_args)
            .expect("the function choice gives a hypothetical-set aggregate enough arguments");
        for hargpos in num_non_hypothetical_args..num_direct_args {
            let aargpos = num_direct_args + (hargpos - num_non_hypothetical_args);
            assert_eq!(
                declared_arg_types[hargpos], declared_arg_types[aargpos],
                "pg_proc gives a hypothetical-set aggregate the same type for both argument lists"
            );
            if declared_arg_types[hargpos] != ANYOID {
                continue;
            }
            // The aggregated argument goes first, so its type wins a tie.
            let pair = [&fargs[aargpos], &fargs[hargpos]];
            let commontype =
                self.select_common_type(&self.expr_types(&pair)?, Some("WITHIN GROUP"))?;
            let commontypmod = select_common_typmod(commontype, pair.map(|arg| (self.cx, arg)))?;
            for position in [hargpos, aargpos] {
                let node = std::mem::take(&mut fargs[position]);
                fargs[position] = self.coerce_type(
                    node,
                    actual_arg_types[position],
                    commontype,
                    commontypmod,
                    CoercionContext::Implicit,
                    CoercionForm::ImplicitCast,
                )?;
                actual_arg_types[position] = commontype;
            }
        }
        Ok(())
    }

    /// The type rules of `addTargetToSortList` for an aggregate's sort key.
    fn add_target_to_sort_list(&mut self, expr: &mut Expr, order: Option<SortOrder>) -> Result<()> {
        let restype = self.coerce_unknown_to_text(expr)?;
        let descending = matches!(order, Some(SortOrder::Desc));
        self.get_sort_group_operators(restype, !descending, true, descending)?;
        Ok(())
    }

    /// The type rules of `transformDistinctClause` for an argument of `agg(DISTINCT ..)`.
    fn add_distinct_aggregate_argument(&mut self, expr: &mut Expr) -> Result<()> {
        let restype = self.coerce_unknown_to_text(expr)?;
        let operators = self.get_sort_group_operators(restype, false, true, false)?;
        if !oid_is_valid(operators.lt_opr) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    format_type_be(self, restype)?
                ),
            )
            .detail("Aggregates with DISTINCT must be able to sort their inputs.")
            .into());
        }
        Ok(())
    }

    /// Returns the last `ndargs` defaults of `funcid`, each cast to its argument's declared type.
    // FIXME(pg-catalog): PostgreSQL reads proargdefaults as an expression tree. The catalog
    // stores SQL text and the typer has no parser, so this reads constants only. A stored tree
    // replaces this. All pg_catalog defaults are constants.
    fn function_defaults(&mut self, funcid: Oid, ndargs: usize) -> Result<Vec<Expr>> {
        let pform = self.proc_row(funcid)?;
        let unsupported = |typer: &TyperState| -> Result<LimboError> {
            Ok(Report::unsupported(format!(
                "the default arguments of function {} are not supported",
                typer.func_signature_string(&pform.proname, &pform.proargtypes)?
            ))
            .into())
        };
        let text = pform
            .proargdefaults
            .as_ref()
            .expect("a function with pronargdefaults > 0 has proargdefaults");
        let Some(literals) = constant_list(text) else {
            return Err(unsupported(self)?);
        };
        if literals.len() != pform.pronargdefaults || ndargs > literals.len() {
            return Err(Report::internal("not enough default arguments").into());
        }
        let first_default_arg = pform.proargtypes.len() - literals.len();
        let ndelete = literals.len() - ndargs;
        let mut defaults = Vec::with_capacity(ndargs);
        for (index, literal) in literals.iter().enumerate().skip(ndelete) {
            let declared = pform.proargtypes[first_default_arg + index];
            if is_polymorphic_type(declared) || declared == ANYOID {
                return Err(unsupported(self)?);
            }
            // CREATE FUNCTION converts a default to its argument's type the same way.
            let node = self.make_const(literal)?;
            defaults.push(self.coerce_to_specific_type(node, declared, "DEFAULT")?);
        }
        Ok(defaults)
    }
}

/// Port of `check_agg_arguments`, for its errors. The aggregate belongs to the nearest query whose
/// columns or aggregates its arguments read, and an argument cannot have an aggregate of that
/// query. Example: `sum(count(*))` fails. So does `max(sum(t.a))` in a subquery when `t` is a
/// table of the outer query, because both aggregates belong to that query.
/// - `sorted`: the ORDER BY or WITHIN GROUP expressions.
/// - `within_group`: then `args` are the direct arguments, which the aggregate does not aggregate.
// FIXME(pg-typed-call): a subquery in an argument is not a node of the tree, so two errors are
// missing. An aggregate of an outer query in it: `sum((SELECT count(t.a)))`. And 0A000
// "outer-level aggregate cannot use a nested CTE", for a subquery that reads a CTE of a query
// below the query of the aggregate:
// `SELECT (WITH c AS (SELECT 1 AS k) SELECT max(t.a + (SELECT k FROM c))) FROM t`.
fn check_agg_arguments<'e>(
    cx: &dyn ColumnTypes,
    args: impl IntoIterator<Item = &'e Expr>,
    sorted: impl IntoIterator<Item = &'e Expr>,
    filter: Option<&'e Expr>,
    within_group: bool,
) -> Result<()> {
    let grouping_error =
        |message: &'static str| Report::new(errcodes::ERRCODE_GROUPING_ERROR, message);
    let nested = || grouping_error("aggregate function calls cannot be nested");
    let window = || grouping_error("aggregate function calls cannot contain window function calls");

    let mut found = CallLevels::default();
    let mut direct = CallLevels::default();
    for arg in args {
        let levels = if within_group {
            &mut direct
        } else {
            &mut found
        };
        levels.add(cx, arg);
    }
    for expr in sorted.into_iter().chain(filter) {
        found.add(cx, expr);
    }
    if found.window {
        return Err(window().into());
    }
    let agglevel = found.column.into_iter().chain(found.aggregate).min();
    if agglevel.is_some() && agglevel == found.aggregate {
        return Err(nested().into());
    }
    let agglevel = agglevel.unwrap_or(0);

    if direct.window {
        return Err(window().into());
    }
    if direct.column.is_some_and(|level| level < agglevel) {
        return Err(grouping_error(
            "outer-level aggregate cannot contain a lower-level variable in its direct arguments",
        )
        .into());
    }
    if direct.aggregate.is_some_and(|level| level <= agglevel) {
        return Err(nested().into());
    }
    Ok(())
}

/// What the arguments of a call read (`check_agg_arguments_context`). A level counts the queries
/// out from the query of the call: 0 is that query.
#[derive(Default)]
struct CallLevels {
    /// The lowest level of a column.
    column: Option<usize>,
    /// The lowest level of an aggregate.
    aggregate: Option<usize>,
    /// Whether there is a call with OVER.
    window: bool,
}

impl CallLevels {
    /// Port of `check_agg_arguments_walker`.
    fn add(&mut self, cx: &dyn ColumnTypes, expr: &Expr) {
        let lowest =
            |known: Option<usize>, level: usize| Some(known.map_or(level, |k| k.min(level)));
        match expr {
            Expr::Column { table, .. } => {
                self.column = lowest(self.column, cx.column_level(*table))
            }
            Expr::SubqueryResult { subquery_id, .. } => {
                for table in cx.subquery_outer_tables(*subquery_id) {
                    self.column = lowest(self.column, cx.column_level(table));
                }
            }
            Expr::Typed(node) => match &**node {
                Typed::Aggregate { levels_up, .. } => {
                    self.aggregate = lowest(self.aggregate, *levels_up);
                }
                Typed::WindowFunc { .. } => self.window = true,
                _ => {}
            },
            _ => {}
        }
        for_each_child(expr, &mut |child| self.add(cx, child));
    }
}

/// Parses a `, `-separated list of NULL, true, false, numbers and quoted strings.
/// Returns None for any other text.
fn constant_list(text: &str) -> Option<Vec<ast::Literal>> {
    split_constant_list(text)
        .iter()
        .map(|constant| constant_literal(constant))
        .collect()
}

/// Returns the literal of one constant of [constant_list], or None.
fn constant_literal(constant: &str) -> Option<ast::Literal> {
    if let Some(quoted) = constant.strip_prefix('\'') {
        // A quote inside a string is doubled: `'a''b'` is one string, `'a' 'b'` is not.
        let body = quoted.strip_suffix('\'')?;
        if body.replace("''", "").contains('\'') {
            return None;
        }
        return Some(ast::Literal::String(constant.to_string()));
    }
    match constant {
        "NULL" => Some(ast::Literal::Null),
        "true" => Some(ast::Literal::True),
        "false" => Some(ast::Literal::False),
        _ => {
            let number = constant
                .bytes()
                .all(|byte| byte.is_ascii_digit() || byte == b'.')
                && constant.bytes().filter(|byte| *byte == b'.').count() <= 1
                && constant.bytes().any(|byte| byte.is_ascii_digit());
            number.then(|| ast::Literal::Numeric(constant.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_list_reads_the_defaults_of_pg_catalog() {
        use ast::Literal::{False, Null, Numeric, String as Str, True};
        assert_eq!(
            constant_list("'{}', false"),
            Some(vec![Str("'{}'".into()), False])
        );
        assert_eq!(
            constant_list("0, 0, 0.0"),
            Some(vec![
                Numeric("0".into()),
                Numeric("0".into()),
                Numeric("0.0".into())
            ])
        );
        assert_eq!(
            constant_list("true, 'use_json_null'"),
            Some(vec![True, Str("'use_json_null'".into())])
        );
        assert_eq!(constant_list("NULL"), Some(vec![Null]));
        assert_eq!(
            constant_list("'a''b, c'"),
            Some(vec![Str("'a''b, c'".into())])
        );
        assert_eq!(constant_list("'a'''"), Some(vec![Str("'a'''".into())]));
        assert_eq!(constant_list("'a' 'b'"), None);
        assert_eq!(constant_list("now()"), None);
        assert_eq!(constant_list("1 + 1"), None);
    }
}
