// Translated from PostgreSQL 18.4, src/backend/parser/parse_func.c and src/backend/parser/parse_agg.c. See licenses/postgres-license.md.

//! Function calls: which pg_proc row a call is for the types of its
//! arguments, and the node that runs it.

use turso_ast::typed::{CallKind, CallTarget, ChosenCall};
use turso_ast::{
    self as ast, CoercionForm, CollationId, Distinctness, Expr, FunctionId, SortOrder, TypeId,
    Typed, ValueType,
};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::coerce::{CoercionContext, CoercionPath};
use crate::typing::error::{Error, Result};
use crate::typing::namespace::{funcname_get_candidates, Candidate, QualifiedName};
use crate::typing::nodes::{dialect_type, is_const, is_param, typed};
use crate::typing::oids::*;
use crate::typing::typer::{Parse, Typer};

/// What `func_get_detail` found (`FuncDetailCode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FuncDetailCode {
    /// No function matches.
    NotFound,
    /// More than one function matches, and none is the best.
    Multiple,
    /// A function.
    Normal,
    /// A procedure.
    Procedure,
    /// An aggregate function.
    Aggregate,
    /// A window function.
    WindowFunc,
    /// The name is the name of a type, and the call is a cast.
    Coercion,
}

/// The results of `func_get_detail`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FuncDetail {
    pub(super) code: FuncDetailCode,
    pub(super) funcid: Oid,
    rettype: Oid,
    retset: bool,
    /// The number of arguments that the variadic parameter takes.
    nvargs: usize,
    /// The element type of the variadic parameter, or 0.
    vatype: Oid,
    /// The declared types of the arguments, with defaults.
    true_typeids: Vec<Oid>,
    /// The number of arguments that the call takes from the defaults of the
    /// function.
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

impl Typer {
    /// `func_match_argtypes`: the candidates whose argument types the input
    /// types convert to implicitly.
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

    /// `func_select_candidate`: the best of several candidates that all
    /// accept the input types, or None when no rule chooses one.
    pub(super) fn func_select_candidate(
        &self,
        input_typeids: &[Oid],
        candidates: Vec<Candidate>,
    ) -> Result<Option<Candidate>> {
        let nargs = input_typeids.len();
        if nargs > FUNC_MAX_ARGS {
            return Err(too_many_arguments());
        }
        // Domains count as their base types. An argument of type unknown
        // matches nothing exactly.
        let mut input_base_typeids = Vec::with_capacity(nargs);
        let mut nunknowns = 0;
        for &input_typeid in input_typeids {
            if input_typeid != UNKNOWNOID {
                input_base_typeids.push(self.get_base_type(input_typeid)?);
            } else {
                input_base_typeids.push(UNKNOWNOID);
                nunknowns += 1;
            }
        }

        // Keep the candidates with the most exact matches.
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

        // Keep the candidates with the most positions that match exactly or
        // take a preferred type of the category of the input.
        let mut slot_category = Vec::with_capacity(nargs);
        for &input_base_typeid in &input_base_typeids {
            slot_category.push(self.type_category(input_base_typeid)?);
        }
        let mut candidates = keep_best(candidates, |candidate| {
            let mut nmatch = 0;
            for i in 0..nargs {
                if input_base_typeids[i] != UNKNOWNOID
                    && (candidate.args[i] == input_base_typeids[i]
                        || self.is_preferred_type(slot_category[i], candidate.args[i])?)
                {
                    nmatch += 1;
                }
            }
            Ok(nmatch)
        })?;
        if candidates.len() == 1 {
            return Ok(candidates.pop());
        }

        // The rules below use the arguments of type unknown.
        if nunknowns == 0 {
            return Ok(None);
        }

        // For each unknown argument, find the type category that the
        // candidates take there. The string category wins over the others,
        // because an unknown constant looks like a string. Two other
        // categories are a conflict, and then this rule chooses nothing.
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
            // Keep the candidates that take the chosen category at each
            // unknown argument, and a preferred type where one takes it.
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
            // When the rule keeps no candidate, all of them stay.
            if !kept.is_empty() {
                candidates = kept;
            }
            if candidates.len() == 1 {
                return Ok(candidates.pop());
            }
        }

        // The last rule: when all the known arguments have one type, assume
        // that the unknown arguments have it too, and take the candidate
        // that accepts it at every position, when exactly one does.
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

    /// `func_get_detail` with no argument names: the function that the call
    /// `funcname(argtypes)` is. `first_arg` is the first argument of a call
    /// that has arguments.
    pub(super) fn func_get_detail(
        &self,
        funcname: QualifiedName<'_>,
        first_arg: Option<&Expr>,
        argtypes: &[Oid],
        expand_variadic: bool,
        expand_defaults: bool,
        include_out_arguments: bool,
    ) -> Result<FuncDetail> {
        let nargs = argtypes.len();
        let raw_candidates = funcname_get_candidates(
            &*self.catalog,
            &*self.env,
            &self.path,
            funcname,
            Some(nargs),
            expand_variadic,
            expand_defaults,
            include_out_arguments,
        )?;

        // A candidate with exactly the input types is the function.
        let mut best_candidate = raw_candidates
            .iter()
            .find(|candidate| nargs == 0 || candidate.args[..nargs] == *argtypes)
            .cloned();

        if best_candidate.is_none() {
            // A call with one argument whose name is the name of a type can
            // be a cast to that type: when the conversion runs no function
            // (the types are binary-compatible), when it is a conversion
            // through text, and for a constant of type unknown. A cast that
            // has a function is found as a function, by its name.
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
                            // A composite value is not converted to a string
                            // type this way: `rel.text` and `text(rel)` name
                            // a column called text, or fail.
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

            // Else, the candidates that accept the input types with implicit
            // conversions, and the best of them.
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
        // FuncnameGetCandidates marks two functions that the call cannot
        // tell apart with the oid 0.
        if !oid_is_valid(best_candidate.oid) {
            return Ok(FuncDetail::without_function(FuncDetailCode::Multiple));
        }
        let pform = self.proc_row(best_candidate.oid)?;
        if best_candidate.ndargs > pform.pronargdefaults {
            return Err(Error::internal("not enough default arguments"));
        }
        let code = match pform.prokind {
            PROKIND_AGGREGATE => FuncDetailCode::Aggregate,
            PROKIND_FUNCTION => FuncDetailCode::Normal,
            PROKIND_PROCEDURE => FuncDetailCode::Procedure,
            PROKIND_WINDOW => FuncDetailCode::WindowFunc,
            other => return Err(Error::internal(format!("unrecognized prokind: {other}"))),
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

    /// `FuncNameAsType`: the type that a function name names, when it names
    /// a type that is defined and is not a composite type. Else 0.
    fn func_name_as_type(&self, funcname: QualifiedName<'_>) -> Result<Oid> {
        let typtup = match funcname.schema {
            // LookupTypeNameExtended for a name with a schema: the type of
            // that schema, and no type when the schema does not exist.
            Some(schema) => {
                let Some(namespace) = self.catalog.namespace_by_name(schema) else {
                    return Ok(INVALID_OID);
                };
                let Some(typoid) = self.catalog.type_by_name(funcname.name, namespace) else {
                    return Ok(INVALID_OID);
                };
                self.type_row(typoid)?
            }
            None => {
                // The row type of a relation is a composite type, which
                // FuncNameAsType does not take. This catalog lacks the row
                // types of the relations of users, so a relation that the
                // search path finds before a type is no type here.
                let relation_first = self.path.schemas().iter().find_map(|namespace| {
                    if self
                        .catalog
                        .type_by_name(funcname.name, *namespace)
                        .is_some()
                    {
                        Some(false)
                    } else {
                        self.catalog
                            .relation_lacks_row_type(funcname.name, *namespace)
                            .then_some(true)
                    }
                });
                if relation_first == Some(true) {
                    return Ok(INVALID_OID);
                }
                let type_name = ast::Type {
                    namespace: None,
                    name: funcname.name.to_string(),
                    size: None,
                    array_dimensions: 0,
                };
                let Some((typtup, _)) = self.lookup_type_name(&type_name)? else {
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

    /// `resolve_aggregate_transtype`: the type of the transition value of
    /// the aggregate `aggfuncid` for arguments of `input_types`. A
    /// polymorphic transition type takes the type that the arguments give.
    pub(crate) fn resolve_aggregate_transtype(
        &self,
        aggfuncid: Oid,
        input_types: &[Oid],
    ) -> Result<Oid> {
        let aggform = self.catalog.aggregate(aggfuncid).ok_or_else(|| {
            Error::internal(format!("cache lookup failed for aggregate {aggfuncid}"))
        })?;
        let mut aggtranstype = aggform.aggtranstype;
        if is_polymorphic_type(aggtranstype) {
            let mut declared_arg_types = self.proc_row(aggfuncid)?.proargtypes.to_vec();
            let agg_nargs = declared_arg_types.len();
            assert!(agg_nargs <= input_types.len());
            aggtranstype = self.enforce_generic_type_consistency(
                &input_types[..agg_nargs],
                &mut declared_arg_types,
                aggtranstype,
            )?;
        }
        Ok(aggtranstype)
    }
}

/// The step of `func_select_candidate` that keeps the candidates with the
/// highest count, in their order.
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

/// The error for a call with more arguments than a function can have.
fn too_many_arguments() -> Error {
    Error::new(
        errcodes::ERRCODE_TOO_MANY_ARGUMENTS,
        format!("cannot pass more than {FUNC_MAX_ARGS} arguments to a function"),
    )
}

/// The parts of a call that `ParseFuncOrColumn` reads.
struct CallParts<'a> {
    funcname: &'a str,
    /// The arguments, typed. With WITHIN GROUP, the ordered arguments follow
    /// the direct arguments.
    fargs: Vec<Expr>,
    agg_star: bool,
    agg_distinct: bool,
    /// The number of terms of the ORDER BY of the call, or of WITHIN GROUP.
    agg_order_len: usize,
    agg_within_group: bool,
    agg_filter: bool,
    over: bool,
}

/// What `ParseFuncOrColumn` makes of a call.
enum ResolvedCall {
    /// The name is a type name and the call is a cast (FUNCDETAIL_COERCION):
    /// the type, and the expression of the cast.
    Coercion { target: Oid, expr: Expr },
    /// A call of the function `funcid`.
    Function {
        funcid: Oid,
        kind: CallKind,
        rettype: Oid,
        /// The arguments, converted to the types of the function. The
        /// arguments of a variadic parameter are one array, and the defaults
        /// that the call uses follow the written arguments.
        fargs: Vec<Expr>,
    },
}

impl Parse<'_> {
    /// `make_fn_arguments`: converts each argument whose type is not the
    /// declared type of its parameter.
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

    /// Types the call node `node`, whose arguments are typed
    /// (`transformFuncCall`). A call of a function becomes the node that
    /// runs it, and a call whose name is a type name becomes the cast. A
    /// call of an aggregate, of a window function or of a set-returning
    /// function stays the call node, with its arguments converted: name
    /// binding writes the node of such a call. The result says which
    /// function the call is. Its collations are not known yet:
    /// `assign_expr_collations` gives them to the node of the call.
    pub(super) fn transform_func_call(&mut self, node: &mut Expr) -> Result<ChosenCall> {
        let (
            name,
            distinctness,
            args,
            mut order_by,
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
                return Err(Error::internal(format!("unrecognized node type: {node}")));
            }
        };
        let agg_within_group = !within_group.is_empty();
        let agg_distinct = matches!(distinctness, Some(Distinctness::Distinct));
        let over = filter_over.over_clause.is_some();
        // The ordered arguments of WITHIN GROUP are arguments of the
        // function for its lookup and for the conversion of the arguments.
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
                // The name of the call is the name of the type. The cast
                // calls no function by that name: it is a relabel, a
                // conversion through text or a constant. For a cast to
                // the same type the node is the argument itself, which can
                // be a call of another function.
                let result = ValueType {
                    ty: dialect_type(self.expr_type(&expr)?, self.expr_typmod(&expr)?),
                    collation: CollationId::NONE,
                };
                *node = expr;
                return Ok(ChosenCall {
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
        let chosen = ChosenCall {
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
        // The ordered arguments go back to their place.
        if agg_within_group {
            let aggregated = fargs.split_off(fargs.len() - within_group.len());
            for (sorted, arg) in within_group.iter_mut().zip(aggregated) {
                *sorted.expr = arg;
            }
        }
        if kind == CallKind::Aggregate && !over {
            // transformAggregateCall: the sort keys and the arguments of
            // DISTINCT need their operators.
            for sorted in order_by.iter_mut().chain(&mut within_group) {
                self.add_target_to_sort_list(&mut sorted.expr, sorted.order)?;
            }
            if agg_distinct {
                // transformDistinctClause: with DISTINCT, each sort key
                // must be an argument. equal() ignores the place of a node
                // in the text, and the typed tree has no place.
                if order_by
                    .iter()
                    .any(|sorted| !fargs.iter().any(|arg| *arg == *sorted.expr))
                {
                    return Err(Error::new(
                        errcodes::ERRCODE_INVALID_COLUMN_REFERENCE,
                        "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
                    ));
                }
                for arg in &mut fargs {
                    self.add_distinct_aggregate_argument(arg)?;
                }
            }
        }
        // FIXME(pg-typed-call): PostgreSQL writes a WindowFunc for a window
        // call and a FuncExpr with funcretset for a call that returns a
        // set. The typed tree has no node for them, so such a call stays
        // the node of the engine, and nothing in the tree says what type its
        // value has.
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

    /// `ParseFuncOrColumn` for a call in function syntax.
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
        // The AST writes a name with a schema as `schema.name`, and has no
        // name with a dot in one of its parts.
        let funcname = match funcname_text.split_once('.') {
            Some((schema, name)) => QualifiedName {
                schema: Some(schema),
                name,
            },
            None => QualifiedName::unqualified(funcname_text),
        };
        // FIXME(pg-variadic): the AST does not say that a call writes
        // VARIADIC before its last argument, so no call does. A flag in the
        // call node replaces this.
        let mut func_variadic = false;

        if fargs.len() > FUNC_MAX_ARGS {
            return Err(too_many_arguments());
        }
        // A parameter of type void is no argument (a JDBC driver sends one
        // for the result of a procedure).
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

        // A call with one argument of a composite type can be the selection
        // of a column, as in `name(table)`.
        let could_be_projection = nargs == 1
            && agg_order_len == 0
            && !agg_filter
            && !agg_star
            && !agg_distinct
            && !over
            && !func_variadic
            && (actual_arg_types[0] == RECORDOID || self.is_complex(actual_arg_types[0])?);

        let detail = self.func_get_detail(
            funcname,
            fargs.first(),
            &actual_arg_types,
            !func_variadic,
            true,
            false,
        )?;
        let fdresult = detail.code;
        let signature = self.func_signature_string(funcname_text, &actual_arg_types)?;
        let wrong_object =
            |message: String| Error::new(errcodes::ERRCODE_WRONG_OBJECT_TYPE, message);

        if fdresult == FuncDetailCode::Procedure {
            return Err(wrong_object(format!("{signature} is a procedure"))
                .with_hint("To call a procedure, use CALL."));
        }

        if matches!(fdresult, FuncDetailCode::Normal | FuncDetailCode::Coercion) {
            // A function that is no aggregate takes none of the decoration
            // of an aggregate call.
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
                    Error::internal(format!(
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
                        return Err(Error::unsupported(format!(
                            "OVER is not supported for ordered-set aggregate {funcname}"
                        )));
                    }
                    assert!(
                        !agg_distinct,
                        "the grammar refuses DISTINCT with WITHIN GROUP"
                    );
                    let num_aggregated_args = agg_order_len;
                    let num_direct_args = nargs - num_aggregated_args;
                    let not_exist = |hint: String| {
                        Error::new(
                            errcodes::ERRCODE_UNDEFINED_FUNCTION,
                            format!("function {signature} does not exist"),
                        )
                        .with_hint(hint)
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
                        // Not variadic: the number of direct arguments is
                        // the number that the aggregate declares.
                        if num_direct_args != cat_direct_args {
                            return Err(requires_direct());
                        }
                    } else {
                        // Variadic: find where the variadic parameter is.
                        let mut pronargs = nargs;
                        if detail.nvargs > 1 {
                            pronargs -= detail.nvargs - 1;
                        }
                        if cat_direct_args < pronargs {
                            // The variadic parameter is an aggregated
                            // argument, so the direct ones are fixed.
                            if num_direct_args != cat_direct_args {
                                return Err(requires_direct());
                            }
                        } else if aggkind == AGGKIND_HYPOTHETICAL {
                            // The variadic parameter holds the hypothetical
                            // arguments and the aggregated arguments, in
                            // equal numbers.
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
                // The call is a cast: `int4('7')` is `'7'::int4`.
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
                return Err(Error::new(
                    errcodes::ERRCODE_AMBIGUOUS_FUNCTION,
                    format!("function {signature} is not unique"),
                )
                .with_hint(
                    "Could not choose a best candidate function. \
                     You might need to add explicit type casts.",
                ));
            }
            FuncDetailCode::NotFound => {
                if could_be_projection {
                    // FIXME(pg-composite): ParseComplexProjection reads the
                    // columns of the composite type from pg_attribute, and
                    // writes a FieldSelect. The typer has no pg_attribute
                    // lookup, and the typed tree has no FieldSelect node.
                    return Err(Error::unsupported(format!(
                        "the selection of a column with the call {signature} is not supported"
                    )));
                }
                let hint = if agg_order_len > 1 && !agg_within_group {
                    "No aggregate function matches the given name and argument types. \
                     Perhaps you misplaced ORDER BY; ORDER BY must appear \
                     after all regular arguments of the aggregate."
                } else {
                    "No function matches the given name and argument types. \
                     You might need to add explicit type casts."
                };
                return Err(Error::new(
                    errcodes::ERRCODE_UNDEFINED_FUNCTION,
                    format!("function {signature} does not exist"),
                )
                .with_hint(hint));
            }
        }

        // The types of the defaults that the call uses count for the
        // polymorphic types of the function.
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
            assert_eq!(detail.nvargs, 0);
            func_variadic = false;
        }
        // The arguments that a variadic parameter takes become one array,
        // unless the parameter is VARIADIC "any".
        if detail.nvargs > 0 && detail.vatype != ANYOID {
            let non_var_args = nargs - detail.nvargs;
            let vargs = fargs.split_off(non_var_args);
            let element_typeid = self.expr_type(&vargs[0])?;
            let array_typeid = self.get_array_type(element_typeid);
            if !oid_is_valid(array_typeid) {
                return Err(Error::new(
                    errcodes::ERRCODE_UNDEFINED_OBJECT,
                    format!(
                        "could not find array type for data type {}",
                        self.format_type_be(element_typeid)?
                    ),
                ));
            }
            fargs.push(typed(Typed::Array {
                ty: TypeId(array_typeid),
                element: TypeId(element_typeid),
                elements: vargs,
                multidims: false,
                collation: CollationId::NONE,
            }));
            assert!(!func_variadic);
            func_variadic = true;
        }
        // The typed function node has no funcvariadic flag. Only a call
        // that writes VARIADIC for a VARIADIC "any" parameter needs it, and
        // the AST has no such call.
        let _ = func_variadic;

        if !defaults.is_empty() {
            // The planner of PostgreSQL adds the defaults to the call
            // (add_function_defaults). The engine has no such step, so the
            // node gets them here. A default whose type is not the type that
            // the call resolved for its argument would need a conversion,
            // which the planner makes (recheck_cast_function_args).
            if fdresult != FuncDetailCode::Normal
                || actual_arg_types[nargs..] != declared_arg_types[nargs..]
            {
                // FIXME(pg-catalog): no function of pg_catalog has a default
                // for a polymorphic argument, and no aggregate has defaults.
                return Err(Error::unsupported(format!(
                    "the call {signature}, which uses the default of a polymorphic argument, is not supported"
                )));
            }
            fargs.extend(defaults);
        }

        let kind = if fdresult == FuncDetailCode::Normal {
            if detail.retset {
                // The engine checks where the call is
                // (check_srf_call_placement).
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
                return Err(Error::new(
                    errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                    "aggregates cannot return sets",
                ));
            }
            CallKind::Aggregate
        } else {
            assert!(over);
            assert!(!agg_within_group);
            let winagg = fdresult == FuncDetailCode::Aggregate;
            if agg_distinct {
                return Err(Error::unsupported(
                    "DISTINCT is not implemented for window functions",
                ));
            }
            if winagg && fargs.is_empty() && !agg_star {
                return Err(wrong_object(format!(
                    "{funcname}(*) must be used to call a parameterless aggregate function"
                )));
            }
            if agg_order_len != 0 {
                return Err(Error::unsupported(
                    "aggregate ORDER BY is not implemented for window functions",
                ));
            }
            if !winagg && agg_filter {
                return Err(Error::unsupported(
                    "FILTER is not implemented for non-aggregate window functions",
                ));
            }
            if detail.retset {
                return Err(Error::new(
                    errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                    "window functions cannot return sets",
                ));
            }
            CallKind::Window
        };

        self.require_implementation(detail.funcid)?;
        Ok(ResolvedCall::Function {
            funcid: detail.funcid,
            kind,
            rettype,
            fargs,
        })
    }

    /// `unify_hypothetical_args`: gives each hypothetical direct argument
    /// and the aggregated argument that it is compared with one type, when
    /// the aggregate declares them as VARIADIC "any".
    fn unify_hypothetical_args(
        &mut self,
        fargs: &mut [Expr],
        num_aggregated_args: usize,
        actual_arg_types: &mut [Oid],
        declared_arg_types: &[Oid],
    ) -> Result<()> {
        let num_direct_args = fargs.len() - num_aggregated_args;
        let Some(num_non_hypothetical_args) = num_direct_args.checked_sub(num_aggregated_args)
        else {
            return Err(Error::internal(
                "incorrect number of arguments to hypothetical-set aggregate",
            ));
        };
        for hargpos in num_non_hypothetical_args..num_direct_args {
            let aargpos = num_direct_args + (hargpos - num_non_hypothetical_args);
            if declared_arg_types[hargpos] != declared_arg_types[aargpos] {
                return Err(Error::internal(
                    "hypothetical-set aggregate has inconsistent declared argument types",
                ));
            }
            // A declared type that is not "any" converts the arguments by
            // the usual rules.
            if declared_arg_types[hargpos] != ANYOID {
                continue;
            }
            // The aggregated argument comes first, so that its type wins
            // when both types are of the same category and equally
            // preferred.
            let pair = [&fargs[aargpos], &fargs[hargpos]];
            let commontype =
                self.select_common_type(&self.expr_types(&pair)?, Some("WITHIN GROUP"))?;
            let commontypmod = self.select_common_typmod(&pair, commontype)?;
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

    /// The type decisions of `addTargetToSortList` for a sort key of an
    /// aggregate: a constant with no type becomes text, and the type must
    /// have an ordering operator.
    fn add_target_to_sort_list(&mut self, expr: &mut Expr, order: Option<SortOrder>) -> Result<()> {
        let mut restype = self.expr_type(expr)?;
        if restype == UNKNOWNOID {
            let node = std::mem::take(expr);
            *expr = self.coerce_type(
                node,
                restype,
                TEXTOID,
                -1,
                CoercionContext::Implicit,
                CoercionForm::ImplicitCast,
            )?;
            restype = TEXTOID;
        }
        let descending = matches!(order, Some(SortOrder::Desc));
        self.get_sort_group_operators(restype, !descending, true, descending)?;
        Ok(())
    }

    /// The type decisions of `transformDistinctClause` for an argument of
    /// an aggregate with DISTINCT: a constant with no type becomes text, and
    /// the type must have equality and an order.
    fn add_distinct_aggregate_argument(&mut self, expr: &mut Expr) -> Result<()> {
        let mut restype = self.expr_type(expr)?;
        if restype == UNKNOWNOID {
            let node = std::mem::take(expr);
            *expr = self.coerce_type(
                node,
                restype,
                TEXTOID,
                -1,
                CoercionContext::Implicit,
                CoercionForm::ImplicitCast,
            )?;
            restype = TEXTOID;
        }
        let operators = self.get_sort_group_operators(restype, false, true, false)?;
        if !oid_is_valid(operators.lt_opr) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    self.format_type_be(restype)?
                ),
            )
            .with_detail("Aggregates with DISTINCT must be able to sort their inputs."));
        }
        Ok(())
    }

    /// The expressions of the last `ndargs` defaults of the function
    /// `funcid`, each of the declared type of its argument (the tree that
    /// PostgreSQL stores in pg_proc.proargdefaults).
    // FIXME(pg-catalog): PostgreSQL stores the analyzed expression of each
    // default. The catalog has the SQL text, and the typer has no SQL parser,
    // so this function reads a list of constants only. Every default of a
    // function of pg_catalog is a constant. A catalog that holds the
    // defaults as typed expressions replaces this.
    fn function_defaults(&mut self, funcid: Oid, ndargs: usize) -> Result<Vec<Expr>> {
        let pform = self.proc_row(funcid)?;
        let unsupported = |typer: &Typer| -> Result<Error> {
            Ok(Error::unsupported(format!(
                "the default arguments of function {} are not supported",
                typer.func_signature_string(&pform.proname, &pform.proargtypes)?
            )))
        };
        let Some(text) = &pform.proargdefaults else {
            return Err(Error::internal("not enough default arguments"));
        };
        let Some(literals) = constant_list(text) else {
            return Err(unsupported(self)?);
        };
        if literals.len() != pform.pronargdefaults || ndargs > literals.len() {
            return Err(Error::internal("not enough default arguments"));
        }
        let first_default_arg = pform.proargtypes.len() - literals.len();
        let ndelete = literals.len() - ndargs;
        let mut defaults = Vec::with_capacity(ndargs);
        for (index, literal) in literals.iter().enumerate().skip(ndelete) {
            let declared = pform.proargtypes[first_default_arg + index];
            if is_polymorphic_type(declared) || declared == ANYOID {
                return Err(unsupported(self)?);
            }
            // CREATE FUNCTION converts a default to the type of its
            // argument with coerce_to_specific_type.
            let node = self.make_const(literal)?;
            defaults.push(self.coerce_to_specific_type(node, declared, "DEFAULT")?);
        }
        Ok(defaults)
    }
}

/// Reads SQL text that is a list of constants with `, ` between them: NULL,
/// true, false, a number or a string in quotes. None for any other text.
fn constant_list(text: &str) -> Option<Vec<ast::Literal>> {
    let mut literals = Vec::new();
    let mut rest = text.trim();
    loop {
        let end;
        let literal;
        if rest.starts_with('\'') {
            // A string ends at a quote that is not doubled.
            let bytes = rest.as_bytes();
            let mut index = 1;
            loop {
                match bytes.get(index) {
                    None => return None,
                    Some(b'\'') if bytes.get(index + 1) == Some(&b'\'') => index += 2,
                    Some(b'\'') => break,
                    Some(_) => index += 1,
                }
            }
            end = index + 1;
            literal = ast::Literal::String(rest[..end].to_string());
        } else {
            end = rest.find(',').unwrap_or(rest.len());
            let word = rest[..end].trim_end();
            literal = match word {
                "NULL" => ast::Literal::Null,
                "true" => ast::Literal::True,
                "false" => ast::Literal::False,
                _ => {
                    let number = word
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte == b'.')
                        && word.bytes().filter(|byte| *byte == b'.').count() <= 1
                        && word.bytes().any(|byte| byte.is_ascii_digit());
                    if !number {
                        return None;
                    }
                    ast::Literal::Numeric(word.to_string())
                }
            };
        }
        literals.push(literal);
        rest = rest[end..].trim_start();
        if rest.is_empty() {
            return Some(literals);
        }
        rest = rest.strip_prefix(',')?.trim_start();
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
        assert_eq!(constant_list("now()"), None);
        assert_eq!(constant_list("1 + 1"), None);
    }
}
