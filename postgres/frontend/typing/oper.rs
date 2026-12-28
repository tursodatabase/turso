// Translated from PostgreSQL 18.4, src/backend/parser/parse_oper.c. See licenses/postgres-license.md.

//! Port of parse_oper.c: picks the pg_operator row of an operator from its operand types,
//! and builds the node that runs it. Example: `SELECT 'a' || 1` resolves to `textanycat`.

use turso_ast::{CollationId, Expr, FunctionId, OperatorId, OperatorName, TypeId, Typed};
use turso_pg_catalog::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_be, get_array_type, get_base_element_type, get_base_type, is_binary_coercible,
    BOOLOID, UNKNOWNOID,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{Oid, OperatorRow};
use crate::typing::func::FuncDetailCode;
use crate::typing::namespace::{
    lookup_explicit_namespace, opername_get_candidates, opername_get_oprid, Candidate,
    QualifiedName,
};
use crate::typing::nodes::typed;
use crate::typing::oids::*;
use crate::typing::typer::{ParseState, TyperState};
use turso_core::{LimboError, Result};

impl TyperState {
    /// Port of `binary_oper_exact`. An untyped operand takes the other operand's type.
    /// Example: `SELECT 1 = '1'` finds `int4 = int4`.
    fn binary_oper_exact(&self, opname: QualifiedName<'_>, arg1: Oid, arg2: Oid) -> Result<Oid> {
        let (mut arg1, mut arg2) = (arg1, arg2);
        let mut was_unknown = false;
        if arg1 == UNKNOWNOID && arg2 != INVALID_OID {
            arg1 = arg2;
            was_unknown = true;
        } else if arg2 == UNKNOWNOID && arg1 != INVALID_OID {
            arg2 = arg1;
            was_unknown = true;
        }
        let result = opername_get_oprid(&*self.catalog, &self.path, opname, arg1, arg2);
        if oid_is_valid(result) {
            return Ok(result);
        }
        if was_unknown {
            // An operator on the domain's base type works too, because the conversion is free.
            let basetype = get_base_type(self, arg1)?;
            if basetype != arg1 {
                let result =
                    opername_get_oprid(&*self.catalog, &self.path, opname, basetype, basetype);
                if oid_is_valid(result) {
                    return Ok(result);
                }
            }
        }
        Ok(INVALID_OID)
    }

    /// Port of `oper_select_candidate`.
    fn oper_select_candidate(
        &self,
        input_typeids: &[Oid],
        candidates: Vec<Candidate>,
    ) -> Result<(FuncDetailCode, Oid)> {
        let mut candidates = self.func_match_argtypes(input_typeids, candidates)?;
        if candidates.is_empty() {
            return Ok((FuncDetailCode::NotFound, INVALID_OID));
        }
        if candidates.len() == 1 {
            return Ok((FuncDetailCode::Normal, candidates.remove(0).oid));
        }
        match self.func_select_candidate(input_typeids, candidates)? {
            Some(candidate) => Ok((FuncDetailCode::Normal, candidate.oid)),
            None => Ok((FuncDetailCode::Multiple, INVALID_OID)),
        }
    }

    /// Port of `compatible_oper_opid` with `noError` false: the operator that `oper` finds,
    /// which must take values of `arg1` and `arg2` as they are, with no conversion.
    /// Example: `>` for two int4 values is `>(integer,integer)`.
    pub(super) fn compatible_oper_opid(
        &self,
        op: QualifiedName<'_>,
        arg1: Oid,
        arg2: Oid,
    ) -> Result<Oid> {
        let opform = self
            .oper(op, arg1, arg2, false)?
            .expect("oper fails when it finds no operator");
        if is_binary_coercible(self, arg1, opform.oprleft)?
            && is_binary_coercible(self, arg2, opform.oprright)?
        {
            return Ok(opform.oid);
        }
        Err(Report::new(
            errcodes::ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "operator requires run-time type coercion: {}",
                self.op_signature_string(op, arg1, arg2)?
            ),
        )
        .into())
    }

    /// Port of `oper`. With `no_error`, returns None when there is no such operator.
    pub(super) fn oper(
        &self,
        opname: QualifiedName<'_>,
        ltype_id: Oid,
        rtype_id: Oid,
        no_error: bool,
    ) -> Result<Option<OperatorRow>> {
        let (mut ltype_id, mut rtype_id) = (ltype_id, rtype_id);
        let mut fdresult = FuncDetailCode::NotFound;
        // A missing schema fails before any search.
        if let Some(schema) = opname.schema {
            lookup_explicit_namespace(&*self.catalog, &*self.env, schema)?;
        }
        let mut oper_oid = self.binary_oper_exact(opname, ltype_id, rtype_id)?;
        if !oid_is_valid(oper_oid) {
            let clist =
                opername_get_candidates(&*self.catalog, &*self.env, &self.path, opname, 'b')?;
            if !clist.is_empty() {
                if rtype_id == INVALID_OID {
                    rtype_id = ltype_id;
                } else if ltype_id == INVALID_OID {
                    ltype_id = rtype_id;
                }
                (fdresult, oper_oid) = self.oper_select_candidate(&[ltype_id, rtype_id], clist)?;
            }
        }
        let tup = if oid_is_valid(oper_oid) {
            self.catalog.operator_by_oid(oper_oid)
        } else {
            None
        };
        if tup.is_none() && !no_error {
            return Err(self.op_error(opname, ltype_id, rtype_id, fdresult)?);
        }
        Ok(tup)
    }

    /// Returns the `=` operator that `oper` finds for `ltype` and `rtype`, or None.
    pub(crate) fn equality_operator(&self, ltype: Oid, rtype: Oid) -> Result<Option<Oid>> {
        let name = QualifiedName {
            schema: None,
            name: "=",
        };
        Ok(self.oper(name, ltype, rtype, true)?.map(|row| row.oid))
    }

    /// Port of `left_oper`: finds a prefix operator, such as `-` in `-x`.
    pub(super) fn left_oper(
        &self,
        op: QualifiedName<'_>,
        arg: Oid,
        no_error: bool,
    ) -> Result<Option<OperatorRow>> {
        let mut fdresult = FuncDetailCode::NotFound;
        if let Some(schema) = op.schema {
            lookup_explicit_namespace(&*self.catalog, &*self.env, schema)?;
        }
        let mut oper_oid = opername_get_oprid(&*self.catalog, &self.path, op, INVALID_OID, arg);
        if !oid_is_valid(oper_oid) {
            let mut clist =
                opername_get_candidates(&*self.catalog, &*self.env, &self.path, op, 'l')?;
            if !clist.is_empty() {
                // The candidates have the operand second. The selection code reads the first.
                for candidate in &mut clist {
                    candidate.args[0] = candidate.args[1];
                }
                (fdresult, oper_oid) = self.oper_select_candidate(&[arg], clist)?;
            }
        }
        let tup = if oid_is_valid(oper_oid) {
            self.catalog.operator_by_oid(oper_oid)
        } else {
            None
        };
        if tup.is_none() && !no_error {
            return Err(self.op_error(op, INVALID_OID, arg, fdresult)?);
        }
        Ok(tup)
    }

    /// Port of `op_signature_string`.
    fn op_signature_string(&self, op: QualifiedName<'_>, arg1: Oid, arg2: Oid) -> Result<String> {
        let mut argbuf = String::new();
        if oid_is_valid(arg1) {
            argbuf.push_str(&format_type_be(self, arg1)?);
            argbuf.push(' ');
        }
        argbuf.push_str(&op.to_string());
        argbuf.push(' ');
        argbuf.push_str(&format_type_be(self, arg2)?);
        Ok(argbuf)
    }

    /// Port of `op_error`.
    fn op_error(
        &self,
        op: QualifiedName<'_>,
        arg1: Oid,
        arg2: Oid,
        fdresult: FuncDetailCode,
    ) -> Result<LimboError> {
        let signature = self.op_signature_string(op, arg1, arg2)?;
        Ok(if fdresult == FuncDetailCode::Multiple {
            Report::new(
                errcodes::ERRCODE_AMBIGUOUS_FUNCTION,
                format!("operator is not unique: {signature}"),
            )
            .hint(
                "Could not choose a best candidate operator. \
                 You might need to add explicit type casts.",
            )
            .into()
        } else {
            let hint = if !oid_is_valid(arg1) || !oid_is_valid(arg2) {
                "No operator matches the given name and argument type. \
                 You might need to add an explicit type cast."
            } else {
                "No operator matches the given name and argument types. \
                 You might need to add explicit type casts."
            };
            Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!("operator does not exist: {signature}"),
            )
            .hint(hint)
            .into()
        })
    }

    /// Returns the `make_op` error for a shell operator, which has no function.
    fn shell_operator_error(
        &self,
        opname: QualifiedName<'_>,
        opform: &OperatorRow,
    ) -> Result<LimboError> {
        Ok(Report::new(
            errcodes::ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "operator is only a shell: {}",
                self.op_signature_string(opname, opform.oprleft, opform.oprright)?
            ),
        )
        .into())
    }
}

impl ParseState<'_> {
    /// Port of `make_op`. `ltree` is None for a prefix operator.
    pub(super) fn make_op(
        &mut self,
        opname: &OperatorName,
        ltree: Option<Expr>,
        rtree: Expr,
    ) -> Result<Expr> {
        let opname = operator_name(opname);
        let rtype_id = self.expr_type(&rtree)?;
        let (tup, mut args, actual_arg_types, mut declared_arg_types) = match ltree {
            None => {
                let tup = self
                    .left_oper(opname, rtype_id, false)?
                    .expect("left_oper fails when it finds no operator");
                let declared = vec![tup.oprright];
                (tup, vec![rtree], vec![rtype_id], declared)
            }
            Some(ltree) => {
                let ltype_id = self.expr_type(&ltree)?;
                let tup = self
                    .oper(opname, ltype_id, rtype_id, false)?
                    .expect("oper fails when it finds no operator");
                let declared = vec![tup.oprleft, tup.oprright];
                (tup, vec![ltree, rtree], vec![ltype_id, rtype_id], declared)
            }
        };
        if !oid_is_valid(tup.oprcode) {
            return Err(self.shell_operator_error(opname, &tup)?);
        }
        let rettype = self.enforce_generic_type_consistency(
            &actual_arg_types,
            &mut declared_arg_types,
            tup.oprresult,
        )?;
        self.make_fn_arguments(&mut args, &actual_arg_types, &declared_arg_types)?;
        if self.get_func_retset(tup.oprcode)? {
            // FIXME(pg-srf): PostgreSQL sets opretset on the OpExpr. The typed operator node
            // cannot return a set. A typed node for a set-returning call replaces this.
            // No pg_catalog operator returns a set.
            return Err(
                Report::unsupported("an operator that returns a set is not supported").into(),
            );
        }
        self.require_implementation(tup.oprcode)?;
        Ok(typed(Typed::Op {
            operator: OperatorId(tup.oid),
            function: FunctionId(tup.oprcode),
            args,
            result: TypeId(rettype),
            collation: CollationId::NONE,
            input_collation: CollationId::NONE,
        }))
    }

    /// Port of `make_scalar_array_op`: `ltree opname ANY (rtree)`, or ALL with `use_or` false.
    pub(super) fn make_scalar_array_op(
        &mut self,
        opname: &OperatorName,
        use_or: bool,
        ltree: Expr,
        rtree: Expr,
    ) -> Result<Expr> {
        let opname = operator_name(opname);
        let ltype_id = self.expr_type(&ltree)?;
        let atype_id = self.expr_type(&rtree)?;
        // Pick the operator for the element type. An untyped constant is an untyped element.
        let rtype_id = if atype_id == UNKNOWNOID {
            UNKNOWNOID
        } else {
            let rtype_id = get_base_element_type(self, atype_id)?;
            if !oid_is_valid(rtype_id) {
                return Err(Report::new(
                    errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                    "op ANY/ALL (array) requires array on right side",
                )
                .into());
            }
            rtype_id
        };
        let tup = self
            .oper(opname, ltype_id, rtype_id, false)?
            .expect("oper fails when it finds no operator");
        if !oid_is_valid(tup.oprcode) {
            return Err(self.shell_operator_error(opname, &tup)?);
        }
        let mut args = vec![ltree, rtree];
        let mut actual_arg_types = vec![ltype_id, rtype_id];
        let mut declared_arg_types = vec![tup.oprleft, tup.oprright];
        let rettype = self.enforce_generic_type_consistency(
            &actual_arg_types,
            &mut declared_arg_types,
            tup.oprresult,
        )?;
        if rettype != BOOLOID {
            return Err(Report::new(
                errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                "op ANY/ALL (array) requires operator to yield boolean",
            )
            .into());
        }
        if self.get_func_retset(tup.oprcode)? {
            return Err(Report::new(
                errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                "op ANY/ALL (array) requires operator not to return a set",
            )
            .into());
        }
        let res_atype_id = if is_polymorphic_type(declared_arg_types[1]) {
            atype_id
        } else {
            let res_atype_id = get_array_type(self, declared_arg_types[1])?;
            if !oid_is_valid(res_atype_id) {
                return Err(self.no_array_type(declared_arg_types[1])?);
            }
            res_atype_id
        };
        actual_arg_types[1] = atype_id;
        declared_arg_types[1] = res_atype_id;
        self.make_fn_arguments(&mut args, &actual_arg_types, &declared_arg_types)?;
        self.require_implementation(tup.oprcode)?;
        let array = args.pop().expect("two arguments");
        let scalar = args.pop().expect("two arguments");
        Ok(typed(Typed::ScalarArrayOp {
            operator: OperatorId(tup.oid),
            function: FunctionId(tup.oprcode),
            any: use_or,
            scalar,
            array,
            input_collation: CollationId::NONE,
        }))
    }
}

pub(super) fn operator_name(name: &OperatorName) -> QualifiedName<'_> {
    QualifiedName {
        schema: name.schema.as_deref(),
        name: &name.name,
    }
}
