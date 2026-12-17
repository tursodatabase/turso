// Translated from PostgreSQL 18.4, src/backend/parser/parse_oper.c. See licenses/postgres-license.md.

//! Operators: which pg_operator row an operator name is for the types of
//! its operands, and the node that runs it.

use turso_ast::{CollationId, Expr, FunctionId, OperatorId, OperatorName, TypeId, Typed};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::{Oid, OperatorRow};
use crate::typing::error::{Error, Result};
use crate::typing::func::FuncDetailCode;
use crate::typing::namespace::{
    lookup_explicit_namespace, opername_get_candidates, opername_get_oprid, Candidate,
    QualifiedName,
};
use crate::typing::nodes::typed;
use crate::typing::oids::*;
use crate::typing::typer::{Parse, Typer};

impl Typer {
    /// `binary_oper_exact`: the operator with exactly these operand types.
    /// An operand of type unknown takes the type of the other operand.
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
            // An operator on the base type of a domain serves too, because
            // the domain converts to its base type for nothing.
            let basetype = self.get_base_type(arg1)?;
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

    /// `oper_select_candidate`: the best of `candidates` for the operand
    /// types `input_typeids`.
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

    /// `oper`: the infix operator `opname` for operands of types `ltype_id`
    /// and `rtype_id`. With `no_error`, None for no such operator.
    pub(super) fn oper(
        &self,
        opname: QualifiedName<'_>,
        ltype_id: Oid,
        rtype_id: Oid,
        no_error: bool,
    ) -> Result<Option<OperatorRow>> {
        let (mut ltype_id, mut rtype_id) = (ltype_id, rtype_id);
        let mut fdresult = FuncDetailCode::NotFound;
        // A schema that does not exist fails before any search
        // (make_oper_cache_key).
        if let Some(schema) = opname.schema {
            lookup_explicit_namespace(&*self.catalog, &*self.env, schema)?;
        }
        let mut oper_oid = self.binary_oper_exact(opname, ltype_id, rtype_id)?;
        if !oid_is_valid(oper_oid) {
            let clist =
                opername_get_candidates(&*self.catalog, &*self.env, &self.path, opname, 'b')?;
            if !clist.is_empty() {
                // An operand with no type takes the type of the other one.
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

    /// The operator that `oper` finds for `=` with operands of types `ltype`
    /// and `rtype` in the search path, or None when it finds none.
    pub(crate) fn equality_operator(&self, ltype: Oid, rtype: Oid) -> Result<Option<Oid>> {
        let name = QualifiedName {
            schema: None,
            name: "=",
        };
        Ok(self.oper(name, ltype, rtype, true)?.map(|row| row.oid))
    }

    /// `left_oper`: the prefix operator `op` for an operand of type `arg`.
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
                // The candidates have the operand in the second position.
                // The functions that choose among them read the first.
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

    /// `op_signature_string`: an operator with its operand types, for a
    /// message.
    fn op_signature_string(&self, op: QualifiedName<'_>, arg1: Oid, arg2: Oid) -> Result<String> {
        let mut argbuf = String::new();
        if oid_is_valid(arg1) {
            argbuf.push_str(&self.format_type_be(arg1)?);
            argbuf.push(' ');
        }
        argbuf.push_str(&op.to_string());
        argbuf.push(' ');
        argbuf.push_str(&self.format_type_be(arg2)?);
        Ok(argbuf)
    }

    /// `op_error`: the error for an operator that `oper` or `left_oper` did
    /// not find.
    fn op_error(
        &self,
        op: QualifiedName<'_>,
        arg1: Oid,
        arg2: Oid,
        fdresult: FuncDetailCode,
    ) -> Result<Error> {
        let signature = self.op_signature_string(op, arg1, arg2)?;
        Ok(if fdresult == FuncDetailCode::Multiple {
            Error::new(
                errcodes::ERRCODE_AMBIGUOUS_FUNCTION,
                format!("operator is not unique: {signature}"),
            )
            .with_hint(
                "Could not choose a best candidate operator. \
                 You might need to add explicit type casts.",
            )
        } else {
            let hint = if !oid_is_valid(arg1) || !oid_is_valid(arg2) {
                "No operator matches the given name and argument type. \
                 You might need to add an explicit type cast."
            } else {
                "No operator matches the given name and argument types. \
                 You might need to add explicit type casts."
            };
            Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!("operator does not exist: {signature}"),
            )
            .with_hint(hint)
        })
    }

    /// The error of `make_op` for an operator with no function.
    fn shell_operator_error(
        &self,
        opname: QualifiedName<'_>,
        opform: &OperatorRow,
    ) -> Result<Error> {
        Ok(Error::new(
            errcodes::ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "operator is only a shell: {}",
                self.op_signature_string(opname, opform.oprleft, opform.oprright)?
            ),
        ))
    }
}

impl Parse<'_> {
    /// `make_op`: the node of the operator `opname` on `ltree` and `rtree`,
    /// or on `rtree` alone for a prefix operator. Converts the operands to
    /// the types of the operator that it chooses.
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
        // The operands of a polymorphic operator must agree, and they give
        // the type of the result.
        let rettype = self.enforce_generic_type_consistency(
            &actual_arg_types,
            &mut declared_arg_types,
            tup.oprresult,
        )?;
        self.make_fn_arguments(&mut args, &actual_arg_types, &declared_arg_types)?;
        if self.get_func_retset(tup.oprcode)? {
            // FIXME(pg-srf): PostgreSQL marks the OpExpr with opretset and
            // checks where the call is (check_srf_call_placement). The typed
            // operator node cannot return a set. No operator of pg_catalog
            // returns one.
            return Err(Error::unsupported(
                "an operator that returns a set is not supported",
            ));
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

    /// `make_scalar_array_op`: the node of `ltree opname ANY (rtree)`, or
    /// ALL with `use_or` false. `rtree` is an array.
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
        // The operator is chosen for the element type of the array. An
        // unknown constant on the right is an unknown element.
        let rtype_id = if atype_id == UNKNOWNOID {
            UNKNOWNOID
        } else {
            let rtype_id = self.get_base_element_type(atype_id);
            if !oid_is_valid(rtype_id) {
                return Err(Error::new(
                    errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                    "op ANY/ALL (array) requires array on right side",
                ));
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
            return Err(Error::new(
                errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                "op ANY/ALL (array) requires operator to yield boolean",
            ));
        }
        if self.get_func_retset(tup.oprcode)? {
            return Err(Error::new(
                errcodes::ERRCODE_WRONG_OBJECT_TYPE,
                "op ANY/ALL (array) requires operator not to return a set",
            ));
        }
        // The right operand is converted as an array of the type that the
        // operator takes on its right.
        let res_atype_id = if is_polymorphic_type(declared_arg_types[1]) {
            // The array is of the right type already.
            atype_id
        } else {
            let res_atype_id = self.get_array_type(declared_arg_types[1]);
            if !oid_is_valid(res_atype_id) {
                return Err(Error::new(
                    errcodes::ERRCODE_UNDEFINED_OBJECT,
                    format!(
                        "could not find array type for data type {}",
                        self.format_type_be(declared_arg_types[1])?
                    ),
                ));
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

/// The name of an operator in the form that the searches take.
fn operator_name(name: &OperatorName) -> QualifiedName<'_> {
    QualifiedName {
        schema: name.schema.as_deref(),
        name: &name.name,
    }
}
