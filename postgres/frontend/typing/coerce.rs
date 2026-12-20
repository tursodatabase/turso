// Translated from PostgreSQL 18.4, src/backend/parser/parse_coerce.c. See licenses/postgres-license.md.

//! Port of parse_coerce.c: which type conversions exist, and the expression for each.

use turso_ast::{CoercionForm, CollationId, Datum, Expr, TypeId, Typed};
use turso_pg_catalog::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    ANYARRAYOID, ANYCOMPATIBLEARRAYOID, ANYCOMPATIBLEMULTIRANGEOID, ANYCOMPATIBLENONARRAYOID,
    ANYCOMPATIBLEOID, ANYCOMPATIBLERANGEOID, ANYELEMENTOID, ANYENUMOID, ANYMULTIRANGEOID,
    ANYNONARRAYOID, ANYOID, ANYRANGEOID, BOOLOID, INT2VECTOROID, INT4OID, INTERVALOID,
    OIDVECTOROID, RECORDARRAYOID, RECORDOID, TEXTOID, UNKNOWNOID,
};
use crate::functions::ruleutils::PROKIND_FUNCTION;
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::nodes::{
    apply_relabel_type, as_typed, dialect_type, expression_returns_set, is_const, make_bool_const,
    make_int4_const, typed,
};
use crate::typing::oids::*;
use crate::typing::typer::{ParseState, TyperState};
use turso_core::{LimboError, Result};

/// Port of `CoercionContext`: where a cast is inserted. A later context allows every cast that
/// an earlier one allows. Example: int8 to int4 is an assignment cast, so `INSERT` of `8::int8`
/// into an int4 column works, but `repeat('a', 2::int8)` fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CoercionContext {
    /// A cast that the query does not write. Example: int4 to numeric in `SELECT 1 + 1.5`.
    Implicit,
    Assignment,
    /// A written cast: `CAST(x AS t)` or `x::t`.
    Explicit,
}

/// What `select_common_type` does when inputs have different type categories.
#[derive(Clone, Copy)]
enum CategoryMismatch<'a> {
    /// Returns no type.
    NoType,
    /// Fails with the name of the construct.
    Construct(&'a str),
    /// Fails with the message for the arguments of a function.
    Arguments,
}

/// Port of `CoercionPathType`: how a value is converted from one type to another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CoercionPath {
    None,
    /// Calls the cast function with this pg_proc oid. Example: `1::numeric` calls `numeric(int4)`.
    Func(Oid),
    /// Changes only the type, not the value. Example: varchar to text.
    RelabelType,
    /// Converts each element of an array. Example: `ARRAY[1, 2]::numeric[]`.
    ArrayCoerce,
    /// Prints the value with the source's output function and reads the text with the target's
    /// input function. Example: `'1'::text::int4`, which has no pg_cast row.
    CoerceViaIo,
}

impl ParseState<'_> {
    /// Port of `coerce_to_target_type`. Returns None when `ccontext` allows no conversion.
    /// - `cformat`: how ruleutils.c shows the conversion: as a call, a cast or nothing.
    pub(super) fn coerce_to_target_type(
        &mut self,
        expr: Expr,
        exprtype: Oid,
        targettype: Oid,
        targettypmod: i32,
        ccontext: CoercionContext,
        cformat: CoercionForm,
    ) -> Result<Option<Expr>> {
        if !self.can_coerce_type(&[exprtype], &[targettype], ccontext)? {
            return Ok(None);
        }

        // COLLATE binds more loosely than a cast, so it stays on top.
        let mut expr = expr;
        let mut top_collation = None;
        loop {
            match expr {
                Expr::Typed(node) if matches!(*node, Typed::Collate { .. }) => {
                    let Typed::Collate { arg, collation, .. } = *node else {
                        unreachable!("the guard matched a Collate");
                    };
                    top_collation.get_or_insert(collation);
                    expr = arg;
                }
                other => {
                    expr = other;
                    break;
                }
            }
        }

        // Keep the input only when a typmod step can add a second node. PostgreSQL compares
        // by identity, and a Const or Param that changed in place still counts as the input.
        let input = (targettypmod >= 0).then(|| expr.clone());
        let result =
            self.coerce_type(expr, exprtype, targettype, targettypmod, ccontext, cformat)?;

        // The typmod is a separate step: varchar(n) is a cast to varchar, then a length
        // check. When both steps add a node, the inner one is shown as implicit.
        let hide_input_coercion = input.is_some_and(|input| {
            result != input
                && !matches!(
                    as_typed(&result),
                    Some(Typed::Const { .. } | Typed::Param { .. })
                )
        });
        let mut result = self.coerce_type_typmod(
            result,
            targettype,
            targettypmod,
            ccontext,
            cformat,
            hide_input_coercion,
        )?;

        if let Some(collation) = top_collation {
            if self.type_is_collatable(targettype) {
                let ty = dialect_type(self.expr_type(&result)?, self.expr_typmod(&result)?);
                result = typed(Typed::Collate {
                    arg: result,
                    ty,
                    collation,
                });
            }
        }
        Ok(Some(result))
    }

    /// Port of `coerce_type`. The caller checked the conversion with `can_coerce_type`.
    /// The typmod is only used for an untyped constant.
    pub(super) fn coerce_type(
        &mut self,
        node: Expr,
        input_type_id: Oid,
        target_type_id: Oid,
        target_type_mod: i32,
        ccontext: CoercionContext,
        cformat: CoercionForm,
    ) -> Result<Expr> {
        if target_type_id == input_type_id {
            return Ok(node);
        }
        if matches!(
            target_type_id,
            ANYOID | ANYELEMENTOID | ANYNONARRAYOID | ANYCOMPATIBLEOID | ANYCOMPATIBLENONARRAYOID
        ) {
            return Ok(node);
        }
        if matches!(
            target_type_id,
            ANYARRAYOID
                | ANYENUMOID
                | ANYRANGEOID
                | ANYMULTIRANGEOID
                | ANYCOMPATIBLEARRAYOID
                | ANYCOMPATIBLERANGEOID
                | ANYCOMPATIBLEMULTIRANGEOID
        ) && input_type_id != UNKNOWNOID
        {
            // Pass a domain over array, enum or range as its base type, which the function knows.
            let base_type_id = self.get_base_type(input_type_id)?;
            if base_type_id != input_type_id {
                return Ok(typed(Typed::Relabel {
                    arg: node,
                    ty: dialect_type(base_type_id, -1),
                    collation: CollationId::NONE,
                    format: CoercionForm::ImplicitCast,
                }));
            }
            return Ok(node);
        }
        if input_type_id == UNKNOWNOID && is_const(&node) {
            return self.coerce_unknown_const(
                node,
                target_type_id,
                target_type_mod,
                ccontext,
                cformat,
            );
        }
        if let Some(Typed::Param { ty, .. }) = as_typed(&node) {
            // An untyped parameter takes the type of its first use (`variable_coerce_param_hook`).
            if ty.id.0 == UNKNOWNOID {
                return self.coerce_unknown_param(node, target_type_id);
            }
        }
        if let Expr::Typed(typed_node) = &node {
            if matches!(**typed_node, Typed::Collate { .. }) {
                let Expr::Typed(typed_node) = node else {
                    unreachable!("checked above");
                };
                let Typed::Collate { arg, collation, .. } = *typed_node else {
                    unreachable!("checked above");
                };
                let mut result = self.coerce_type(
                    arg,
                    input_type_id,
                    target_type_id,
                    target_type_mod,
                    ccontext,
                    cformat,
                )?;
                if self.type_is_collatable(target_type_id) {
                    let ty = dialect_type(self.expr_type(&result)?, self.expr_typmod(&result)?);
                    result = typed(Typed::Collate {
                        arg: result,
                        ty,
                        collation,
                    });
                }
                return Ok(result);
            }
        }
        let pathtype = self.find_coercion_pathway(target_type_id, input_type_id, ccontext)?;
        if pathtype != CoercionPath::None {
            let mut base_type_mod = target_type_mod;
            let base_type_id = self.get_base_type_and_typmod(target_type_id, &mut base_type_mod)?;
            if pathtype != CoercionPath::RelabelType {
                let result = self.build_coercion_expression(
                    node,
                    pathtype,
                    base_type_id,
                    base_type_mod,
                    ccontext,
                    cformat,
                )?;
                return self.coerce_to_domain(
                    result,
                    base_type_id,
                    base_type_mod,
                    target_type_id,
                    ccontext,
                    cformat,
                );
            }
            // Binary-coercible, such as varchar to text. A RelabelType still carries the new type.
            if base_type_id != target_type_id {
                return self.coerce_to_domain(
                    node,
                    base_type_id,
                    base_type_mod,
                    target_type_id,
                    ccontext,
                    cformat,
                );
            }
            return Ok(typed(Typed::Relabel {
                arg: node,
                ty: dialect_type(target_type_id, -1),
                collation: CollationId::NONE,
                format: cformat,
            }));
        }
        if input_type_id == RECORDOID && self.is_complex(target_type_id)? {
            // FIXME(pg-composite): converting a ROW() to a composite type needs the fields'
            // types from pg_attribute. The typer has no pg_attribute lookup.
            return Err(Report::unsupported(format!(
                "cast of a row to composite type {} is not supported",
                self.format_type_be(target_type_id)?
            ))
            .into());
        }
        if target_type_id == RECORDOID && self.is_complex(input_type_id)? {
            return Ok(node);
        }
        if target_type_id == RECORDARRAYOID && self.is_complex_array(input_type_id)? {
            return Ok(node);
        }
        // can_coerce_type accepts these only through row_type_is_a, which accepts nothing.
        unreachable!(
            "can_coerce_type accepted the conversion from {input_type_id} to {target_type_id}"
        )
    }

    /// Converts an untyped constant with the target type's input function.
    /// Example: in `SELECT 1 = '1'`, the literal `'1'` becomes the int4 constant 1.
    fn coerce_unknown_const(
        &mut self,
        node: Expr,
        target_type_id: Oid,
        target_type_mod: i32,
        ccontext: CoercionContext,
        cformat: CoercionForm,
    ) -> Result<Expr> {
        let Expr::Typed(con) = node else {
            unreachable!("the caller checked that the node is a Const");
        };
        let Typed::Const { value, .. } = *con else {
            unreachable!("the caller checked that the node is a Const");
        };
        // Use the base type's input function, not domain_in, so domain checks run at run time.
        let mut base_type_mod = target_type_mod;
        let base_type_id = self.get_base_type_and_typmod(target_type_id, &mut base_type_mod)?;
        // Input functions get no typmod, and the caller applies the length conversion.
        // Only interval needs the typmod to read its input.
        let input_type_mod = if base_type_id == INTERVALOID {
            base_type_mod
        } else {
            -1
        };
        let base_type = self.type_row(base_type_id)?;
        let value = match value {
            Datum::Null => Datum::Null,
            Datum::Text(text) => self.string_type_datum(&base_type, &text, input_type_mod)?,
            other => unreachable!("a constant of type unknown holds its text, not {other:?}"),
        };
        let result = typed(Typed::Const {
            value,
            ty: dialect_type(base_type_id, input_type_mod),
            collation: CollationId(base_type.typcollation),
        });
        self.coerce_to_domain(
            result,
            base_type_id,
            base_type_mod,
            target_type_id,
            ccontext,
            cformat,
        )
    }

    /// Port of `coerce_to_domain`. Returns `arg` when `type_id` is not a domain.
    fn coerce_to_domain(
        &mut self,
        arg: Expr,
        base_type_id: Oid,
        base_type_mod: i32,
        type_id: Oid,
        ccontext: CoercionContext,
        cformat: CoercionForm,
    ) -> Result<Expr> {
        assert!(oid_is_valid(base_type_id), "a domain has a base type");
        if base_type_id == type_id {
            return Ok(arg);
        }
        // Apply the base type's typmod first, so the domain checks see the stored value.
        let arg = if base_type_mod >= 0 {
            self.coerce_type_typmod(
                arg,
                base_type_id,
                base_type_mod,
                ccontext,
                CoercionForm::ImplicitCast,
                false,
            )?
        } else {
            arg
        };
        Ok(typed(Typed::CoerceToDomain {
            arg,
            ty: turso_ast::TypeId(type_id),
            collation: CollationId::NONE,
            format: cformat,
        }))
    }

    /// Port of `coerce_type_typmod`: applies a typmod with the type's length cast.
    /// Example: `'abc'::varchar(2)` returns `ab`.
    fn coerce_type_typmod(
        &mut self,
        mut node: Expr,
        target_type_id: Oid,
        target_typ_mod: i32,
        ccontext: CoercionContext,
        cformat: CoercionForm,
        hide_input_coercion: bool,
    ) -> Result<Expr> {
        if target_typ_mod == self.expr_typmod(&node)? {
            return Ok(node);
        }
        if hide_input_coercion {
            hide_coercion_node(&mut node);
        }
        let pathtype = if target_typ_mod < 0 {
            CoercionPath::None
        } else {
            self.find_typmod_coercion_function(target_type_id)?
        };
        if pathtype != CoercionPath::None {
            self.build_coercion_expression(
                node,
                pathtype,
                target_type_id,
                target_typ_mod,
                ccontext,
                cformat,
            )
        } else {
            let collation = self.expr_collation(&node)?;
            apply_relabel_type(
                self.cx,
                node,
                target_type_id,
                target_typ_mod,
                collation,
                cformat,
            )
        }
    }

    /// Port of `build_coercion_expression`.
    fn build_coercion_expression(
        &mut self,
        node: Expr,
        pathtype: CoercionPath,
        target_type_id: Oid,
        target_typ_mod: i32,
        ccontext: CoercionContext,
        cformat: CoercionForm,
    ) -> Result<Expr> {
        match pathtype {
            CoercionPath::Func(func_id) => {
                let procstruct = self.proc_row(func_id)?;
                // A cast function takes the value, and optionally the typmod and an explicit flag.
                assert!(
                    !procstruct.proretset,
                    "a length conversion function returns one value"
                );
                assert_eq!(
                    procstruct.prokind, PROKIND_FUNCTION,
                    "a length conversion is a plain function"
                );
                let nargs = procstruct.proargtypes.len();
                assert!(
                    (1..=3).contains(&nargs),
                    "a length conversion function has 1 to 3 arguments"
                );
                assert!(
                    nargs < 2 || procstruct.proargtypes[1] == INT4OID,
                    "the second argument of a length conversion is the int4 typmod"
                );
                assert!(
                    nargs < 3 || procstruct.proargtypes[2] == BOOLOID,
                    "the third argument of a length conversion is the boolean isExplicit"
                );
                self.require_implementation(func_id)?;

                let mut args = vec![node];
                if nargs >= 2 {
                    args.push(make_int4_const(target_typ_mod));
                }
                if nargs == 3 {
                    args.push(make_bool_const(ccontext == CoercionContext::Explicit));
                }
                // The node carries the typmod, so nothing has to read the second argument again.
                let result_typmod = if nargs >= 2 { target_typ_mod } else { -1 };
                Ok(typed(Typed::Func {
                    function: turso_ast::FunctionId(func_id),
                    args,
                    result: dialect_type(target_type_id, result_typmod),
                    collation: CollationId::NONE,
                    input_collation: CollationId::NONE,
                    format: cformat,
                }))
            }
            CoercionPath::ArrayCoerce => {
                let mut source_base_type_mod = self.expr_typmod(&node)?;
                let source_base_type_id = self
                    .get_base_type_and_typmod(self.expr_type(&node)?, &mut source_base_type_mod)?;
                let source_element_type = self.get_element_type(source_base_type_id);
                assert!(
                    oid_is_valid(source_element_type),
                    "an array conversion starts from an array type"
                );
                let ctest = typed(Typed::CaseTest {
                    ty: dialect_type(source_element_type, source_base_type_mod),
                    collation: CollationId::NONE,
                });
                let target_element_type = self.get_element_type(target_type_id);
                assert!(
                    oid_is_valid(target_element_type),
                    "an array conversion ends at an array type"
                );
                let elemexpr = self
                    .coerce_to_target_type(
                        ctest,
                        source_element_type,
                        target_element_type,
                        target_typ_mod,
                        ccontext,
                        cformat,
                    )?
                    .expect("find_coercion_pathway found the conversion of the element type");
                // The element conversion can return a different typmod than the one asked for.
                let result_typmod = self.expr_typmod(&elemexpr)?;
                Ok(typed(Typed::ArrayCoerce {
                    arg: node,
                    element: elemexpr,
                    ty: dialect_type(target_type_id, result_typmod),
                    collation: CollationId::NONE,
                    format: cformat,
                }))
            }
            CoercionPath::CoerceViaIo => {
                let source_type_id = self.expr_type(&node)?;
                let source = self.type_row(source_type_id)?;
                self.require_implementation(source.typoutput)?;
                let target = self.type_row(target_type_id)?;
                self.require_implementation(target.typinput)?;
                Ok(typed(Typed::CoerceViaIo {
                    arg: node,
                    source: TypeId(source_type_id),
                    ty: TypeId(target_type_id),
                    collation: CollationId::NONE,
                    format: cformat,
                }))
            }
            CoercionPath::None | CoercionPath::RelabelType => {
                unreachable!("the caller builds no node for the path {pathtype:?}")
            }
        }
    }

    /// Port of `coerce_to_boolean`. `construct_name` names the construct in the error.
    /// Example: PostgreSQL has no truthy values. `WHERE 't'` is cast to boolean and `WHERE 1`
    /// fails with "argument of WHERE must be type boolean".
    pub(super) fn coerce_to_boolean(&mut self, node: Expr, construct_name: &str) -> Result<Expr> {
        let input_type_id = self.expr_type(&node)?;
        let mut node = node;
        if input_type_id != BOOLOID {
            let coerced = self.coerce_to_target_type(
                node,
                input_type_id,
                BOOLOID,
                -1,
                CoercionContext::Assignment,
                CoercionForm::ImplicitCast,
            )?;
            node = match coerced {
                Some(coerced) => coerced,
                None => {
                    return Err(Report::new(
                        errcodes::ERRCODE_DATATYPE_MISMATCH,
                        format!(
                            "argument of {construct_name} must be type boolean, not type {}",
                            self.format_type_be(input_type_id)?
                        ),
                    )
                    .into())
                }
            };
        }
        if expression_returns_set(&node) {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!("argument of {construct_name} must not return a set"),
            )
            .into());
        }
        Ok(node)
    }

    /// Port of `coerce_to_specific_type_typmod`.
    fn coerce_to_specific_type_typmod(
        &mut self,
        node: Expr,
        target_type_id: Oid,
        target_typmod: i32,
        construct_name: &str,
    ) -> Result<Expr> {
        let input_type_id = self.expr_type(&node)?;
        let mut node = node;
        if input_type_id != target_type_id {
            let coerced = self.coerce_to_target_type(
                node,
                input_type_id,
                target_type_id,
                target_typmod,
                CoercionContext::Assignment,
                CoercionForm::ImplicitCast,
            )?;
            node = match coerced {
                Some(coerced) => coerced,
                None => {
                    return Err(Report::new(
                        errcodes::ERRCODE_DATATYPE_MISMATCH,
                        format!(
                            "argument of {construct_name} must be type {}, not type {}",
                            self.format_type_be(target_type_id)?,
                            self.format_type_be(input_type_id)?
                        ),
                    )
                    .into())
                }
            };
        }
        if expression_returns_set(&node) {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!("argument of {construct_name} must not return a set"),
            )
            .into());
        }
        Ok(node)
    }

    /// Port of `coerce_to_specific_type`.
    pub(super) fn coerce_to_specific_type(
        &mut self,
        node: Expr,
        target_type_id: Oid,
        construct_name: &str,
    ) -> Result<Expr> {
        self.coerce_to_specific_type_typmod(node, target_type_id, -1, construct_name)
    }

    /// Port of `coerce_to_common_type`. `context` names the construct in the error.
    pub(super) fn coerce_to_common_type(
        &mut self,
        node: Expr,
        target_type_id: Oid,
        context: &str,
    ) -> Result<Expr> {
        let input_type_id = self.expr_type(&node)?;
        if input_type_id == target_type_id {
            return Ok(node);
        }
        if self.can_coerce_type(
            &[input_type_id],
            &[target_type_id],
            CoercionContext::Implicit,
        )? {
            self.coerce_type(
                node,
                input_type_id,
                target_type_id,
                -1,
                CoercionContext::Implicit,
                CoercionForm::ImplicitCast,
            )
        } else {
            Err(Report::new(
                errcodes::ERRCODE_CANNOT_COERCE,
                format!(
                    "{context} could not convert type {} to {}",
                    self.format_type_be(input_type_id)?,
                    self.format_type_be(target_type_id)?
                ),
            )
            .into())
        }
    }

    /// Port of `select_common_typmod`. Returns -1 when the inputs differ.
    pub(super) fn select_common_typmod(&self, exprs: &[&Expr], common_type: Oid) -> Result<i32> {
        let mut result = -1;
        for (index, expr) in exprs.iter().enumerate() {
            if self.expr_type(expr)? != common_type {
                return Ok(-1);
            }
            let typmod = self.expr_typmod(expr)?;
            if index == 0 {
                result = typmod;
            } else if result != typmod {
                return Ok(-1);
            }
        }
        Ok(result)
    }

    pub(super) fn expr_types(&self, exprs: &[&Expr]) -> Result<Vec<Oid>> {
        exprs.iter().map(|expr| self.expr_type(expr)).collect()
    }
}

impl TyperState {
    /// Port of `can_coerce_type`: true when each input type converts to its target in `ccontext`.
    pub(super) fn can_coerce_type(
        &self,
        input_typeids: &[Oid],
        target_typeids: &[Oid],
        ccontext: CoercionContext,
    ) -> Result<bool> {
        let mut have_generics = false;
        for (&input_type_id, &target_type_id) in input_typeids.iter().zip(target_typeids) {
            if input_type_id == target_type_id {
                continue;
            }
            if target_type_id == ANYOID {
                continue;
            }
            if is_polymorphic_type(target_type_id) {
                have_generics = true;
                continue;
            }
            // An untyped constant converts to every type, or fails when its text is read.
            if input_type_id == UNKNOWNOID {
                continue;
            }
            if self.find_coercion_pathway(target_type_id, input_type_id, ccontext)?
                != CoercionPath::None
            {
                continue;
            }
            if input_type_id == RECORDOID && self.is_complex(target_type_id)? {
                continue;
            }
            if target_type_id == RECORDOID && self.is_complex(input_type_id)? {
                continue;
            }
            if target_type_id == RECORDARRAYOID && self.is_complex_array(input_type_id)? {
                continue;
            }
            if self.row_type_is_a(input_type_id, target_type_id) {
                continue;
            }
            return Ok(false);
        }
        if have_generics && !self.check_generic_type_consistency(input_typeids, target_typeids)? {
            return Ok(false);
        }
        Ok(true)
    }

    /// Port of `select_common_type`: returns the type of a UNION, CASE or similar construct.
    /// With `context` None, inputs of different categories return 0 and no error.
    /// Example: `CASE WHEN true THEN 1 ELSE 2.5 END` is numeric.
    pub(super) fn select_common_type(&self, types: &[Oid], context: Option<&str>) -> Result<Oid> {
        let mismatch = match context {
            Some(context) => CategoryMismatch::Construct(context),
            None => CategoryMismatch::NoType,
        };
        self.select_common_type_of(types, mismatch)
    }

    /// Port of `select_common_type_from_oids`.
    fn select_common_type_from_oids(&self, typeids: &[Oid], noerror: bool) -> Result<Oid> {
        let mismatch = if noerror {
            CategoryMismatch::NoType
        } else {
            CategoryMismatch::Arguments
        };
        self.select_common_type_of(typeids, mismatch)
    }

    /// The shared rule of the two `select_common_type` ports. Only the error differs.
    fn select_common_type_of(&self, types: &[Oid], mismatch: CategoryMismatch<'_>) -> Result<Oid> {
        assert!(!types.is_empty(), "a common type needs one input or more");
        let mut ptype = types[0];
        // Inputs of one known type keep it, even a domain.
        if ptype != UNKNOWNOID && types.iter().all(|ntype| *ntype == ptype) {
            return Ok(ptype);
        }
        ptype = self.get_base_type(ptype)?;
        let (mut pcategory, mut pispreferred) = self.get_type_category_preferred(ptype)?;
        for &ntype in &types[1..] {
            let ntype = self.get_base_type(ntype)?;
            if ntype == UNKNOWNOID || ntype == ptype {
                continue;
            }
            let (ncategory, nispreferred) = self.get_type_category_preferred(ntype)?;
            if ptype == UNKNOWNOID {
                ptype = ntype;
                pcategory = ncategory;
                pispreferred = nispreferred;
            } else if ncategory != pcategory {
                let message = match mismatch {
                    CategoryMismatch::NoType => return Ok(INVALID_OID),
                    CategoryMismatch::Construct(context) => format!(
                        "{context} types {} and {} cannot be matched",
                        self.format_type_be(ptype)?,
                        self.format_type_be(ntype)?
                    ),
                    CategoryMismatch::Arguments => format!(
                        "argument types {} and {} cannot be matched",
                        self.format_type_be(ptype)?,
                        self.format_type_be(ntype)?
                    ),
                };
                return Err(Report::new(errcodes::ERRCODE_DATATYPE_MISMATCH, message).into());
            } else if !pispreferred
                && self.can_coerce_type(&[ptype], &[ntype], CoercionContext::Implicit)?
                && !self.can_coerce_type(&[ntype], &[ptype], CoercionContext::Implicit)?
            {
                // The new type is wider: the old one converts to it implicitly, not the reverse.
                ptype = ntype;
                pcategory = ncategory;
                pispreferred = nispreferred;
            }
        }
        // All inputs are untyped: use text. Example: `SELECT 'a' UNION SELECT 'b'` is text.
        if ptype == UNKNOWNOID {
            ptype = TEXTOID;
        }
        Ok(ptype)
    }

    /// Port of `verify_common_type`.
    pub(super) fn verify_common_type(&self, common_type: Oid, types: &[Oid]) -> Result<bool> {
        for &ntype in types {
            if !self.can_coerce_type(&[ntype], &[common_type], CoercionContext::Implicit)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Port of `check_generic_type_consistency`.
    fn check_generic_type_consistency(
        &self,
        actual_arg_types: &[Oid],
        declared_arg_types: &[Oid],
    ) -> Result<bool> {
        let mut elem_typeid = INVALID_OID;
        let mut array_typeid = INVALID_OID;
        let mut range_typeid = INVALID_OID;
        let mut multirange_typeid = INVALID_OID;
        let mut anycompatible_range_typeid = INVALID_OID;
        let mut anycompatible_range_typelem = INVALID_OID;
        let mut anycompatible_multirange_typeid = INVALID_OID;
        let mut anycompatible_multirange_typelem = INVALID_OID;
        let mut have_anynonarray = false;
        let mut have_anyenum = false;
        let mut have_anycompatible_nonarray = false;
        let mut anycompatible_actual_types: Vec<Oid> = Vec::new();

        // An untyped argument agrees with everything.
        for (&decl_type, &actual_type) in declared_arg_types.iter().zip(actual_arg_types) {
            let mut actual_type = actual_type;
            match decl_type {
                ANYELEMENTOID | ANYNONARRAYOID | ANYENUMOID => {
                    if decl_type == ANYNONARRAYOID {
                        have_anynonarray = true;
                    } else if decl_type == ANYENUMOID {
                        have_anyenum = true;
                    }
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    if oid_is_valid(elem_typeid) && actual_type != elem_typeid {
                        return Ok(false);
                    }
                    elem_typeid = actual_type;
                }
                ANYARRAYOID => {
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(array_typeid) && actual_type != array_typeid {
                        return Ok(false);
                    }
                    array_typeid = actual_type;
                }
                ANYRANGEOID => {
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(range_typeid) && actual_type != range_typeid {
                        return Ok(false);
                    }
                    range_typeid = actual_type;
                }
                ANYMULTIRANGEOID => {
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(multirange_typeid) && actual_type != multirange_typeid {
                        return Ok(false);
                    }
                    multirange_typeid = actual_type;
                }
                ANYCOMPATIBLEOID | ANYCOMPATIBLENONARRAYOID => {
                    if decl_type == ANYCOMPATIBLENONARRAYOID {
                        have_anycompatible_nonarray = true;
                    }
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    anycompatible_actual_types.push(actual_type);
                }
                ANYCOMPATIBLEARRAYOID => {
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    let elem_type = self.get_element_type(actual_type);
                    if !oid_is_valid(elem_type) {
                        return Ok(false);
                    }
                    anycompatible_actual_types.push(elem_type);
                }
                ANYCOMPATIBLERANGEOID => {
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(anycompatible_range_typeid) {
                        if anycompatible_range_typeid != actual_type {
                            return Ok(false);
                        }
                    } else {
                        anycompatible_range_typeid = actual_type;
                        anycompatible_range_typelem = self.get_range_subtype(actual_type);
                        if !oid_is_valid(anycompatible_range_typelem) {
                            return Ok(false);
                        }
                        anycompatible_actual_types.push(anycompatible_range_typelem);
                    }
                }
                ANYCOMPATIBLEMULTIRANGEOID => {
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(anycompatible_multirange_typeid) {
                        if anycompatible_multirange_typeid != actual_type {
                            return Ok(false);
                        }
                    } else {
                        anycompatible_multirange_typeid = actual_type;
                        anycompatible_multirange_typelem = self.get_multirange_range(actual_type);
                        if !oid_is_valid(anycompatible_multirange_typelem) {
                            return Ok(false);
                        }
                    }
                }
                _ => {}
            }
        }

        if oid_is_valid(array_typeid) {
            if array_typeid == ANYARRAYOID {
                // A pg_statistic column of type anyarray. Nothing constrains its element type.
            } else {
                let array_typelem = self.get_element_type(array_typeid);
                if !oid_is_valid(array_typelem) {
                    return Ok(false);
                }
                if !oid_is_valid(elem_typeid) {
                    elem_typeid = array_typelem;
                } else if array_typelem != elem_typeid {
                    return Ok(false);
                }
            }
        }

        if oid_is_valid(multirange_typeid) {
            let multirange_typelem = self.get_multirange_range(multirange_typeid);
            if !oid_is_valid(multirange_typelem) {
                return Ok(false);
            }
            if !oid_is_valid(range_typeid) {
                range_typeid = multirange_typelem;
                if !oid_is_valid(self.get_range_subtype(multirange_typelem)) {
                    return Ok(false);
                }
            } else if multirange_typelem != range_typeid {
                return Ok(false);
            }
        }

        if oid_is_valid(range_typeid) {
            let range_typelem = self.get_range_subtype(range_typeid);
            if !oid_is_valid(range_typelem) {
                return Ok(false);
            }
            if !oid_is_valid(elem_typeid) {
                elem_typeid = range_typelem;
            } else if range_typelem != elem_typeid {
                return Ok(false);
            }
        }

        if have_anynonarray && self.type_is_array_domain(elem_typeid) {
            return Ok(false);
        }
        if have_anyenum && !self.type_is_enum(elem_typeid) {
            return Ok(false);
        }

        if oid_is_valid(anycompatible_multirange_typeid) {
            if oid_is_valid(anycompatible_range_typeid) {
                if anycompatible_multirange_typelem != anycompatible_range_typeid {
                    return Ok(false);
                }
            } else {
                anycompatible_range_typeid = anycompatible_multirange_typelem;
                anycompatible_range_typelem = self.get_range_subtype(anycompatible_range_typeid);
                if !oid_is_valid(anycompatible_range_typelem) {
                    return Ok(false);
                }
                anycompatible_actual_types.push(anycompatible_range_typelem);
            }
        }

        if !anycompatible_actual_types.is_empty() {
            let anycompatible_typeid =
                self.select_common_type_from_oids(&anycompatible_actual_types, true)?;
            if !oid_is_valid(anycompatible_typeid) {
                return Ok(false);
            }
            if !self.verify_common_type(anycompatible_typeid, &anycompatible_actual_types)? {
                return Ok(false);
            }
            if have_anycompatible_nonarray && self.type_is_array_domain(anycompatible_typeid) {
                return Ok(false);
            }
            // A range's subtype cannot be converted, so the common type must equal it.
            if oid_is_valid(anycompatible_range_typelem)
                && anycompatible_range_typelem != anycompatible_typeid
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Port of `enforce_generic_type_consistency` with `allow_poly` false.
    /// Replaces each polymorphic entry of `declared_arg_types` and returns the result type.
    /// Example: `array_append(ARRAY[1], 2)` resolves anyarray to int4[].
    pub(super) fn enforce_generic_type_consistency(
        &self,
        actual_arg_types: &[Oid],
        declared_arg_types: &mut [Oid],
        rettype: Oid,
    ) -> Result<Oid> {
        let report = |message: String| Report::new(errcodes::ERRCODE_DATATYPE_MISMATCH, message);
        let mismatch = |message: String| -> LimboError { report(message).into() };
        let not_all_alike = |name: &str, first: Oid, second: Oid| -> Result<LimboError> {
            Ok(
                report(format!("arguments declared \"{name}\" are not all alike"))
                    .detail(format!(
                        "{} versus {}",
                        self.format_type_be(first)?,
                        self.format_type_be(second)?
                    ))
                    .into(),
            )
        };
        let not_consistent =
            |one: &str, other: &str, first: Oid, second: Oid| -> Result<LimboError> {
                Ok(report(format!(
                    "argument declared {one} is not consistent with argument declared {other}"
                ))
                .detail(format!(
                    "{} versus {}",
                    self.format_type_be(first)?,
                    self.format_type_be(second)?
                ))
                .into())
            };
        let undetermined = |name: &str| {
            mismatch(format!(
                "could not determine polymorphic type {name} because input has type unknown"
            ))
        };

        let mut have_poly_anycompatible = false;
        let mut have_poly_unknowns = false;
        let mut elem_typeid = INVALID_OID;
        let mut array_typeid = INVALID_OID;
        let mut range_typeid = INVALID_OID;
        let mut multirange_typeid = INVALID_OID;
        let mut anycompatible_typeid = INVALID_OID;
        let mut anycompatible_array_typeid = INVALID_OID;
        let mut anycompatible_range_typeid = INVALID_OID;
        let mut anycompatible_range_typelem = INVALID_OID;
        let mut anycompatible_multirange_typeid = INVALID_OID;
        let mut anycompatible_multirange_typelem = INVALID_OID;
        let mut have_anynonarray = rettype == ANYNONARRAYOID;
        let mut have_anyenum = rettype == ANYENUMOID;
        let mut have_anymultirange = rettype == ANYMULTIRANGEOID;
        let mut have_anycompatible_nonarray = rettype == ANYCOMPATIBLENONARRAYOID;
        let mut have_anycompatible_array = rettype == ANYCOMPATIBLEARRAYOID;
        let mut have_anycompatible_range = rettype == ANYCOMPATIBLERANGEOID;
        let mut have_anycompatible_multirange = rettype == ANYCOMPATIBLEMULTIRANGEOID;
        let mut n_poly_args = 0;
        let mut anycompatible_actual_types: Vec<Oid> = Vec::new();

        for (&decl_type, &actual_type) in declared_arg_types.iter().zip(actual_arg_types) {
            let mut actual_type = actual_type;
            match decl_type {
                ANYELEMENTOID | ANYNONARRAYOID | ANYENUMOID => {
                    n_poly_args += 1;
                    if decl_type == ANYNONARRAYOID {
                        have_anynonarray = true;
                    } else if decl_type == ANYENUMOID {
                        have_anyenum = true;
                    }
                    if actual_type == UNKNOWNOID {
                        have_poly_unknowns = true;
                        continue;
                    }
                    if oid_is_valid(elem_typeid) && actual_type != elem_typeid {
                        return Err(not_all_alike("anyelement", elem_typeid, actual_type)?);
                    }
                    elem_typeid = actual_type;
                }
                ANYARRAYOID => {
                    n_poly_args += 1;
                    if actual_type == UNKNOWNOID {
                        have_poly_unknowns = true;
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(array_typeid) && actual_type != array_typeid {
                        return Err(not_all_alike("anyarray", array_typeid, actual_type)?);
                    }
                    array_typeid = actual_type;
                }
                ANYRANGEOID => {
                    n_poly_args += 1;
                    if actual_type == UNKNOWNOID {
                        have_poly_unknowns = true;
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(range_typeid) && actual_type != range_typeid {
                        return Err(not_all_alike("anyrange", range_typeid, actual_type)?);
                    }
                    range_typeid = actual_type;
                }
                ANYMULTIRANGEOID => {
                    n_poly_args += 1;
                    have_anymultirange = true;
                    if actual_type == UNKNOWNOID {
                        have_poly_unknowns = true;
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(multirange_typeid) && actual_type != multirange_typeid {
                        return Err(not_all_alike(
                            "anymultirange",
                            multirange_typeid,
                            actual_type,
                        )?);
                    }
                    multirange_typeid = actual_type;
                }
                ANYCOMPATIBLEOID | ANYCOMPATIBLENONARRAYOID => {
                    have_poly_anycompatible = true;
                    if decl_type == ANYCOMPATIBLENONARRAYOID {
                        have_anycompatible_nonarray = true;
                    }
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    anycompatible_actual_types.push(actual_type);
                }
                ANYCOMPATIBLEARRAYOID => {
                    have_poly_anycompatible = true;
                    have_anycompatible_array = true;
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    let anycompatible_elem_type = self.get_element_type(actual_type);
                    if !oid_is_valid(anycompatible_elem_type) {
                        return Err(mismatch(format!(
                            "argument declared anycompatiblearray is not an array but type {}",
                            self.format_type_be(actual_type)?
                        )));
                    }
                    anycompatible_actual_types.push(anycompatible_elem_type);
                }
                ANYCOMPATIBLERANGEOID => {
                    have_poly_anycompatible = true;
                    have_anycompatible_range = true;
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(anycompatible_range_typeid) {
                        if anycompatible_range_typeid != actual_type {
                            return Err(not_all_alike(
                                "anycompatiblerange",
                                anycompatible_range_typeid,
                                actual_type,
                            )?);
                        }
                    } else {
                        anycompatible_range_typeid = actual_type;
                        anycompatible_range_typelem = self.get_range_subtype(actual_type);
                        if !oid_is_valid(anycompatible_range_typelem) {
                            return Err(mismatch(format!(
                                "argument declared anycompatiblerange is not a range type but type {}",
                                self.format_type_be(actual_type)?
                            )));
                        }
                        anycompatible_actual_types.push(anycompatible_range_typelem);
                    }
                }
                ANYCOMPATIBLEMULTIRANGEOID => {
                    have_poly_anycompatible = true;
                    have_anycompatible_multirange = true;
                    if actual_type == UNKNOWNOID {
                        continue;
                    }
                    actual_type = self.get_base_type(actual_type)?;
                    if oid_is_valid(anycompatible_multirange_typeid) {
                        if anycompatible_multirange_typeid != actual_type {
                            return Err(not_all_alike(
                                "anycompatiblemultirange",
                                anycompatible_multirange_typeid,
                                actual_type,
                            )?);
                        }
                    } else {
                        anycompatible_multirange_typeid = actual_type;
                        anycompatible_multirange_typelem = self.get_multirange_range(actual_type);
                        if !oid_is_valid(anycompatible_multirange_typelem) {
                            return Err(mismatch(format!(
                                "argument declared anycompatiblemultirange is not a multirange type but type {}",
                                self.format_type_be(actual_type)?
                            )));
                        }
                    }
                }
                _ => {}
            }
        }

        if n_poly_args == 0 && !have_poly_anycompatible {
            return Ok(rettype);
        }

        if n_poly_args > 0 {
            if oid_is_valid(array_typeid) {
                let array_typelem = if array_typeid == ANYARRAYOID {
                    // A pg_statistic column of type anyarray. Its element type is unknown, so the
                    // function must not need it.
                    if n_poly_args != 1
                        || (rettype != ANYARRAYOID && is_polymorphic_type_family1(rettype))
                    {
                        return Err(mismatch(
                            "cannot determine element type of \"anyarray\" argument".to_string(),
                        ));
                    }
                    ANYELEMENTOID
                } else {
                    let array_typelem = self.get_element_type(array_typeid);
                    if !oid_is_valid(array_typelem) {
                        return Err(mismatch(format!(
                            "argument declared anyarray is not an array but type {}",
                            self.format_type_be(array_typeid)?
                        )));
                    }
                    array_typelem
                };
                if !oid_is_valid(elem_typeid) {
                    elem_typeid = array_typelem;
                } else if array_typelem != elem_typeid {
                    return Err(not_consistent(
                        "anyarray",
                        "anyelement",
                        array_typeid,
                        elem_typeid,
                    )?);
                }
            }

            if oid_is_valid(multirange_typeid) {
                let multirange_typelem = self.get_multirange_range(multirange_typeid);
                if !oid_is_valid(multirange_typelem) {
                    return Err(mismatch(format!(
                        "argument declared anymultirange is not a multirange type but type {}",
                        self.format_type_be(multirange_typeid)?
                    )));
                }
                if !oid_is_valid(range_typeid) {
                    range_typeid = multirange_typelem;
                } else if multirange_typelem != range_typeid {
                    return Err(not_consistent(
                        "anymultirange",
                        "anyrange",
                        multirange_typeid,
                        range_typeid,
                    )?);
                }
            } else if have_anymultirange && oid_is_valid(range_typeid) {
                multirange_typeid = self.get_range_multirange(range_typeid);
            }

            if oid_is_valid(range_typeid) {
                let range_typelem = self.get_range_subtype(range_typeid);
                if !oid_is_valid(range_typelem) {
                    return Err(mismatch(format!(
                        "argument declared anyrange is not a range type but type {}",
                        self.format_type_be(range_typeid)?
                    )));
                }
                if !oid_is_valid(elem_typeid) {
                    elem_typeid = range_typelem;
                } else if range_typelem != elem_typeid {
                    return Err(not_consistent(
                        "anyrange",
                        "anyelement",
                        range_typeid,
                        elem_typeid,
                    )?);
                }
            }

            if !oid_is_valid(elem_typeid) {
                return Err(mismatch(
                    "could not determine polymorphic type because input has type unknown"
                        .to_string(),
                ));
            }
            if have_anynonarray
                && elem_typeid != ANYELEMENTOID
                && self.type_is_array_domain(elem_typeid)
            {
                return Err(mismatch(format!(
                    "type matched to anynonarray is an array type: {}",
                    self.format_type_be(elem_typeid)?
                )));
            }
            if have_anyenum && elem_typeid != ANYELEMENTOID && !self.type_is_enum(elem_typeid) {
                return Err(mismatch(format!(
                    "type matched to anyenum is not an enum type: {}",
                    self.format_type_be(elem_typeid)?
                )));
            }
        }

        if have_poly_anycompatible {
            if oid_is_valid(anycompatible_multirange_typeid) {
                if oid_is_valid(anycompatible_range_typeid) {
                    if anycompatible_multirange_typelem != anycompatible_range_typeid {
                        return Err(not_consistent(
                            "anycompatiblemultirange",
                            "anycompatiblerange",
                            anycompatible_multirange_typeid,
                            anycompatible_range_typeid,
                        )?);
                    }
                } else {
                    anycompatible_range_typeid = anycompatible_multirange_typelem;
                    anycompatible_range_typelem =
                        self.get_range_subtype(anycompatible_range_typeid);
                    if !oid_is_valid(anycompatible_range_typelem) {
                        return Err(mismatch(format!(
                            "argument declared anycompatiblemultirange is not a multirange type but type {}",
                            self.format_type_be(anycompatible_multirange_typeid)?
                        )));
                    }
                    have_anycompatible_range = true;
                    anycompatible_actual_types.push(anycompatible_range_typelem);
                }
            } else if have_anycompatible_multirange && oid_is_valid(anycompatible_range_typeid) {
                anycompatible_multirange_typeid =
                    self.get_range_multirange(anycompatible_range_typeid);
            }

            if !anycompatible_actual_types.is_empty() {
                anycompatible_typeid =
                    self.select_common_type_from_oids(&anycompatible_actual_types, false)?;
                if !self.verify_common_type(anycompatible_typeid, &anycompatible_actual_types)? {
                    return Err(mismatch(
                        "arguments of anycompatible family cannot be cast to a common type"
                            .to_string(),
                    ));
                }
                if have_anycompatible_array {
                    anycompatible_array_typeid = self.get_array_type(anycompatible_typeid);
                    if !oid_is_valid(anycompatible_array_typeid) {
                        return Err(self.no_array_type(anycompatible_typeid)?);
                    }
                }
                if have_anycompatible_range {
                    // A range type cannot be found from its subtype.
                    if !oid_is_valid(anycompatible_range_typeid) {
                        return Err(undetermined("anycompatiblerange"));
                    }
                    if anycompatible_range_typelem != anycompatible_typeid {
                        return Err(mismatch(format!(
                            "anycompatiblerange type {} does not match anycompatible type {}",
                            self.format_type_be(anycompatible_range_typeid)?,
                            self.format_type_be(anycompatible_typeid)?
                        )));
                    }
                }
                if have_anycompatible_multirange {
                    if !oid_is_valid(anycompatible_multirange_typeid) {
                        return Err(undetermined("anycompatiblemultirange"));
                    }
                    if anycompatible_range_typelem != anycompatible_typeid {
                        return Err(mismatch(format!(
                            "anycompatiblemultirange type {} does not match anycompatible type {}",
                            self.format_type_be(anycompatible_multirange_typeid)?,
                            self.format_type_be(anycompatible_typeid)?
                        )));
                    }
                }
                if have_anycompatible_nonarray && self.type_is_array_domain(anycompatible_typeid) {
                    return Err(mismatch(format!(
                        "type matched to anycompatiblenonarray is an array type: {}",
                        self.format_type_be(anycompatible_typeid)?
                    )));
                }
            } else {
                // Only untyped arguments: use text, as select_common_type does.
                anycompatible_typeid = TEXTOID;
                anycompatible_array_typeid = TEXTARRAYOID;
                if have_anycompatible_range {
                    return Err(undetermined("anycompatiblerange"));
                }
                if have_anycompatible_multirange {
                    return Err(undetermined("anycompatiblemultirange"));
                }
            }

            for decl_type in declared_arg_types.iter_mut() {
                *decl_type = match *decl_type {
                    ANYCOMPATIBLEOID | ANYCOMPATIBLENONARRAYOID => anycompatible_typeid,
                    ANYCOMPATIBLEARRAYOID => anycompatible_array_typeid,
                    ANYCOMPATIBLERANGEOID => anycompatible_range_typeid,
                    ANYCOMPATIBLEMULTIRANGEOID => anycompatible_multirange_typeid,
                    other => other,
                };
            }
        }

        if have_poly_unknowns {
            for (decl_type, &actual_type) in declared_arg_types.iter_mut().zip(actual_arg_types) {
                if actual_type != UNKNOWNOID {
                    continue;
                }
                match *decl_type {
                    ANYELEMENTOID | ANYNONARRAYOID | ANYENUMOID => *decl_type = elem_typeid,
                    ANYARRAYOID => {
                        if !oid_is_valid(array_typeid) {
                            array_typeid = self.get_array_type(elem_typeid);
                            if !oid_is_valid(array_typeid) {
                                return Err(self.no_array_type(elem_typeid)?);
                            }
                        }
                        *decl_type = array_typeid;
                    }
                    ANYRANGEOID => {
                        if !oid_is_valid(range_typeid) {
                            return Err(undetermined("anyrange"));
                        }
                        *decl_type = range_typeid;
                    }
                    ANYMULTIRANGEOID => {
                        if !oid_is_valid(multirange_typeid) {
                            return Err(undetermined("anymultirange"));
                        }
                        *decl_type = multirange_typeid;
                    }
                    _ => {}
                }
            }
        }

        match rettype {
            ANYELEMENTOID | ANYNONARRAYOID | ANYENUMOID => Ok(elem_typeid),
            ANYARRAYOID => {
                if !oid_is_valid(array_typeid) {
                    array_typeid = self.get_array_type(elem_typeid);
                    if !oid_is_valid(array_typeid) {
                        return Err(self.no_array_type(elem_typeid)?);
                    }
                }
                Ok(array_typeid)
            }
            ANYRANGEOID => {
                if !oid_is_valid(range_typeid) {
                    return Err(undetermined("anyrange"));
                }
                Ok(range_typeid)
            }
            ANYMULTIRANGEOID => {
                if !oid_is_valid(multirange_typeid) {
                    return Err(undetermined("anymultirange"));
                }
                Ok(multirange_typeid)
            }
            ANYCOMPATIBLEOID | ANYCOMPATIBLENONARRAYOID => {
                if !oid_is_valid(anycompatible_typeid) {
                    return Err(mismatch(
                        "could not identify anycompatible type".to_string(),
                    ));
                }
                Ok(anycompatible_typeid)
            }
            ANYCOMPATIBLEARRAYOID => {
                if !oid_is_valid(anycompatible_array_typeid) {
                    return Err(mismatch(
                        "could not identify anycompatiblearray type".to_string(),
                    ));
                }
                Ok(anycompatible_array_typeid)
            }
            ANYCOMPATIBLERANGEOID => {
                if !oid_is_valid(anycompatible_range_typeid) {
                    return Err(mismatch(
                        "could not identify anycompatiblerange type".to_string(),
                    ));
                }
                Ok(anycompatible_range_typeid)
            }
            ANYCOMPATIBLEMULTIRANGEOID => {
                if !oid_is_valid(anycompatible_multirange_typeid) {
                    return Err(mismatch(
                        "could not identify anycompatiblemultirange type".to_string(),
                    ));
                }
                Ok(anycompatible_multirange_typeid)
            }
            _ => Ok(rettype),
        }
    }

    /// Port of `TypeCategory`.
    pub(super) fn type_category(&self, typid: Oid) -> Result<char> {
        let (typcategory, _) = self.get_type_category_preferred(typid)?;
        assert_ne!(
            typcategory, TYPCATEGORY_INVALID,
            "pg_type gives each type a category"
        );
        Ok(typcategory)
    }

    /// Port of `IsPreferredType`.
    pub(super) fn is_preferred_type(&self, category: char, typid: Oid) -> Result<bool> {
        let (typcategory, typispreferred) = self.get_type_category_preferred(typid)?;
        Ok((category == typcategory || category == TYPCATEGORY_INVALID) && typispreferred)
    }

    /// Port of `IsBinaryCoercible`: true when no conversion runs. Example: varchar to text.
    pub(super) fn is_binary_coercible(&self, srctype: Oid, targettype: Oid) -> Result<bool> {
        Ok(self.is_binary_coercible_with_cast(srctype, targettype)?.0)
    }

    /// Port of `IsBinaryCoercibleWithCast`. Also returns the pg_cast row's oid, or 0.
    fn is_binary_coercible_with_cast(&self, srctype: Oid, targettype: Oid) -> Result<(bool, Oid)> {
        if srctype == targettype {
            return Ok((true, INVALID_OID));
        }
        if matches!(targettype, ANYOID | ANYELEMENTOID | ANYCOMPATIBLEOID) {
            return Ok((true, INVALID_OID));
        }
        let srctype = if oid_is_valid(srctype) {
            self.get_base_type(srctype)?
        } else {
            srctype
        };
        if srctype == targettype {
            return Ok((true, INVALID_OID));
        }
        let accepted = match targettype {
            ANYARRAYOID | ANYCOMPATIBLEARRAYOID => self.type_is_array(srctype),
            ANYNONARRAYOID | ANYCOMPATIBLENONARRAYOID => !self.type_is_array(srctype),
            ANYENUMOID => self.type_is_enum(srctype),
            ANYRANGEOID | ANYCOMPATIBLERANGEOID => self.type_is_range(srctype),
            ANYMULTIRANGEOID | ANYCOMPATIBLEMULTIRANGEOID => self.type_is_multirange(srctype),
            RECORDOID => self.is_complex(srctype)?,
            RECORDARRAYOID => self.is_complex_array(srctype)?,
            _ => false,
        };
        if accepted {
            return Ok((true, INVALID_OID));
        }
        Ok(match self.catalog.cast(srctype, targettype) {
            Some(cast_form) if cast_form.castmethod == 'b' && cast_form.castcontext == 'i' => {
                (true, cast_form.oid)
            }
            _ => (false, INVALID_OID),
        })
    }

    /// Port of `find_coercion_pathway`: returns how to convert the source type to the target.
    pub(super) fn find_coercion_pathway(
        &self,
        target_type_id: Oid,
        source_type_id: Oid,
        ccontext: CoercionContext,
    ) -> Result<CoercionPath> {
        let source_type_id = if oid_is_valid(source_type_id) {
            self.get_base_type(source_type_id)?
        } else {
            source_type_id
        };
        let target_type_id = if oid_is_valid(target_type_id) {
            self.get_base_type(target_type_id)?
        } else {
            target_type_id
        };
        if source_type_id == target_type_id {
            return Ok(CoercionPath::RelabelType);
        }

        let mut result = CoercionPath::None;
        if let Some(cast_form) = self.catalog.cast(source_type_id, target_type_id) {
            let castcontext = match cast_form.castcontext {
                'i' => CoercionContext::Implicit,
                'a' => CoercionContext::Assignment,
                'e' => CoercionContext::Explicit,
                other => unreachable!("pg_cast has no castcontext {other}"),
            };
            if ccontext >= castcontext {
                result = match cast_form.castmethod {
                    'f' => CoercionPath::Func(cast_form.castfunc),
                    'i' => CoercionPath::CoerceViaIo,
                    'b' => CoercionPath::RelabelType,
                    other => unreachable!("pg_cast has no castmethod {other}"),
                };
            }
        } else {
            // No pg_cast row: an array converts when its elements do. int2vector and oidvector
            // have fixed bounds that an array conversion would break.
            if target_type_id != OIDVECTOROID && target_type_id != INT2VECTOROID {
                let target_elem = self.get_element_type(target_type_id);
                let source_elem = self.get_element_type(source_type_id);
                if oid_is_valid(target_elem)
                    && oid_is_valid(source_elem)
                    && self.find_coercion_pathway(target_elem, source_elem, ccontext)?
                        != CoercionPath::None
                {
                    result = CoercionPath::ArrayCoerce;
                }
            }
            // Any type converts to a string type on assignment, and back with an explicit cast.
            if result == CoercionPath::None
                && ((ccontext >= CoercionContext::Assignment
                    && self.type_category(target_type_id)? == TYPCATEGORY_STRING)
                    || (ccontext >= CoercionContext::Explicit
                        && self.type_category(source_type_id)? == TYPCATEGORY_STRING))
            {
                result = CoercionPath::CoerceViaIo;
            }
        }
        Ok(result)
    }

    /// Port of `find_typmod_coercion_function`: the cast of the type to itself.
    fn find_typmod_coercion_function(&self, type_id: Oid) -> Result<CoercionPath> {
        let type_form = self.type_row(type_id)?;
        // An array applies its element type's function to each element.
        let (type_id, is_array) = if crate::functions::lsyscache::is_true_array_type(&type_form) {
            (type_form.typelem, true)
        } else {
            (type_id, false)
        };
        let func_id = self
            .catalog
            .cast(type_id, type_id)
            .map_or(INVALID_OID, |cast_form| cast_form.castfunc);
        Ok(if !oid_is_valid(func_id) {
            CoercionPath::None
        } else if is_array {
            CoercionPath::ArrayCoerce
        } else {
            CoercionPath::Func(func_id)
        })
    }

    /// Port of `is_complex_array`.
    fn is_complex_array(&self, typid: Oid) -> Result<bool> {
        let elemtype = self.get_element_type(typid);
        Ok(oid_is_valid(elemtype) && self.is_complex(elemtype)?)
    }
}

/// Port of `hide_coercion_node`: marks `node` as implicit, so ruleutils.c shows only the
/// outer cast.
fn hide_coercion_node(node: &mut Expr) {
    let format = match node {
        Expr::Typed(typed_node) => match &mut **typed_node {
            Typed::Func { format, .. }
            | Typed::Relabel { format, .. }
            | Typed::CoerceViaIo { format, .. }
            | Typed::ArrayCoerce { format, .. }
            | Typed::CoerceToDomain { format, .. }
            | Typed::Row { format, .. } => format,
            other => unreachable!("a conversion node is hidden, not {other:?}"),
        },
        other => unreachable!("a conversion node is hidden, not {other:?}"),
    };
    *format = CoercionForm::ImplicitCast;
}
