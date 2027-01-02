// Translated from PostgreSQL 18.4, src/backend/parser/parse_node.c and
// src/backend/utils/adt/arraysubs.c. See licenses/postgres-license.md.

//! Port of `transformContainerSubscripts` and the subscript handlers' transform methods.

use turso_ast::{CoercionForm, CollationId, Expr, SubscriptIndex, TypeId, Typed};
use turso_pg_parser::errcodes;

use crate::functions::arrayutils::MAXDIM;
use crate::functions::error::Report;
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_base_type_and_typmod, F_ARRAY_SUBSCRIPT_HANDLER,
    INT2VECTOROID, INT4OID, OIDVECTOROID,
};
use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::nodes::{dialect_type, make_int4_const, typed};
use crate::typing::oids::*;
use crate::typing::typer::ParseState;
use turso_core::{LimboError, Result};

impl ParseState<'_> {
    /// The last part of `transformContainerSubscripts`, for a container that is not an assignment
    /// target. [Self::coerce_subscript_operand] already checked the container and cast the
    /// subscripts.
    pub(super) fn transform_container_subscripts(
        &self,
        container: Expr,
        indices: Vec<SubscriptIndex>,
    ) -> Result<Expr> {
        let (container_type, container_typmod, element_type) =
            self.subscripted_container(&container)?;
        let (upper, lower, result_type) =
            array_subscript_transform(indices, container_type, element_type)?;
        // array_subscript_handler returns no type for a type with no typelem.
        if !oid_is_valid(result_type) {
            return Err(cannot_subscript(&format_type_be(self, container_type)?));
        }
        Ok(typed(Typed::SubscriptingRef {
            container,
            container_type: TypeId(container_type),
            element: TypeId(element_type),
            // An element and a slice both keep the container's typmod.
            result: dialect_type(result_type, container_typmod),
            collation: CollationId::NONE,
            upper,
            lower,
        }))
    }

    /// Checks the last of `operands`, as `transformContainerSubscripts` does. The first operand is
    /// the container: an array, or a type with subscripts such as `point`. The others are
    /// subscripts, which are cast to int4. Example: `(ARRAY[10, 20, 30])[1.6]` rounds to 2 and
    /// returns 20.
    pub(super) fn coerce_subscript_operand(&mut self, operands: &mut [Expr]) -> Result<()> {
        let [_container, .., subscript] = operands else {
            return self.subscripted_container(&operands[0]).map(|_| ());
        };
        let subscript_type = self.expr_type(subscript)?;
        *subscript = self
            .coerce_to_target_type(
                std::mem::take(subscript),
                subscript_type,
                INT4OID,
                -1,
                CoercionContext::Assignment,
                CoercionForm::ImplicitCast,
            )?
            .ok_or_else(|| {
                Report::new(
                    errcodes::ERRCODE_DATATYPE_MISMATCH,
                    "array subscript must have type integer",
                )
            })?;
        Ok(())
    }

    /// Returns the type, the typmod and the element type of `container`. Fails if Turso has no
    /// subscripts for that type.
    fn subscripted_container(&self, container: &Expr) -> Result<(Oid, i32, Oid)> {
        let mut container_typmod = self.expr_typmod(container)?;
        let container_type =
            self.transform_container_type(self.expr_type(container)?, &mut container_typmod)?;
        let row = existing_type_row(self, container_type)?;
        match row.typsubscript {
            F_ARRAY_SUBSCRIPT_HANDLER | F_RAW_ARRAY_SUBSCRIPT_HANDLER => {
                Ok((container_type, container_typmod, row.typelem))
            }
            handler if !oid_is_valid(handler) => {
                Err(cannot_subscript(&format_type_be(self, container_type)?))
            }
            // FIXME(pg-subscript): port jsonb_subscript_transform, which makes each subscript int4
            // or text, and jsonb_get_element, which reads the value.
            F_JSONB_SUBSCRIPT_HANDLER => {
                Err(Report::unsupported("subscripts of jsonb are not supported").into())
            }
            // FIXME(pg-subscript): PostgreSQL calls the C function in `typsubscript` of the type.
            // Core cannot call a C function. A port of that function would replace this error.
            _ => Err(Report::unsupported(format!(
                "subscripts of type {} are not supported",
                format_type_be(self, container_type)?
            ))
            .into()),
        }
    }

    /// Port of `transformContainerType`.
    fn transform_container_type(&self, container_type: Oid, typmod: &mut i32) -> Result<Oid> {
        let base;
        (base, *typmod) = get_base_type_and_typmod(self, container_type, *typmod)?;
        // Read int2vector and oidvector as int2[] and oid[], because a slice can break the
        // vector rules.
        Ok(match base {
            INT2VECTOROID => INT2ARRAYOID,
            OIDVECTOROID => OIDARRAYOID,
            other => other,
        })
    }
}

/// Port of `array_subscript_transform`. Returns the upper bounds, the lower bounds (empty if there
/// is no slice), and the result type. The subscripts are already int4.
fn array_subscript_transform(
    indices: Vec<SubscriptIndex>,
    container_type: Oid,
    element_type: Oid,
) -> Result<(Bounds, Bounds, Oid)> {
    let is_slice = indices.iter().any(|index| index.slice);
    let mut upper_indexpr = Vec::with_capacity(indices.len());
    let mut lower_indexpr = Vec::new();
    for index in indices {
        if is_slice {
            let lower = match index.lower {
                Some(lower) => Some(lower),
                // If one subscript is a slice, `[2]` means `[1:2]`. Example: `a[2][1:2]` is
                // `a[1:2][1:2]`.
                None if !index.slice => Some(make_int4_const(1)),
                None => None,
            };
            lower_indexpr.push(lower);
        } else {
            assert!(
                index.lower.is_none() && !index.slice,
                "a list with no slice has no lower bound"
            );
        }
        let upper = match index.upper {
            Some(upper) => Some(upper),
            None => {
                assert!(
                    is_slice && index.slice,
                    "only a slice omits its upper bound"
                );
                None
            }
        };
        upper_indexpr.push(upper);
    }
    if upper_indexpr.len() > MAXDIM {
        return Err(Report::new(
            errcodes::ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!(
                "number of array dimensions ({}) exceeds the maximum allowed ({MAXDIM})",
                upper_indexpr.len()
            ),
        )
        .into());
    }
    let result_type = if is_slice {
        container_type
    } else {
        element_type
    };
    Ok((upper_indexpr, lower_indexpr, result_type))
}

/// One bound per subscript. None for a bound that a slice leaves out.
type Bounds = Vec<Option<Expr>>;

fn cannot_subscript(type_name: &str) -> LimboError {
    Report::new(
        errcodes::ERRCODE_DATATYPE_MISMATCH,
        format!("cannot subscript type {type_name} because it does not support subscripting"),
    )
    .into()
}
