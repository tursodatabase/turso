// Translated from PostgreSQL 18.4, src/backend/parser/parse_node.c and
// src/backend/utils/adt/arraysubs.c. See licenses/postgres-license.md.

//! Port of `transformContainerSubscripts` and the subscript handlers' transform methods.

use turso_ast::{CoercionForm, CollationId, Expr, SubscriptIndex, TypeId, Typed};
use turso_pg_catalog::errcodes;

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
    /// Port of `transformContainerSubscripts` when the container is not an assignment target.
    pub(super) fn transform_container_subscripts(
        &mut self,
        container: Expr,
        indices: Vec<SubscriptIndex>,
    ) -> Result<Expr> {
        let mut container_typmod = self.expr_typmod(&container)?;
        let container_type =
            self.transform_container_type(self.expr_type(&container)?, &mut container_typmod)?;

        let row = existing_type_row(self, container_type)?;
        let handler = row.typsubscript;
        let element_type = row.typelem;
        if !oid_is_valid(handler) {
            return Err(cannot_subscript(&format_type_be(self, container_type)?));
        }
        let is_slice = indices.iter().any(|index| index.slice);
        let (upper, lower, result_type) = match handler {
            F_ARRAY_SUBSCRIPT_HANDLER | F_RAW_ARRAY_SUBSCRIPT_HANDLER => {
                self.array_subscript_transform(indices, is_slice, container_type, element_type)?
            }
            // FIXME(pg-subscript): jsonb_subscript_transform makes each subscript int4 or text,
            // and the fetch calls jsonb_get_element. A port of both replaces this refusal.
            F_JSONB_SUBSCRIPT_HANDLER => {
                return Err(Report::unsupported("subscripts of jsonb are not supported").into())
            }
            // FIXME(pg-subscript): PostgreSQL calls the type's typsubscript handler to type the
            // subscripts. Core cannot call a C handler. A port of the handler replaces this.
            _ => {
                return Err(Report::unsupported(format!(
                    "subscripts of type {} are not supported",
                    format_type_be(self, container_type)?
                ))
                .into())
            }
        };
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

    /// Port of `array_subscript_transform`. Returns the upper bounds, the lower bounds
    /// (none for an element), and the result type.
    fn array_subscript_transform(
        &mut self,
        indices: Vec<SubscriptIndex>,
        is_slice: bool,
        container_type: Oid,
        element_type: Oid,
    ) -> Result<(Bounds, Bounds, Oid)> {
        let mut upper_indexpr = Vec::with_capacity(indices.len());
        let mut lower_indexpr = Vec::new();
        for index in indices {
            if is_slice {
                let lower = match index.lower {
                    Some(lower) => Some(self.coerce_subscript(lower)?),
                    // In a list with a slice, a single subscript means the slice from 1 to it:
                    // `a[2][1:2]` reads as `a[1:2][1:2]`.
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
                Some(upper) => Some(self.coerce_subscript(upper)?),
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

    /// Casts an array subscript to int4 with an assignment cast.
    /// Example: `(ARRAY[10, 20, 30])[1.6]` rounds to 2 and returns 20.
    fn coerce_subscript(&mut self, subscript: Expr) -> Result<Expr> {
        let subscript_type = self.expr_type(&subscript)?;
        self.coerce_to_target_type(
            subscript,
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
            .into()
        })
    }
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
