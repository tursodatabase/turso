// Translated from PostgreSQL 18.4, src/backend/parser/parse_node.c and
// src/backend/utils/adt/arraysubs.c. See licenses/postgres-license.md.

//! The typing of a list of subscripts: `transformContainerSubscripts` and
//! the transform method of the subscript handler of the container type.

use turso_ast::{CoercionForm, CollationId, Expr, SubscriptIndex, TypeId, Typed};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::error::{Error, Result};
use crate::typing::nodes::{dialect_type, make_int4_const, typed};
use crate::typing::oids::*;
use crate::typing::typer::Parse;

impl Parse<'_> {
    /// `transformContainerSubscripts` for a container that is not the target
    /// of an assignment. `container` and the subscripts are typed.
    pub(super) fn transform_container_subscripts(
        &mut self,
        container: Expr,
        indices: Vec<SubscriptIndex>,
    ) -> Result<Expr> {
        let mut container_typmod = self.expr_typmod(&container)?;
        let container_type =
            self.transform_container_type(self.expr_type(&container)?, &mut container_typmod)?;

        // getSubscriptingRoutines: the handler of the type, and its typelem.
        let row = self.type_row(container_type)?;
        let handler = row.typsubscript;
        let element_type = row.typelem;
        if !oid_is_valid(handler) {
            return Err(cannot_subscript(&self.format_type_be(container_type)?));
        }
        let is_slice = indices.iter().any(|index| index.slice);
        let (upper, lower, result_type) = match handler {
            F_ARRAY_SUBSCRIPT_HANDLER | F_RAW_ARRAY_SUBSCRIPT_HANDLER => {
                self.array_subscript_transform(indices, is_slice, container_type, element_type)?
            }
            // FIXME(pg-subscript): jsonb_subscript_transform coerces each
            // subscript to int4 or text, and the fetch runs
            // jsonb_get_element. No test of the corpus reads a jsonb
            // subscript yet, so it is not built.
            F_JSONB_SUBSCRIPT_HANDLER => {
                return Err(Error::unsupported("subscripts of jsonb are not supported"))
            }
            // FIXME(pg-subscript): a user-defined subscript handler (CREATE
            // TYPE ... SUBSCRIPT) has a transform method of its own, which
            // the typer cannot run.
            _ => {
                return Err(Error::unsupported(format!(
                    "subscripts of type {} are not supported",
                    self.format_type_be(container_type)?
                )))
            }
        };
        // The check of transformContainerSubscripts against a handler that
        // gives no type: array_subscript_handler on a type with no typelem.
        if !oid_is_valid(result_type) {
            return Err(cannot_subscript(&self.format_type_be(container_type)?));
        }
        Ok(typed(Typed::SubscriptingRef {
            container,
            container_type: TypeId(container_type),
            element: TypeId(element_type),
            // The type modifier is the one of the container for an element
            // and for a slice (array_subscript_transform).
            result: dialect_type(result_type, container_typmod),
            // assign_expr_collations sets it.
            collation: CollationId::NONE,
            upper,
            lower,
        }))
    }

    /// `transformContainerType`: the type that the subscripts read.
    fn transform_container_type(&self, container_type: Oid, typmod: &mut i32) -> Result<Oid> {
        // A domain is subscripted as its base type.
        let base = self.get_base_type_and_typmod(container_type, typmod)?;
        // int2vector and oidvector are read as int2[] and oid[], so that a
        // slice, which can break the rules of the vector types, has the more
        // general type.
        Ok(match base {
            INT2VECTOROID => INT2ARRAYOID,
            OIDVECTOROID => OIDARRAYOID,
            other => other,
        })
    }

    /// `array_subscript_transform`: each subscript becomes an int4, and a
    /// slice gets its lower bounds. Returns the upper bounds, the lower
    /// bounds (none for an element), and the type of the result.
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
                    // A subscript in a list with a slice is the slice from 1
                    // to it.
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
            return Err(Error::new(
                errcodes::ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                format!(
                    "number of array dimensions ({}) exceeds the maximum allowed ({MAXDIM})",
                    upper_indexpr.len()
                ),
            ));
        }
        // A slice has the type of the array, and an element the type of the
        // elements.
        let result_type = if is_slice {
            container_type
        } else {
            element_type
        };
        Ok((upper_indexpr, lower_indexpr, result_type))
    }

    /// A subscript of an array, converted to int4 with an assignment cast.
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
            Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                "array subscript must have type integer",
            )
        })
    }
}

/// One bound for each subscript; None for a bound that a slice omits.
type Bounds = Vec<Option<Expr>>;

/// The error for a container type that has no subscripts.
fn cannot_subscript(type_name: &str) -> Error {
    Error::new(
        errcodes::ERRCODE_DATATYPE_MISMATCH,
        format!("cannot subscript type {type_name} because it does not support subscripting"),
    )
}
