//! The checks of the declared types of a function that PostgreSQL makes when
//! it creates the function (catalog/pg_proc.c).

use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::error::{Error, Result};
use crate::typing::oids::*;
use crate::typing::typer::Typer;

impl Typer {
    /// The checks of ProcedureCreate on the result type `return_type` and
    /// the parameter types `argument_types` of a new function. PostgreSQL
    /// makes them before it looks for a function with the same name.
    pub(crate) fn check_procedure_signature(
        &self,
        return_type: Oid,
        argument_types: &[Oid],
    ) -> Result<()> {
        if let Some(detail) = self.check_valid_polymorphic_signature(return_type, argument_types)? {
            return Err(Error::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                "cannot determine result data type",
            )
            .with_detail(detail));
        }
        // check_valid_internal_signature
        if return_type == INTERNALOID && !argument_types.contains(&INTERNALOID) {
            return Err(Error::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                "unsafe use of pseudo-type \"internal\"",
            )
            .with_detail(
                "A result of type internal requires at least one input of type internal.",
            ));
        }
        Ok(())
    }

    /// The checks of fmgr_sql_validator on the types of a new SQL function,
    /// which come after ProcedureCreate stored the function. Returns whether
    /// a parameter has a polymorphic type: PostgreSQL then does not analyze
    /// the body when it creates the function, because the types of the
    /// expressions in it are not known.
    pub(crate) fn check_sql_function_types(
        &self,
        return_type: Oid,
        argument_types: &[Oid],
    ) -> Result<bool> {
        if self.get_typtype(return_type) == TYPTYPE_PSEUDO
            && return_type != RECORDOID
            && return_type != VOIDOID
            && !is_polymorphic_type(return_type)
        {
            return Err(Error::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                format!(
                    "SQL functions cannot return type {}",
                    self.format_type_be(return_type)?
                ),
            ));
        }
        let mut has_polymorphic_argument = false;
        for &argument_type in argument_types {
            if self.get_typtype(argument_type) == TYPTYPE_PSEUDO {
                if !is_polymorphic_type(argument_type) {
                    return Err(Error::new(
                        errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                        format!(
                            "SQL functions cannot have arguments of type {}",
                            self.format_type_be(argument_type)?
                        ),
                    ));
                }
                has_polymorphic_argument = true;
            }
        }
        Ok(has_polymorphic_argument)
    }

    /// `check_valid_polymorphic_signature` of parse_coerce.c: the detail of
    /// the error when the parameters do not decide the polymorphic result
    /// type.
    fn check_valid_polymorphic_signature(
        &self,
        return_type: Oid,
        argument_types: &[Oid],
    ) -> Result<Option<String>> {
        let (found, inputs) = if matches!(return_type, ANYRANGEOID | ANYMULTIRANGEOID) {
            (
                argument_types
                    .iter()
                    .any(|&ty| matches!(ty, ANYRANGEOID | ANYMULTIRANGEOID)),
                "anyrange or anymultirange",
            )
        } else if matches!(
            return_type,
            ANYCOMPATIBLERANGEOID | ANYCOMPATIBLEMULTIRANGEOID
        ) {
            (
                argument_types
                    .iter()
                    .any(|&ty| matches!(ty, ANYCOMPATIBLERANGEOID | ANYCOMPATIBLEMULTIRANGEOID)),
                "anycompatiblerange or anycompatiblemultirange",
            )
        } else if is_polymorphic_type_family1(return_type) {
            (
                argument_types
                    .iter()
                    .any(|&ty| is_polymorphic_type_family1(ty)),
                "anyelement, anyarray, anynonarray, anyenum, anyrange, or anymultirange",
            )
        } else if is_polymorphic_type_family2(return_type) {
            (
                argument_types
                    .iter()
                    .any(|&ty| is_polymorphic_type_family2(ty)),
                "anycompatible, anycompatiblearray, anycompatiblenonarray, anycompatiblerange, \
                 or anycompatiblemultirange",
            )
        } else {
            return Ok(None);
        };
        if found {
            return Ok(None);
        }
        Ok(Some(format!(
            "A result of type {} requires at least one input of type {inputs}.",
            self.format_type_be(return_type)?
        )))
    }
}
