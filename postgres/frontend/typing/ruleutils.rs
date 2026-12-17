// Translated from PostgreSQL 18.4, src/backend/utils/adt/ruleutils.c and
// src/backend/catalog/namespace.c. See licenses/postgres-license.md.

//! The names that PostgreSQL's printer of expressions (ruleutils.c) writes
//! for a function, an operator and a collation: bare when the search path
//! finds the same catalog row by the bare name, else with the schema.

use crate::typing::catalog::Oid;
use crate::typing::error::{Error, Result};
use crate::typing::func::FuncDetailCode;
use crate::typing::lsyscache::quote_identifier;
use crate::typing::namespace::{lookup_collation, QualifiedName};
use crate::typing::oids::*;
use crate::typing::typer::Typer;

impl Typer {
    /// `generate_function_name` for a call without named arguments: the
    /// name of the function `funcid` for a call with arguments of the types
    /// `argtypes`, and `use_variadic`, whether the printer writes VARIADIC
    /// before the last argument. `has_variadic` is funcvariadic of the call:
    /// the call wrote VARIADIC.
    pub(crate) fn generate_function_name(
        &self,
        funcid: Oid,
        argtypes: &[Oid],
        has_variadic: bool,
    ) -> Result<(String, bool)> {
        let procform = self.proc_row(funcid)?;
        let proname = &procform.proname;
        // "any" variadics are not treated as variadics for listing: their
        // arguments are not put in an array.
        let use_variadic = if oid_is_valid(procform.provariadic) && procform.provariadic != ANYOID {
            true
        } else {
            has_variadic
        };
        let detail = self.func_get_detail(
            QualifiedName::unqualified(proname),
            None,
            argtypes,
            !use_variadic,
            true,
            false,
        )?;
        let found = matches!(
            detail.code,
            FuncDetailCode::Normal | FuncDetailCode::Aggregate | FuncDetailCode::WindowFunc
        ) && detail.funcid == funcid;
        let nspname = if found {
            None
        } else {
            Some(self.namespace_name(procform.pronamespace)?)
        };
        Ok((
            quote_qualified_identifier(nspname.as_deref(), proname),
            use_variadic,
        ))
    }

    /// `generate_operator_name`: the name of the operator `operid` for
    /// operands of the types `arg1` and `arg2`. `arg1` is 0 for a prefix
    /// operator.
    pub(crate) fn generate_operator_name(
        &self,
        operid: Oid,
        arg1: Oid,
        arg2: Oid,
    ) -> Result<String> {
        let operform = self.operator_row(operid)?;
        let oprname = QualifiedName::unqualified(&operform.oprname);
        let found = match operform.oprkind {
            'b' => self.oper(oprname, arg1, arg2, true)?,
            'l' => self.left_oper(oprname, arg2, true)?,
            other => {
                return Err(Error::internal(format!(
                    "unrecognized oprkind: {}",
                    u32::from(other)
                )))
            }
        };
        if found.is_some_and(|row| row.oid == operid) {
            return Ok(operform.oprname.into_owned());
        }
        let nspname = self.namespace_name(operform.oprnamespace)?;
        Ok(format!(
            "OPERATOR({}.{})",
            quote_identifier(&nspname),
            operform.oprname
        ))
    }

    /// `generate_collation_name`: the name of the collation `collid`, with
    /// its schema when `CollationIsVisible` is false.
    pub(crate) fn generate_collation_name(&self, collid: Oid) -> Result<String> {
        let collform = self.catalog.collation_by_oid(collid).ok_or_else(|| {
            Error::internal(format!("cache lookup failed for collation {collid}"))
        })?;
        let nspname =
            if self.collation_is_visible(collid, &collform.collname, collform.collnamespace) {
                None
            } else {
                Some(self.namespace_name(collform.collnamespace)?)
            };
        Ok(quote_qualified_identifier(
            nspname.as_deref(),
            &collform.collname,
        ))
    }

    /// `CollationIsVisible`: whether the bare name of the collation finds
    /// it (`CollationGetCollid`).
    fn collation_is_visible(&self, collid: Oid, collname: &str, collnamespace: Oid) -> bool {
        if collnamespace != PG_CATALOG_NAMESPACE && !self.path.schemas().contains(&collnamespace) {
            return false;
        }
        self.path
            .schemas()
            .iter()
            .map(|namespace| lookup_collation(&*self.catalog, collname, *namespace))
            .find(|found| oid_is_valid(*found))
            == Some(collid)
    }

    /// `get_namespace_name_or_temp`, for a schema that a catalog row names.
    fn namespace_name(&self, namespace: Oid) -> Result<String> {
        self.catalog
            .namespace_name(namespace)
            .map(|name| name.into_owned())
            .ok_or_else(|| {
                Error::internal(format!("cache lookup failed for namespace {namespace}"))
            })
    }

    /// `get_typcollation`, for the printer of a constant.
    pub(crate) fn type_collation(&self, typid: Oid) -> Oid {
        self.get_typcollation(typid)
    }

    /// `get_base_element_type`, for the printer of `x op ANY (array)`.
    pub(crate) fn base_element_type(&self, typid: Oid) -> Oid {
        self.get_base_element_type(typid)
    }

    /// The name and the schema of the function `funcid` (pg_proc.proname
    /// and pronamespace).
    pub(crate) fn function_name(&self, funcid: Oid) -> Result<(String, Oid)> {
        let row = self.proc_row(funcid)?;
        Ok((row.proname.into_owned(), row.pronamespace))
    }
}

/// `quote_qualified_identifier`.
fn quote_qualified_identifier(qualifier: Option<&str>, ident: &str) -> String {
    match qualifier {
        Some(qualifier) => format!(
            "{}.{}",
            quote_identifier(qualifier),
            quote_identifier(ident)
        ),
        None => quote_identifier(ident),
    }
}
