// Translated from PostgreSQL 18.4, src/backend/utils/adt/ruleutils.c and
// src/backend/catalog/namespace.c. See licenses/postgres-license.md.

//! The names that PostgreSQL's expression printer (ruleutils.c) writes for functions,
//! operators and collations: bare when the search path finds the same row, else qualified.

use turso_pg_catalog::PG_CATALOG_NAMESPACE;

use crate::functions::error::Report;
use crate::functions::lsyscache::{get_base_element_type, quote_qualified_identifier, ANYOID};
use crate::functions::quote::quote_identifier;
use crate::typing::catalog::Oid;
use crate::typing::func::FuncDetailCode;
use crate::typing::namespace::{lookup_collation, QualifiedName};
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

impl TyperState {
    /// Port of `generate_function_name` for a call without named arguments.
    /// - `has_variadic`: the call wrote VARIADIC.
    pub(crate) fn generate_function_name(
        &self,
        funcid: Oid,
        argtypes: &[Oid],
        has_variadic: bool,
    ) -> Result<(String, bool)> {
        let procform = self.proc_row(funcid)?;
        let proname = &procform.proname;
        // VARIADIC "any" arguments are not put in an array, so they do not count.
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

    /// Port of `generate_operator_name`. `arg1` is 0 for a prefix operator.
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
            other => unreachable!("a call of a prefix or infix operator, not oprkind {other}"),
        };
        if found.is_some_and(|row| row.oid == operid) {
            return Ok(operform.oprname.into_owned());
        }
        let nspname = self.namespace_name(operform.oprnamespace)?;
        // FIXME(pg-guc): PostgreSQL quotes every name when `quote_all_identifiers` is on. The
        // typer has no settings, so it quotes as if the setting is off.
        Ok(format!(
            "OPERATOR({}.{})",
            quote_identifier(&nspname, false),
            operform.oprname
        ))
    }

    /// Port of `generate_collation_name`.
    pub(crate) fn generate_collation_name(&self, collid: Oid) -> Result<String> {
        let collform = self.catalog.collation_by_oid(collid).ok_or_else(|| {
            Report::internal(format!("cache lookup failed for collation {collid}"))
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

    /// Port of `CollationIsVisible`.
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

    /// Port of `get_namespace_name_or_temp`.
    fn namespace_name(&self, namespace: Oid) -> Result<String> {
        self.catalog
            .namespace_name(namespace)
            .map(|name| name.into_owned())
            .ok_or_else(|| {
                Report::internal(format!("cache lookup failed for namespace {namespace}")).into()
            })
    }

    /// `get_typcollation`.
    pub(crate) fn type_collation(&self, typid: Oid) -> Oid {
        self.get_typcollation(typid)
    }

    /// `get_base_element_type`.
    pub(crate) fn base_element_type(&self, typid: Oid) -> Result<Oid> {
        get_base_element_type(self, typid)
    }

    /// Returns the name and schema oid of the function `funcid`.
    pub(crate) fn function_name(&self, funcid: Oid) -> Result<(String, Oid)> {
        let row = self.proc_row(funcid)?;
        Ok((row.proname.into_owned(), row.pronamespace))
    }
}
