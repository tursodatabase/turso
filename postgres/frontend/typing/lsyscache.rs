// Translated from PostgreSQL 18.4, src/backend/utils/cache/lsyscache.c and src/backend/parser/parse_type.c. See licenses/postgres-license.md.

//! Port of the lookup helpers of lsyscache.c that [crate::functions::lsyscache] does not have.

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_extended, get_array_type, get_base_element_type, get_element_type,
    get_type_io_param, type_or_domain_type_relid, FORMAT_TYPE_TYPEMOD_GIVEN,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{Oid, OperatorRow, ProcRow, TypeRow};
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

impl TyperState {
    /// Returns the pg_type row of `typid`, or fails with "cache lookup failed for type".
    pub(super) fn type_row(&self, typid: Oid) -> Result<TypeRow> {
        self.catalog
            .type_by_oid(typid)
            .ok_or_else(|| Report::internal(format!("cache lookup failed for type {typid}")).into())
    }

    /// Returns the pg_proc row of `funcid`, or fails with "cache lookup failed for function".
    pub(super) fn proc_row(&self, funcid: Oid) -> Result<ProcRow> {
        self.catalog.proc_by_oid(funcid).ok_or_else(|| {
            Report::internal(format!("cache lookup failed for function {funcid}")).into()
        })
    }

    /// Returns the pg_operator row of `opno`, or fails with "cache lookup failed for operator".
    pub(super) fn operator_row(&self, opno: Oid) -> Result<OperatorRow> {
        self.catalog.operator_by_oid(opno).ok_or_else(|| {
            Report::internal(format!("cache lookup failed for operator {opno}")).into()
        })
    }

    /// `get_commutator`: the commutator of the operator `opno`, else 0.
    /// Example: the commutator of `<(integer,bigint)` is `>(bigint,integer)`.
    pub(super) fn get_commutator(&self, opno: Oid) -> Oid {
        self.catalog
            .operator_by_oid(opno)
            .map_or(INVALID_OID, |row| row.oprcom)
    }

    /// `get_type_category_preferred`: pg_type.typcategory and pg_type.typispreferred.
    /// Example: int4 is in category N and is not preferred. float8 is the preferred N type.
    pub(super) fn get_type_category_preferred(&self, typid: Oid) -> Result<(char, bool)> {
        let typtup = self.type_row(typid)?;
        Ok((typtup.typcategory, typtup.typispreferred))
    }

    /// Port of `get_promoted_array_type`: the array type over `typid`, or `typid` if it is one.
    pub(super) fn get_promoted_array_type(&self, typid: Oid) -> Result<Oid> {
        let array_type = get_array_type(self, typid)?;
        if oid_is_valid(array_type) {
            return Ok(array_type);
        }
        if oid_is_valid(get_element_type(self, typid)?) {
            return Ok(typid);
        }
        Ok(INVALID_OID)
    }

    /// `type_is_array_domain` of lsyscache.h.
    pub(super) fn type_is_array_domain(&self, typid: Oid) -> Result<bool> {
        Ok(oid_is_valid(get_base_element_type(self, typid)?))
    }

    /// `get_typcollation`: pg_type.typcollation, or 0.
    pub(super) fn get_typcollation(&self, typid: Oid) -> Oid {
        self.catalog
            .type_by_oid(typid)
            .map_or(INVALID_OID, |row| row.typcollation)
    }

    /// `type_is_collatable`.
    pub(super) fn type_is_collatable(&self, typid: Oid) -> bool {
        oid_is_valid(self.get_typcollation(typid))
    }

    /// `get_range_multirange`: the multirange type of a range type, else 0.
    pub(super) fn get_range_multirange(&self, range_oid: Oid) -> Oid {
        self.catalog
            .range_by_type(range_oid)
            .map_or(INVALID_OID, |row| row.rngmultitypid)
    }

    /// `ISCOMPLEX` of parse_type.h: true for a composite type or a domain over one.
    pub(super) fn is_complex(&self, type_id: Oid) -> Result<bool> {
        Ok(oid_is_valid(type_or_domain_type_relid(self, type_id)?))
    }

    /// `typeInheritsFrom` and `typeIsOfTypedTable`: whether an `input` row is also a `target` row.
    pub(super) fn row_type_is_a(&self, _input: Oid, _target: Oid) -> bool {
        // FIXME(pg-inherits): Turso has no table inheritance and no typed tables, so no row
        // type is another. Lookups in pg_inherits and pg_class.reloftype replace this.
        false
    }

    /// `get_func_retset`.
    pub(super) fn get_func_retset(&self, funcid: Oid) -> Result<bool> {
        Ok(self.proc_row(funcid)?.proretset)
    }

    /// `get_func_variadictype`.
    pub(super) fn get_func_variadictype(&self, funcid: Oid) -> Result<Oid> {
        Ok(self.proc_row(funcid)?.provariadic)
    }

    /// Port of `get_opfamily_member`. 0 when there is none.
    pub(super) fn get_opfamily_member(
        &self,
        opfamily: Oid,
        lefttype: Oid,
        righttype: Oid,
        strategy: i16,
    ) -> Oid {
        self.catalog
            .amop_by_strategy(opfamily, lefttype, righttype, strategy)
            .map_or(INVALID_OID, |row| row.amopopr)
    }

    /// `get_opfamily_proc`: the support function of `opfamily`, else 0.
    pub(super) fn get_opfamily_proc(
        &self,
        opfamily: Oid,
        lefttype: Oid,
        righttype: Oid,
        procnum: i16,
    ) -> Oid {
        self.catalog
            .amproc(opfamily, lefttype, righttype, procnum)
            .unwrap_or(INVALID_OID)
    }

    /// Port of `stringTypeDatum`: reads `text` with the type's input function.
    pub(super) fn string_type_datum(
        &self,
        typ: &TypeRow,
        text: &str,
        atttypmod: i32,
    ) -> Result<turso_ast::Datum> {
        self.env
            .input(typ.typinput, text, get_type_io_param(typ), atttypmod)
    }

    /// `format_type_with_typemod`: the SQL name of a type with its modifier.
    /// Example: `character varying(10)` for varchar with typmod 14.
    pub(super) fn format_type_with_typemod(&self, type_oid: Oid, typemod: i32) -> Result<String> {
        let name = format_type_extended(
            self,
            type_oid,
            typemod,
            FORMAT_TYPE_TYPEMOD_GIVEN,
            |typmodout, typemod| Ok(self.env.typmod_out(typmodout, typemod)),
        )?;
        Ok(name.expect("an invalid type is not allowed"))
    }
}
