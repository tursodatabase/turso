// Translated from PostgreSQL 18.4, src/backend/utils/cache/lsyscache.c, src/backend/parser/parse_type.c and src/backend/utils/adt/format_type.c. See licenses/postgres-license.md.

//! The convenience lookups of `lsyscache.c`, and `format_type`.

use crate::typing::catalog::{Oid, OperatorRow, ProcRow, TypeRow};
use crate::typing::error::{Error, Result};
use crate::typing::keywords::QUOTED_KEYWORDS;
use crate::typing::namespace::type_is_visible;
use crate::typing::oids::*;
use crate::typing::typer::Typer;

impl Typer {
    /// The pg_type row `typid`. A missing row is PostgreSQL's
    /// "cache lookup failed for type".
    pub(super) fn type_row(&self, typid: Oid) -> Result<TypeRow> {
        self.catalog
            .type_by_oid(typid)
            .ok_or_else(|| Error::internal(format!("cache lookup failed for type {typid}")))
    }

    /// The pg_proc row `funcid`, or "cache lookup failed for function".
    pub(super) fn proc_row(&self, funcid: Oid) -> Result<ProcRow> {
        self.catalog
            .proc_by_oid(funcid)
            .ok_or_else(|| Error::internal(format!("cache lookup failed for function {funcid}")))
    }

    /// The pg_operator row `opno`, or "cache lookup failed for operator".
    pub(super) fn operator_row(&self, opno: Oid) -> Result<OperatorRow> {
        self.catalog
            .operator_by_oid(opno)
            .ok_or_else(|| Error::internal(format!("cache lookup failed for operator {opno}")))
    }

    /// `get_commutator`: the commutator of the operator `opno`, else 0.
    pub(super) fn get_commutator(&self, opno: Oid) -> Oid {
        self.catalog
            .operator_by_oid(opno)
            .map_or(INVALID_OID, |row| row.oprcom)
    }

    /// `getBaseType`: the type under a domain, or the type itself.
    pub(super) fn get_base_type(&self, typid: Oid) -> Result<Oid> {
        let mut typmod = -1;
        self.get_base_type_and_typmod(typid, &mut typmod)
    }

    /// `getBaseTypeAndTypmod`: the type under a domain and the modifier that
    /// the domain gives it.
    pub(super) fn get_base_type_and_typmod(&self, mut typid: Oid, typmod: &mut i32) -> Result<Oid> {
        loop {
            let typ_tup = self.type_row(typid)?;
            if typ_tup.typtype != TYPTYPE_DOMAIN {
                return Ok(typid);
            }
            assert_eq!(*typmod, -1, "a domain has no type modifier");
            typid = typ_tup.typbasetype;
            *typmod = typ_tup.typtypmod;
        }
    }

    /// `get_type_category_preferred`.
    pub(super) fn get_type_category_preferred(&self, typid: Oid) -> Result<(char, bool)> {
        let typtup = self.type_row(typid)?;
        Ok((typtup.typcategory, typtup.typispreferred))
    }

    /// `get_typtype`: pg_type.typtype, or `\0` for no such type.
    pub(super) fn get_typtype(&self, typid: Oid) -> char {
        self.catalog
            .type_by_oid(typid)
            .map_or('\0', |row| row.typtype)
    }

    /// `get_element_type`: the element type of a true array type, else 0.
    pub(super) fn get_element_type(&self, typid: Oid) -> Oid {
        match self.catalog.type_by_oid(typid) {
            Some(typtup) if is_true_array_type(&typtup) => typtup.typelem,
            _ => INVALID_OID,
        }
    }

    /// `get_array_type`: the array type over `typid`, else 0.
    pub(super) fn get_array_type(&self, typid: Oid) -> Oid {
        self.catalog
            .type_by_oid(typid)
            .map_or(INVALID_OID, |row| row.typarray)
    }

    /// `get_promoted_array_type`: the array type over `typid`, or `typid`
    /// itself when it is an array type, else 0.
    pub(super) fn get_promoted_array_type(&self, typid: Oid) -> Oid {
        let array_type = self.get_array_type(typid);
        if oid_is_valid(array_type) {
            return array_type;
        }
        if oid_is_valid(self.get_element_type(typid)) {
            return typid;
        }
        INVALID_OID
    }

    /// `get_base_element_type`: the element type of an array type or of a
    /// domain over an array type, else 0.
    pub(super) fn get_base_element_type(&self, mut typid: Oid) -> Oid {
        loop {
            let Some(typ_tup) = self.catalog.type_by_oid(typid) else {
                return INVALID_OID;
            };
            if typ_tup.typtype != TYPTYPE_DOMAIN {
                return if is_true_array_type(&typ_tup) {
                    typ_tup.typelem
                } else {
                    INVALID_OID
                };
            }
            typid = typ_tup.typbasetype;
        }
    }

    /// `type_is_array` of lsyscache.h.
    pub(super) fn type_is_array(&self, typid: Oid) -> bool {
        oid_is_valid(self.get_element_type(typid))
    }

    /// `type_is_array_domain` of lsyscache.h.
    pub(super) fn type_is_array_domain(&self, typid: Oid) -> bool {
        oid_is_valid(self.get_base_element_type(typid))
    }

    /// `type_is_enum`.
    pub(super) fn type_is_enum(&self, typid: Oid) -> bool {
        self.get_typtype(typid) == TYPTYPE_ENUM
    }

    /// `type_is_range`.
    pub(super) fn type_is_range(&self, typid: Oid) -> bool {
        self.get_typtype(typid) == TYPTYPE_RANGE
    }

    /// `type_is_multirange`.
    pub(super) fn type_is_multirange(&self, typid: Oid) -> bool {
        self.get_typtype(typid) == TYPTYPE_MULTIRANGE
    }

    /// `type_is_rowtype`: record, a composite type, or a domain over one.
    pub(super) fn type_is_rowtype(&self, typid: Oid) -> Result<bool> {
        if typid == RECORDOID {
            return Ok(true);
        }
        Ok(match self.get_typtype(typid) {
            TYPTYPE_COMPOSITE => true,
            TYPTYPE_DOMAIN => self.get_typtype(self.get_base_type(typid)?) == TYPTYPE_COMPOSITE,
            _ => false,
        })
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

    /// `get_range_subtype`: the element type of a range type, else 0.
    pub(super) fn get_range_subtype(&self, range_oid: Oid) -> Oid {
        self.catalog
            .range_by_type(range_oid)
            .map_or(INVALID_OID, |row| row.rngsubtype)
    }

    /// `get_multirange_range`: the range type of a multirange type, else 0.
    pub(super) fn get_multirange_range(&self, multirange_oid: Oid) -> Oid {
        self.catalog
            .range_by_multirange(multirange_oid)
            .map_or(INVALID_OID, |row| row.rngtypid)
    }

    /// `get_range_multirange`: the multirange type of a range type, else 0.
    pub(super) fn get_range_multirange(&self, range_oid: Oid) -> Oid {
        self.catalog
            .range_by_type(range_oid)
            .map_or(INVALID_OID, |row| row.rngmultitypid)
    }

    /// `typeOrDomainTypeRelid`: the relation of a composite type or of a
    /// domain over one, else 0.
    fn type_or_domain_type_relid(&self, mut type_id: Oid) -> Result<Oid> {
        loop {
            let type_tup = self.type_row(type_id)?;
            if type_tup.typtype != TYPTYPE_DOMAIN {
                return Ok(type_tup.typrelid);
            }
            type_id = type_tup.typbasetype;
        }
    }

    /// `ISCOMPLEX` of parse_type.h.
    pub(super) fn is_complex(&self, type_id: Oid) -> Result<bool> {
        Ok(oid_is_valid(self.type_or_domain_type_relid(type_id)?))
    }

    /// `typeInheritsFrom` and `typeIsOfTypedTable` of parse_coerce.c:
    /// whether a value of the row type `input` is a value of the row type
    /// `target` too.
    pub(super) fn row_type_is_a(&self, _input: Oid, _target: Oid) -> bool {
        // FIXME(pg-inherits): PostgreSQL reads pg_inherits (a table that
        // inherits from the table of `target`) and pg_class.reloftype (a
        // table of the composite type `target`). Turso has neither table
        // inheritance nor typed tables, so no row type is another. Lookups
        // in pg_inherits and pg_class replace this.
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

    /// `get_opfamily_member`: the operator of `opfamily` for these operand
    /// types and this strategy, else 0.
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

    /// `stringTypeDatum` of parse_type.c: reads `text` as a value of the
    /// type `typ` with the input function of the type.
    pub(super) fn string_type_datum(
        &self,
        typ: &TypeRow,
        text: &str,
        atttypmod: i32,
    ) -> Result<turso_ast::Datum> {
        // getTypeIOParam: an array type passes its element type.
        let typioparam = if oid_is_valid(typ.typelem) {
            typ.typelem
        } else {
            typ.oid
        };
        self.env.input(typ.typinput, text, typioparam, atttypmod)
    }

    /// `format_type_be`: the SQL name of a type, for a message.
    pub(crate) fn format_type_be(&self, type_oid: Oid) -> Result<String> {
        self.format_type_extended(type_oid, None)
    }

    /// `format_type_with_typemod`: the SQL name of a type with its modifier.
    pub(crate) fn format_type_with_typemod(&self, type_oid: Oid, typemod: i32) -> Result<String> {
        self.format_type_extended(type_oid, Some(typemod))
    }

    /// `format_type_extended`. `typemod` None is a call without
    /// `FORMAT_TYPE_TYPEMOD_GIVEN`.
    fn format_type_extended(&self, mut type_oid: Oid, typemod: Option<i32>) -> Result<String> {
        let mut typeform = self.type_row(type_oid)?;
        let array_base_type = typeform.typelem;
        let is_array = is_true_array_type(&typeform) && typeform.typstorage != TYPSTORAGE_PLAIN;
        if is_array {
            typeform = self.type_row(array_base_type)?;
            type_oid = array_base_type;
        }
        let typemod_given = typemod.is_some();
        let with_typemod = typemod.filter(|typemod| *typemod >= 0);
        let print = |name: &str, typemod: i32| self.print_typmod(name, typemod, typeform.typmodout);
        // For a type with both names, the name with the modifier and the
        // name without it differ.
        let either = |short: &str, long: &str| match with_typemod {
            Some(typemod) => print(short, typemod),
            None => long.to_string(),
        };
        let buf = match type_oid {
            // bit and character with a modifier of -1 take the catalog name
            // (bit, bpchar), because the SQL name alone means length 1.
            BITOID => match with_typemod {
                Some(typemod) => Some(print("bit", typemod)),
                None if typemod_given => None,
                None => Some("bit".to_string()),
            },
            BOOLOID => Some("boolean".to_string()),
            BPCHAROID => match with_typemod {
                Some(typemod) => Some(print("character", typemod)),
                None if typemod_given => None,
                None => Some("character".to_string()),
            },
            FLOAT4OID => Some("real".to_string()),
            FLOAT8OID => Some("double precision".to_string()),
            INT2OID => Some("smallint".to_string()),
            INT4OID => Some("integer".to_string()),
            INT8OID => Some("bigint".to_string()),
            NUMERICOID => Some(either("numeric", "numeric")),
            INTERVALOID => Some(either("interval", "interval")),
            TIMEOID => Some(either("time", "time without time zone")),
            TIMETZOID => Some(either("time", "time with time zone")),
            TIMESTAMPOID => Some(either("timestamp", "timestamp without time zone")),
            TIMESTAMPTZOID => Some(either("timestamp", "timestamp with time zone")),
            VARBITOID => Some(either("bit varying", "bit varying")),
            VARCHAROID => Some(either("character varying", "character varying")),
            JSONOID => Some("json".to_string()),
            _ => None,
        };
        let mut buf = match buf {
            Some(buf) => buf,
            None => {
                let typname = quote_identifier(&typeform.typname);
                let name = if type_is_visible(&*self.catalog, &self.path, type_oid)? {
                    typname
                } else {
                    let nspname = self
                        .catalog
                        .namespace_name(typeform.typnamespace)
                        .ok_or_else(|| {
                            Error::internal(format!(
                                "cache lookup failed for namespace {}",
                                typeform.typnamespace
                            ))
                        })?;
                    format!("{}.{typname}", quote_identifier(&nspname))
                };
                match with_typemod {
                    Some(typemod) => print(&name, typemod),
                    None => name,
                }
            }
        };
        if is_array {
            buf.push_str("[]");
        }
        Ok(buf)
    }

    /// `printTypmod`: the type name with the text of the modifier.
    fn print_typmod(&self, typname: &str, typmod: i32, typmodout: Oid) -> String {
        assert!(typmod >= 0);
        if oid_is_valid(typmodout) {
            format!("{typname}{}", self.env.typmod_out(typmodout, typmod))
        } else {
            format!("{typname}({typmod})")
        }
    }
}

/// `IsTrueArrayType` of pg_type.h: the type subscripts as an array.
pub(super) fn is_true_array_type(typeform: &TypeRow) -> bool {
    oid_is_valid(typeform.typelem) && typeform.typsubscript == F_ARRAY_SUBSCRIPT_HANDLER
}

/// `quote_identifier` of ruleutils.c with `quote_all_identifiers` off: quotes
/// a name that the scanner would not read back as the same identifier.
pub(super) fn quote_identifier(ident: &str) -> String {
    let mut chars = ident.chars();
    let first_ok = matches!(chars.next(), Some('a'..='z' | '_'));
    let safe = first_ok && chars.all(|ch| matches!(ch, 'a'..='z' | '0'..='9' | '_'));
    // A keyword needs quotes unless it is unreserved.
    if safe && QUOTED_KEYWORDS.binary_search(&ident).is_err() {
        return ident.to_string();
    }
    format!("\"{}\"", ident.replace('"', "\"\""))
}
