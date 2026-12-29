// Translated from PostgreSQL 18.4, src/backend/parser/parse_type.c and src/backend/parser/parse_node.c. See licenses/postgres-license.md.

//! Port of parse_type.c: resolves type names such as `varchar(10)`, and makes the constants
//! of literals.

use turso_ast::{self as ast, CollationId, Datum, Expr, Literal, TypeSize, ValueType};
use turso_pg_catalog::PG_CATALOG_NAMESPACE;
use turso_pg_parser::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_array_type, get_element_type, get_multirange_range,
    get_range_subtype, get_typtype, BITOID, INT8OID, NUMERICOID, TYPTYPE_DOMAIN,
    TYPTYPE_MULTIRANGE, TYPTYPE_PSEUDO, TYPTYPE_RANGE, UNKNOWNOID,
};
use crate::functions::numeric::F_NUMERIC_IN;
use crate::functions::{pg_strtoint64, INVALID_OID};
use crate::typing::catalog::{Oid, TypeRow};
use crate::typing::namespace::{
    get_collation_oid, lookup_explicit_namespace, type_of_namespace, typename_get_typid,
    QualifiedName,
};
use crate::typing::nodes::{dialect_type, make_bool_const, make_const_node, make_int4_const};
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

const F_BIT_IN: Oid = 1564;

impl TyperState {
    /// The type and collation of a column declared as `ty` with `collation`.
    /// Example: `n varchar(10) COLLATE "C"` has type varchar, typmod 14 and collation C.
    pub(crate) fn type_of_declaration(
        &self,
        ty: &ast::Type,
        collation: Option<&ast::Name>,
    ) -> Result<ValueType> {
        let (type_oid, typmod) = self.typename_type_id_and_mod(ty)?;
        let declared = ValueType {
            ty: dialect_type(type_oid, typmod),
            collation: CollationId(self.get_typcollation(type_oid)),
        };
        match collation {
            Some(collation) => self.type_with_collation(declared, collation),
            None => Ok(declared),
        }
    }

    /// The type `ty` with the collation of the clause `COLLATE collation`, for a column or an
    /// index key. Port of the part that `GetColumnDefCollation` and `ComputeIndexAttrs` share.
    /// Example: `CREATE INDEX ON t (n COLLATE "C")` fails with 42804 for an int column.
    pub(crate) fn type_with_collation(
        &self,
        ty: ValueType,
        collation: &ast::Name,
    ) -> Result<ValueType> {
        let collation = get_collation_oid(
            &*self.catalog,
            &*self.env,
            &self.path,
            QualifiedName::unqualified(collation.as_str()),
        )?;
        let type_oid = ty.ty.id.0;
        if !self.type_is_collatable(type_oid) {
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "collations are not supported by type {}",
                    format_type_be(self, type_oid)?
                ),
            )
            .into());
        }
        Ok(ValueType {
            collation: CollationId(collation),
            ..ty
        })
    }

    /// How CREATE TABLE AS declares a column of type `ty`, so that
    /// [TyperState::type_of_declaration] reads it back with only pg_catalog on the search path.
    /// Fails for a pseudo-type.
    /// Example: `CREATE TABLE t AS SELECT 1.5::numeric(5,2) AS x` declares `x numeric(5,2)`.
    pub(crate) fn declaration_of_type(
        &self,
        column: &str,
        ty: ValueType,
    ) -> Result<(ast::Type, Option<ast::Name>)> {
        let (typid, typmod) = (ty.ty.id.0, ty.ty.modifier.0);
        // `intorel_startup`: a declaration with no collation would give the column the
        // default collation of the type.
        // Example: `CREATE TABLE c AS SELECT tc || tp AS c FROM t`, where tc has the
        // collation "C" and tp has "POSIX".
        if ty.collation.0 == INVALID_OID && self.type_is_collatable(typid) {
            return Err(Report::new(
                errcodes::ERRCODE_INDETERMINATE_COLLATION,
                format!(
                    "no collation was derived for column \"{column}\" with collatable type {}",
                    format_type_be(self, typid)?
                ),
            )
            .hint("Use the COLLATE clause to set the collation explicitly.")
            .into());
        }
        self.check_attribute_type(column, typid)?;
        // int2vector and oidvector are true arrays, but `int2[]` reads back as _int2,
        // so they keep their own names.
        let element = get_element_type(self, typid)?;
        let (base, array_dimensions) = match element {
            INVALID_OID => (typid, 0),
            element if get_array_type(self, element)? == typid => (element, 1),
            _ => (typid, 0),
        };
        let row = existing_type_row(self, base)?;
        if row.typnamespace != PG_CATALOG_NAMESPACE {
            // FIXME(pg-search-path): a stored definition is read with only pg_catalog on the
            // search path. Writing the schema in `ast::Type::namespace` replaces this refusal.
            return Err(Report::unsupported(format!(
                "CREATE TABLE AS of a column of type {}, which is not in pg_catalog, is not supported",
                format_type_be(self, typid)?
            )).into());
        }
        let size = match typmod {
            ..0 => None,
            _ => Some(self.declared_type_modifier(&row, typmod)?),
        };
        let collation = match ty.collation.0 {
            collation if collation == self.get_typcollation(typid) => None,
            collation => {
                let Some(row) = self.catalog.collation_by_oid(collation) else {
                    return Err(Report::internal(format!(
                        "cache lookup failed for collation {collation}"
                    ))
                    .into());
                };
                if row.collnamespace != PG_CATALOG_NAMESPACE {
                    // FIXME(pg-search-path): a stored definition is read with only pg_catalog
                    // on the search path. A schema in the stored collation name replaces this.
                    return Err(Report::unsupported(format!(
                        "CREATE TABLE AS of a column with the collation {}, which is not in pg_catalog, is not supported",
                        row.collname
                    )).into());
                }
                Some(ast::Name::exact(row.collname.into_owned()))
            }
        };
        Ok((
            ast::Type {
                namespace: None,
                name: row.typname.into_owned(),
                size,
                array_dimensions,
            },
            collation,
        ))
    }

    /// The declaration of a column of a table of the catalog, which has the type `ty` and
    /// `dimensions` pairs of `[]` (`attndims`). The catalog has the id of the type, so no
    /// code reads the type from this declaration: it only shows the name of the type.
    /// Example: a column of the type `_int4` with one dimension is declared as `int4[]`.
    pub(crate) fn declaration_of_stored_column(
        &self,
        ty: ValueType,
        dimensions: u32,
    ) -> Result<ast::Type> {
        let (typid, typmod) = (ty.ty.id.0, ty.ty.modifier.0);
        let element = match dimensions {
            0 => INVALID_OID,
            _ => get_element_type(self, typid)?,
        };
        let (base, array_dimensions) = match element {
            INVALID_OID => (typid, 0),
            element => (element, dimensions),
        };
        let row = existing_type_row(self, base)?;
        // A modifier that a declaration cannot show, such as the fields of an interval,
        // is left out.
        let size = match typmod {
            ..0 => None,
            _ => self.declared_type_modifier(&row, typmod).ok(),
        };
        Ok(ast::Type {
            namespace: None,
            name: row.typname.into_owned(),
            size,
            array_dimensions,
        })
    }

    /// Port of `CheckAttributeType` with no flags: a column cannot have a pseudo-type.
    /// Also refuses a type that tursopg cannot read or write, see [Self::check_type_is_ported].
    pub(crate) fn check_attribute_type(&self, column: &str, typid: Oid) -> Result<()> {
        if get_typtype(self, typid)? == TYPTYPE_PSEUDO {
            return Err(Report::new(
                errcodes::ERRCODE_INVALID_TABLE_DEFINITION,
                format!(
                    "column \"{column}\" has pseudo-type {}",
                    format_type_be(self, typid)?
                ),
            )
            .into());
        }
        self.check_type_is_ported(typid, |name| {
            format!("column \"{column}\" has unsupported type {name}")
        })
    }

    /// Fails with 0A000 and the message `message(type name)` when tursopg has no port of the
    /// input or output function of `typid`, or of a type that `typid` holds: the element type
    /// of an array, the base type of a domain, the subtype of a range or the range of a
    /// multirange.
    /// Example: `CREATE TABLE t (a xml[])` fails, because xml_in has no port.
    // FIXME(pg-ports): PostgreSQL has no such rule. This is a tursopg convenience that fails
    // closed: a column of such a type could hold only NULL or an empty array, and the first
    // other value would fail with "function xml_in is not supported". The check makes the
    // error come at CREATE TABLE instead. Remove this check when every input and output
    // function in pg_type has a port.
    pub(crate) fn check_type_is_ported(
        &self,
        typid: Oid,
        message: impl FnOnce(String) -> String,
    ) -> Result<()> {
        let mut inner = typid;
        while oid_is_valid(inner) {
            let row = existing_type_row(self, inner)?;
            for (function, verb) in [(row.typinput, "reads"), (row.typoutput, "writes")] {
                if self.env.has_implementation(function) {
                    continue;
                }
                let procform = self.proc_row(function)?;
                return Err(Report::unsupported(message(format_type_be(self, typid)?))
                    .detail(format!(
                        "The function {}, which {verb} values of type {}, is not supported.",
                        procform.proname,
                        format_type_be(self, inner)?
                    ))
                    .into());
            }
            inner = match row.typtype {
                TYPTYPE_DOMAIN => row.typbasetype,
                TYPTYPE_RANGE => get_range_subtype(self, inner)?,
                TYPTYPE_MULTIRANGE => get_multirange_range(self, inner)?,
                _ => get_element_type(self, inner)?,
            };
        }
        Ok(())
    }

    /// The numbers that a type name writes in parentheses for the typmod `typmod`.
    /// Example: `(5,2)` for numeric with typmod 327686.
    fn declared_type_modifier(&self, row: &TypeRow, typmod: i32) -> Result<TypeSize> {
        let refuse = || {
            // FIXME(pg-catalog): an interval's fields are written with keywords that `ast::Type`
            // cannot hold. `(2)` looks like a precision, but typmodin reads it as the fields.
            Report::unsupported(format!(
                "CREATE TABLE AS of a column of type {} is not supported",
                self.format_type_with_typemod(row.oid, typmod)
                    .unwrap_or_else(|error| panic!("the type {} has a row: {error:?}", row.oid))
            ))
            .into()
        };
        if row.typmodout == INVALID_OID {
            return Err(refuse());
        }
        let text = self.env.typmod_out(row.typmodout, typmod);
        // The type name (`timestamptz`) already says the time zone, so drop those words.
        let text = [" with time zone", " without time zone"]
            .iter()
            .find_map(|words| text.strip_suffix(words))
            .unwrap_or(&text);
        let Some(inner) = text
            .strip_prefix('(')
            .and_then(|text| text.strip_suffix(')'))
        else {
            return Err(refuse());
        };
        let texts: Vec<&str> = inner.split(',').collect();
        if texts
            .iter()
            .any(|number| number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()))
        {
            return Err(refuse());
        }
        // Use the numbers only when the type's typmodin returns the same typmod for them.
        if !oid_is_valid(row.typmodin)
            || self.env.typmod_in(row.typmodin, &texts).ok() != Some(typmod)
        {
            return Err(refuse());
        }
        let mut numbers = Vec::new();
        for number in texts {
            numbers.push(Box::new(Expr::Literal(Literal::Numeric(
                number.to_string(),
            ))));
        }
        let mut numbers = numbers.into_iter();
        match (numbers.next(), numbers.next(), numbers.next()) {
            (Some(first), None, _) => Ok(TypeSize::MaxSize(first)),
            (Some(first), Some(second), None) => Ok(TypeSize::TypeSize(first, second)),
            _ => Err(refuse()),
        }
    }

    /// The schema of the type that the unqualified `name` finds, or None. A stored
    /// definition names this schema, so it reads the same type with no search path.
    pub(crate) fn schema_of_type_name(&self, name: &str) -> Result<Option<String>> {
        let typoid = typename_get_typid(&*self.catalog, &self.path, name)?;
        if !oid_is_valid(typoid) {
            return Ok(None);
        }
        let namespace = existing_type_row(self, typoid)?.typnamespace;
        let schema = self
            .catalog
            .namespace_name(namespace)
            .expect("the schema of a type is in pg_namespace");
        Ok(Some(schema.into_owned()))
    }

    /// The type of an SQL function parameter that CREATE FUNCTION declares as `type_name`.
    /// Its errors do not quote the name, unlike `typenameType`.
    pub(crate) fn sql_function_parameter_type(&self, type_name: &ast::Type) -> Result<Oid> {
        match self.lookup_type_name(type_name)? {
            Some((tup, _)) if !tup.typisdefined => Err(Report::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                format!(
                    "SQL function cannot accept shell type {}",
                    type_name_to_string(type_name)
                ),
            )
            .into()),
            Some((tup, _)) => {
                self.refuse_row_type_of_user_relation(&tup)?;
                Ok(tup.oid)
            }
            None => Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type {} does not exist", type_name_to_string(type_name)),
            )
            .into()),
        }
    }

    /// Port of `typenameTypeIdAndMod`.
    pub(super) fn typename_type_id_and_mod(&self, type_name: &ast::Type) -> Result<(Oid, i32)> {
        let (tup, typmod) = self.typename_type(type_name)?;
        Ok((tup.oid, typmod))
    }

    /// Port of `typenameType`. Fails for an unknown name and for a shell type.
    fn typename_type(&self, type_name: &ast::Type) -> Result<(TypeRow, i32)> {
        let Some((tup, typmod)) = self.lookup_type_name(type_name)? else {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{}\" does not exist", type_name_to_string(type_name)),
            )
            .into());
        };
        if !tup.typisdefined {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "type \"{}\" is only a shell",
                    type_name_to_string(type_name)
                ),
            )
            .into());
        }
        self.refuse_row_type_of_user_relation(&tup)?;
        Ok((tup, typmod))
    }

    /// Fails when `tup` is the row type of a user table, or an array of one.
    fn refuse_row_type_of_user_relation(&self, tup: &TypeRow) -> Result<()> {
        let element = match get_element_type(self, tup.oid)? {
            INVALID_OID => None,
            element => Some(existing_type_row(self, element)?),
        };
        let row_type = element.as_ref().unwrap_or(tup);
        if row_type.typrelid < turso_pg_catalog::FIRST_NORMAL_OBJECT_ID {
            // Not a row type, or a built-in table, which is never dropped.
            return Ok(());
        }
        // FIXME(pg-depend): Workaround for the missing pg_depend. Without it, DROP TABLE
        // cannot refuse while a stored definition names the row type, so all uses are refused.
        Err(Report::unsupported(format!(
            "the row type of the relation \"{}\" is not supported",
            row_type.typname
        ))
        .into())
    }

    /// Port of `LookupTypeNameExtended` for a name with no `%TYPE`. None for an unknown name.
    pub(super) fn lookup_type_name(&self, type_name: &ast::Type) -> Result<Option<(TypeRow, i32)>> {
        let typoid = match &type_name.namespace {
            Some(schema) => {
                let namespace = lookup_explicit_namespace(&*self.catalog, &*self.env, schema)?;
                type_of_namespace(&*self.catalog, &type_name.name, namespace)?
                    .unwrap_or(INVALID_OID)
            }
            None => typename_get_typid(&*self.catalog, &self.path, &type_name.name)?,
        };
        self.lookup_type_oid(typoid, type_name)
    }

    /// The lookup part of `parseTypeString`. With `soft`, a missing type or schema is the
    /// inner `Err`. The outer `Err` is an error that PostgreSQL always raises.
    pub(crate) fn parse_type_string_lookup(
        &self,
        type_name: &ast::Type,
        soft: bool,
    ) -> Result<Result<(Oid, i32)>> {
        let typoid = match type_name.namespace.as_deref() {
            Some(schema) => {
                let namespace_id = if soft {
                    self.catalog.namespace_by_name(schema)
                } else {
                    Some(lookup_explicit_namespace(
                        &*self.catalog,
                        &*self.env,
                        schema,
                    )?)
                };
                match namespace_id {
                    Some(namespace_id) => {
                        type_of_namespace(&*self.catalog, &type_name.name, namespace_id)?
                            .unwrap_or(INVALID_OID)
                    }
                    None => INVALID_OID,
                }
            }
            None => typename_get_typid(&*self.catalog, &self.path, &type_name.name)?,
        };
        let error = match self.lookup_type_oid(typoid, type_name)? {
            Some((tup, typmod)) if tup.typisdefined => return Ok(Ok((tup.oid, typmod))),
            Some(_) => Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "type \"{}\" is only a shell",
                    type_name_to_string(type_name)
                ),
            )
            .into(),
            None => Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{}\" does not exist", type_name_to_string(type_name)),
            )
            .into(),
        };
        if soft {
            Ok(Err(error))
        } else {
            Err(error)
        }
    }

    /// The rest of `LookupTypeName` after the name search found `typoid` (0 for none).
    fn lookup_type_oid(
        &self,
        mut typoid: Oid,
        type_name: &ast::Type,
    ) -> Result<Option<(TypeRow, i32)>> {
        if type_name.array_dimensions > 0 {
            typoid = get_array_type(self, typoid)?;
        }
        if !oid_is_valid(typoid) {
            return Ok(None);
        }
        let tup = existing_type_row(self, typoid)?;
        let typmod = self.typename_type_mod(type_name, &tup)?;
        Ok(Some((tup, typmod)))
    }

    /// Port of `typenameTypeMod`.
    fn typename_type_mod(&self, type_name: &ast::Type, typ: &TypeRow) -> Result<i32> {
        let modifiers: Vec<&Expr> = match &type_name.size {
            None => return Ok(-1),
            Some(TypeSize::MaxSize(first)) => vec![first],
            Some(TypeSize::TypeSize(first, second)) => vec![first, second],
            Some(TypeSize::Modifiers(modifiers)) => modifiers.iter().map(|m| &**m).collect(),
        };
        if !typ.typisdefined {
            return Err(Report::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                format!(
                    "type modifier cannot be specified for shell type \"{}\"",
                    type_name_to_string(type_name)
                ),
            )
            .into());
        }
        if !oid_is_valid(typ.typmodin) {
            return Err(Report::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                format!(
                    "type modifier is not allowed for type \"{}\"",
                    type_name_to_string(type_name)
                ),
            )
            .into());
        }
        let mut texts: Vec<String> = Vec::with_capacity(modifiers.len());
        for modifier in modifiers {
            let text = match modifier {
                Expr::Literal(Literal::Numeric(text)) => text.clone(),
                Expr::Literal(Literal::String(text)) => unquote_string(text),
                Expr::Id(name) | Expr::Name(name) => name.as_str().to_string(),
                _ => {
                    return Err(Report::new(
                        errcodes::ERRCODE_SYNTAX_ERROR,
                        "type modifiers must be simple constants or identifiers",
                    )
                    .into())
                }
            };
            texts.push(text);
        }
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        self.env.typmod_in(typ.typmodin, &texts)
    }

    /// Port of `make_const`. A string constant has type unknown until its context decides.
    /// Example: `'1'` in `int_col = '1'` becomes an int4 constant.
    pub(super) fn make_const(&self, literal: &Literal) -> Result<Expr> {
        Ok(match literal {
            Literal::Null => make_const_node(UNKNOWNOID, -1, INVALID_OID, Datum::Null),
            Literal::Numeric(text) => match pg_strtoint64(text).ok() {
                Some(val64) => match i32::try_from(val64) {
                    Ok(val32) => make_int4_const(val32),
                    Err(_) => make_const_node(INT8OID, -1, INVALID_OID, Datum::Integer(val64)),
                },
                None => {
                    let value = self.env.input(F_NUMERIC_IN, text, INVALID_OID, -1)?;
                    make_const_node(NUMERICOID, -1, INVALID_OID, value)
                }
            },
            Literal::True => make_bool_const(true),
            Literal::False => make_bool_const(false),
            Literal::String(text) => make_const_node(
                UNKNOWNOID,
                -1,
                INVALID_OID,
                Datum::Text(unquote_string(text)),
            ),
            Literal::Blob(_)
            | Literal::Keyword(_)
            | Literal::CurrentDate
            | Literal::CurrentTime
            | Literal::CurrentTimestamp => {
                return Err(Report::unsupported(format!(
                    "the constant {literal:?} is not supported"
                ))
                .into())
            }
        })
    }

    /// The `make_const` branch for a bit-string constant: `b0101` or `x1F`.
    pub(super) fn make_bit_string_const(&self, text: &str) -> Result<Expr> {
        let value = self.env.input(F_BIT_IN, text, INVALID_OID, -1)?;
        Ok(make_const_node(BITOID, -1, INVALID_OID, value))
    }
}

/// Port of `TypeNameToString`.
fn type_name_to_string(type_name: &ast::Type) -> String {
    let mut string = match &type_name.namespace {
        Some(schema) => format!("{schema}.{}", type_name.name),
        None => type_name.name.clone(),
    };
    if type_name.array_dimensions > 0 {
        string.push_str("[]");
    }
    string
}

/// The text of a string constant. The AST holds it quoted, with quotes doubled.
fn unquote_string(text: &str) -> String {
    text.strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
        .expect("the AST keeps the quotes of a string constant")
        .replace("''", "'")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_constants_accept_one_underscore_after_the_prefix() {
        assert_eq!(pg_strtoint64("0x_F").unwrap(), 15);
        assert!(pg_strtoint64("0x__F").is_err());
    }

    #[test]
    fn unquote_string_removes_the_quotes_of_the_ast() {
        assert_eq!(unquote_string("'a''b'"), "a'b");
        assert_eq!(unquote_string("''"), "");
    }
}
