// Translated from PostgreSQL 18.4, src/backend/parser/parse_type.c and src/backend/parser/parse_node.c. See licenses/postgres-license.md.

//! Port of parse_type.c: resolves type names such as `varchar(10)`, and makes the constants
//! of literals.

use turso_ast::{self as ast, CollationId, Datum, Expr, Literal, TypeSize, ValueType};
use turso_pg_catalog::{errcodes, PG_CATALOG_NAMESPACE};

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_be, get_array_type, get_element_type, get_typtype, BITOID, INT8OID, NUMERICOID,
    TYPTYPE_PSEUDO, UNKNOWNOID,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{Oid, TypeRow};
use crate::typing::namespace::{
    get_collation_oid, lookup_explicit_namespace, type_of_namespace, typename_get_typid,
    QualifiedName,
};
use crate::typing::nodes::{dialect_type, make_bool_const, make_const_node, make_int4_const};
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

/// The oid of `numeric_in`, which reads a constant that does not fit in 64 bits.
const F_NUMERIC_IN: Oid = 1701;
const F_BIT_IN: Oid = 1564;

impl TyperState {
    /// The type and collation of a column declared as `ty` with `collation`.
    /// Example: `n varchar(10) COLLATE "C"` has type varchar, typmod 14 and collation C.
    pub(super) fn type_of_declaration(
        &self,
        ty: &ast::Type,
        collation: Option<&ast::Name>,
    ) -> Result<ValueType> {
        let (type_oid, typmod) = self.typename_type_id_and_mod(ty)?;
        let typcollation = self.get_typcollation(type_oid);
        let result = match collation {
            Some(collation) => get_collation_oid(
                &*self.catalog,
                &*self.env,
                &self.path,
                QualifiedName::unqualified(collation.as_str()),
            )?,
            None => typcollation,
        };
        if oid_is_valid(result) && !oid_is_valid(typcollation) {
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
            ty: dialect_type(type_oid, typmod),
            collation: CollationId(result),
        })
    }

    /// How CREATE TABLE AS declares a column of type `ty`, so that
    /// [TyperState::type_of_declaration] reads it back with only pg_catalog on the search path.
    /// Fails for a pseudo-type.
    /// Example: `CREATE TABLE t AS SELECT 1.5::numeric(5,2) AS x` declares `x numeric(5,2)`.
    pub(super) fn declaration_of_type(
        &self,
        column: &str,
        ty: ValueType,
    ) -> Result<(ast::Type, Option<ast::Name>)> {
        let (typid, typmod) = (ty.ty.id.0, ty.ty.modifier.0);
        self.check_attribute_type(column, typid)?;
        // int2vector and oidvector are true arrays, but `int2[]` reads back as _int2,
        // so they keep their own names.
        let element = get_element_type(self, typid)?;
        let (base, array_dimensions) = match element {
            INVALID_OID => (typid, 0),
            element if get_array_type(self, element)? == typid => (element, 1),
            _ => (typid, 0),
        };
        let row = self.type_row(base)?;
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

    /// Port of `CheckAttributeType` with no flags: a column cannot have a pseudo-type.
    fn check_attribute_type(&self, column: &str, typid: Oid) -> Result<()> {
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
    pub(super) fn schema_of_type_name(&self, name: &str) -> Result<Option<String>> {
        let typoid = typename_get_typid(&*self.catalog, &self.path, name)?;
        if !oid_is_valid(typoid) {
            return Ok(None);
        }
        let namespace = self.type_row(typoid)?.typnamespace;
        let schema = self
            .catalog
            .namespace_name(namespace)
            .expect("the schema of a type is in pg_namespace");
        Ok(Some(schema.into_owned()))
    }

    /// The type of an SQL function parameter that CREATE FUNCTION declares as `type_name`.
    /// Its errors do not quote the name, unlike `typenameType`.
    pub(super) fn sql_function_parameter_type(&self, type_name: &ast::Type) -> Result<Oid> {
        match self.lookup_type_name(type_name)? {
            Some((tup, _)) if !tup.typisdefined => Err(Report::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                format!(
                    "SQL function cannot accept shell type {}",
                    type_name_to_string(type_name)
                ),
            )
            .into()),
            Some((tup, _)) => Ok(tup.oid),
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
        Ok((tup, typmod))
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
    pub(super) fn parse_type_string_lookup(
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
        let tup = self.type_row(typoid)?;
        let typmod = self.typename_type_mod(type_name, &tup)?;
        Ok(Some((tup, typmod)))
    }

    /// Port of `typenameTypeMod`.
    fn typename_type_mod(&self, type_name: &ast::Type, typ: &TypeRow) -> Result<i32> {
        let modifiers: Vec<&Expr> = match &type_name.size {
            None => return Ok(-1),
            Some(TypeSize::MaxSize(first)) => vec![first],
            Some(TypeSize::TypeSize(first, second)) => vec![first, second],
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
            Literal::Numeric(text) => match strtoint64(text) {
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
    match text
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
    {
        Some(inner) => inner.replace("''", "'"),
        None => text.to_string(),
    }
}

/// Port of `pg_strtoint64_safe` for a numeric constant. Accepts `0x`, `0o`, `0b` and `_`.
/// None for other text and for values that do not fit in 64 bits.
fn strtoint64(text: &str) -> Option<i64> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (radix, digits) = match digits.get(..2) {
        Some("0x" | "0X") => (16, &digits[2..]),
        Some("0o" | "0O") => (8, &digits[2..]),
        Some("0b" | "0B") => (2, &digits[2..]),
        _ => (10, digits),
    };
    // The scanner accepts one `_` before each digit, also right after a radix prefix.
    let mut value: i128 = 0;
    let mut any_digit = false;
    let mut underscore_allowed = radix != 10;
    let mut previous_underscore = false;
    for ch in digits.chars() {
        if ch == '_' {
            if !underscore_allowed {
                return None;
            }
            underscore_allowed = false;
            previous_underscore = true;
            continue;
        }
        let digit = ch.to_digit(radix)?;
        underscore_allowed = true;
        previous_underscore = false;
        any_digit = true;
        value = value * i128::from(radix) + i128::from(digit);
        if value > i128::from(i64::MAX) + 1 {
            return None;
        }
    }
    if !any_digit || previous_underscore {
        return None;
    }
    let value = if negative { -value } else { value };
    i64::try_from(value).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strtoint64_reads_what_pg_strtoint64_reads() {
        assert_eq!(strtoint64("0"), Some(0));
        assert_eq!(strtoint64("2147483648"), Some(2_147_483_648));
        assert_eq!(strtoint64("-9223372036854775808"), Some(i64::MIN));
        assert_eq!(strtoint64("9223372036854775807"), Some(i64::MAX));
        assert_eq!(strtoint64("9223372036854775808"), None);
        assert_eq!(strtoint64("0x1F"), Some(31));
        assert_eq!(strtoint64("0o17"), Some(15));
        assert_eq!(strtoint64("0b11"), Some(3));
        assert_eq!(strtoint64("1_000"), Some(1000));
        assert_eq!(strtoint64("0x_FF"), Some(255));
        assert_eq!(strtoint64("0x__F"), None);
        assert_eq!(strtoint64("1.5"), None);
        assert_eq!(strtoint64("1e3"), None);
        assert_eq!(strtoint64("_1"), None);
        assert_eq!(strtoint64("1_"), None);
        assert_eq!(strtoint64("1__0"), None);
        assert_eq!(strtoint64(""), None);
    }

    #[test]
    fn unquote_string_removes_the_quotes_of_the_ast() {
        assert_eq!(unquote_string("'a''b'"), "a'b");
        assert_eq!(unquote_string("''"), "");
    }
}
