// Translated from PostgreSQL 18.4, src/backend/parser/parse_type.c and src/backend/parser/parse_node.c. See licenses/postgres-license.md.

//! Type names and written constants.

use turso_ast::{self as ast, CollationId, Datum, Expr, Literal, TypeSize, ValueType};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::{Oid, TypeRow};
use crate::typing::error::{Error, Result};
use crate::typing::namespace::{
    get_collation_oid, lookup_explicit_namespace, type_of_namespace, typename_get_typid,
    QualifiedName,
};
use crate::typing::nodes::{dialect_type, make_bool_const, make_const, make_int4_const};
use crate::typing::oids::*;
use crate::typing::typer::Typer;

/// The oid of `numeric_in`, which reads a constant that is no 64-bit integer.
const F_NUMERIC_IN: Oid = 1701;
/// The oid of `bit_in`, which reads a bit-string constant.
const F_BIT_IN: Oid = 1564;

impl Typer {
    /// The type and the collation of a column declared as `ty` with
    /// `collation` (`typenameTypeIdAndMod` and `GetColumnDefCollation`).
    pub(crate) fn column_type(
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
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "collations are not supported by type {}",
                    self.format_type_be(type_oid)?
                ),
            ));
        }
        Ok(ValueType {
            ty: dialect_type(type_oid, typmod),
            collation: CollationId(result),
        })
    }

    /// How CREATE TABLE AS declares its column `column` of type `ty`: a type
    /// name and a collation that [Typer::column_type] reads back as `ty` with
    /// only pg_catalog on the search path. Fails for a pseudo-type, as
    /// `CheckAttributeType` does.
    pub(crate) fn declared_type(
        &self,
        column: &str,
        ty: ValueType,
    ) -> Result<(ast::Type, Option<ast::Name>)> {
        let (typid, typmod) = (ty.ty.id.0, ty.ty.modifier.0);
        self.check_attribute_type(column, typid)?;
        // A type is written as its element type with `[]` only when it is
        // the array type of that element. The types int2vector and
        // oidvector are true arrays of int2 and oid, but `int2[]` reads back
        // as _int2, so they are written with their own names.
        let element = self.get_element_type(typid);
        let (base, array_dimensions) = match element {
            INVALID_OID => (typid, 0),
            element if self.get_array_type(element) == typid => (element, 1),
            _ => (typid, 0),
        };
        let row = self.type_row(base)?;
        if row.typnamespace != PG_CATALOG_NAMESPACE {
            // FIXME(pg-search-path): a stored definition is read with only
            // pg_catalog on the search path, and this text does not name
            // the schema of the type. The schema in `ast::Type::namespace`
            // replaces this refusal.
            return Err(Error::unsupported(format!(
                "CREATE TABLE AS of a column of type {}, which is not in pg_catalog, is not supported",
                self.format_type_be(typid)?
            )));
        }
        let size = match typmod {
            ..0 => None,
            _ => Some(self.declared_type_modifier(&row, typmod)?),
        };
        let collation = match ty.collation.0 {
            collation if collation == self.get_typcollation(typid) => None,
            collation => {
                let Some(row) = self.catalog.collation_by_oid(collation) else {
                    return Err(Error::internal(format!(
                        "cache lookup failed for collation {collation}"
                    )));
                };
                if row.collnamespace != PG_CATALOG_NAMESPACE {
                    // FIXME(pg-search-path): see the type above.
                    return Err(Error::unsupported(format!(
                        "CREATE TABLE AS of a column with the collation {}, which is not in pg_catalog, is not supported",
                        row.collname
                    )));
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

    /// `CheckAttributeType` with no flags, for the column `column` of type
    /// `typid` of a new relation: a column cannot have a pseudo-type.
    pub(crate) fn check_attribute_type(&self, column: &str, typid: Oid) -> Result<()> {
        if self.get_typtype(typid) == TYPTYPE_PSEUDO {
            return Err(Error::new(
                errcodes::ERRCODE_INVALID_TABLE_DEFINITION,
                format!(
                    "column \"{column}\" has pseudo-type {}",
                    self.format_type_be(typid)?
                ),
            ));
        }
        Ok(())
    }

    /// The modifiers that a type name writes for the modifier `typmod` of the
    /// type `row`: the numbers that its typmodout function prints in
    /// parentheses.
    fn declared_type_modifier(&self, row: &TypeRow, typmod: i32) -> Result<TypeSize> {
        let refuse = || {
            // FIXME(pg-catalog): such a modifier, as the fields of an
            // interval, is written with keywords that `ast::Type` has no
            // place for. The typmodout text of an interval with only a
            // precision, as `(2)`, has the same form as a list of
            // modifiers, but the typmodin function reads one number as
            // the fields.
            Error::unsupported(format!(
                "CREATE TABLE AS of a column of type {} is not supported",
                self.format_type_with_typemod(row.oid, typmod)
                    .unwrap_or_else(|error| panic!("the type {} has a row: {error:?}", row.oid))
            ))
        };
        if row.typmodout == INVALID_OID {
            return Err(refuse());
        }
        let text = self.env.typmod_out(row.typmodout, typmod);
        // The typmodout functions of the time and timestamp types add the
        // words of the time zone, which the type name `row.typname` (as
        // `timestamptz`) already gives.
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
        // The numbers are written as a list of modifiers, which the
        // typmodin function of the type reads. They declare the type only
        // when that function gives back the same modifier.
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

    /// The name of the schema of the type that the name `name` with no
    /// schema finds on the search path (`TypenameGetTypid`), or None when
    /// it finds no type. A definition that is stored names the type with
    /// this schema, so that it reads the same type with no search path.
    pub(crate) fn schema_of_type_name(&self, name: &str) -> Result<Option<String>> {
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

    /// The type of a parameter that CREATE FUNCTION declares as `type_name`
    /// for a function in the SQL language, with the errors of
    /// `interpret_function_parameter_list`. Its messages do not quote the
    /// name, as the ones of `typenameType` do.
    pub(crate) fn sql_function_parameter_type(&self, type_name: &ast::Type) -> Result<Oid> {
        match self.lookup_type_name(type_name)? {
            Some((tup, _)) if !tup.typisdefined => Err(Error::new(
                errcodes::ERRCODE_INVALID_FUNCTION_DEFINITION,
                format!(
                    "SQL function cannot accept shell type {}",
                    type_name_to_string(type_name)
                ),
            )),
            Some((tup, _)) => {
                self.refuse_row_type_of_user_relation(&tup)?;
                Ok(tup.oid)
            }
            None => Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type {} does not exist", type_name_to_string(type_name)),
            )),
        }
    }

    /// `typenameTypeIdAndMod`: the type and the modifier that `type_name`
    /// names.
    pub(super) fn typename_type_id_and_mod(&self, type_name: &ast::Type) -> Result<(Oid, i32)> {
        let (tup, typmod) = self.typename_type(type_name)?;
        Ok((tup.oid, typmod))
    }

    /// `typenameType`: the pg_type row and the modifier that `type_name`
    /// names. Fails for a name of no type and for a shell type.
    fn typename_type(&self, type_name: &ast::Type) -> Result<(TypeRow, i32)> {
        let Some((tup, typmod)) = self.lookup_type_name(type_name)? else {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{}\" does not exist", type_name_to_string(type_name)),
            ));
        };
        if !tup.typisdefined {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "type \"{}\" is only a shell",
                    type_name_to_string(type_name)
                ),
            ));
        }
        self.refuse_row_type_of_user_relation(&tup)?;
        Ok((tup, typmod))
    }

    /// Fails when `tup`, a type that a statement names, is the row type of
    /// a relation that a statement made, or the array type of one.
    fn refuse_row_type_of_user_relation(&self, tup: &TypeRow) -> Result<()> {
        let element = match self.get_element_type(tup.oid) {
            INVALID_OID => None,
            element => Some(self.type_row(element)?),
        };
        // The row type of a relation has the name of the relation.
        let row_type = element.as_ref().unwrap_or(tup);
        if row_type.typrelid < turso_pg_catalog::FIRST_NORMAL_OBJECT_ID {
            // No type, or the row type of a built-in relation, which no
            // statement drops.
            return Ok(());
        }
        // FIXME(pg-depend): Workaround for the missing pg_depend.
        // PostgreSQL lets a statement name the row type of a relation, and
        // records in pg_depend each stored object that names it (a column,
        // a function, a domain, a CHECK, a default, an index), so that DROP
        // TABLE fails with 2BP01 while one is left. tursopg has no such
        // record: after DROP TABLE, the stored text would name a type that
        // is gone. This place cannot tell a stored definition from a query,
        // so it refuses both. A search of the stored definitions at DROP
        // TABLE replaces this refusal. A value of the type then needs the
        // record form (FIXME(pg-composite)).
        Err(Error::unsupported(format!(
            "the row type of the relation \"{}\" is not supported",
            row_type.typname
        )))
    }

    /// `LookupTypeNameExtended` for a name with no `%TYPE`: the pg_type row
    /// and the modifier, or None for a name of no type.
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

    /// The lookup of `parseTypeString`, after the parse of the text: the
    /// type and the modifier that `type_name` names (`LookupTypeName`), and
    /// the errors for a type that does not exist or
    /// is only a shell. With `soft` (an `ErrorSaveContext`), a schema that
    /// does not exist counts as a type that does not exist, and these two
    /// errors are the inner `Err`. The outer `Err` is an error that
    /// PostgreSQL always raises, such as a modifier that the type refuses.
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
            Some(_) => Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "type \"{}\" is only a shell",
                    type_name_to_string(type_name)
                ),
            ),
            None => Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{}\" does not exist", type_name_to_string(type_name)),
            ),
        };
        if soft {
            Ok(Err(error))
        } else {
            Err(error)
        }
    }

    /// The rest of `LookupTypeName` after the search of the name, which
    /// found `typoid` (0 for no type): the array type for an array
    /// reference, and the modifier.
    fn lookup_type_oid(
        &self,
        mut typoid: Oid,
        type_name: &ast::Type,
    ) -> Result<Option<(TypeRow, i32)>> {
        if type_name.array_dimensions > 0 {
            typoid = self.get_array_type(typoid);
        }
        if !oid_is_valid(typoid) {
            return Ok(None);
        }
        let tup = self.type_row(typoid)?;
        let typmod = self.typename_type_mod(type_name, &tup)?;
        Ok(Some((tup, typmod)))
    }

    /// `typenameTypeMod`: the modifier that the modifiers of `type_name`
    /// give for the type `typ`, which the `typmodin` function of the type
    /// computes.
    fn typename_type_mod(&self, type_name: &ast::Type, typ: &TypeRow) -> Result<i32> {
        let modifiers: Vec<&Expr> = match &type_name.size {
            // A name with no modifiers has no modifier (TypeName.typemod is
            // -1 for every name that the grammar makes).
            None => return Ok(-1),
            Some(TypeSize::MaxSize(first)) => vec![first],
            Some(TypeSize::TypeSize(first, second)) => vec![first, second],
        };
        if !typ.typisdefined {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                format!(
                    "type modifier cannot be specified for shell type \"{}\"",
                    type_name_to_string(type_name)
                ),
            ));
        }
        if !oid_is_valid(typ.typmodin) {
            return Err(Error::new(
                errcodes::ERRCODE_SYNTAX_ERROR,
                format!(
                    "type modifier is not allowed for type \"{}\"",
                    type_name_to_string(type_name)
                ),
            ));
        }
        let mut texts: Vec<String> = Vec::with_capacity(modifiers.len());
        for modifier in modifiers {
            let text = match modifier {
                Expr::Literal(Literal::Numeric(text)) => text.clone(),
                Expr::Literal(Literal::String(text)) => unquote_string(text),
                Expr::Id(name) | Expr::Name(name) => name.as_str().to_string(),
                _ => {
                    return Err(Error::new(
                        errcodes::ERRCODE_SYNTAX_ERROR,
                        "type modifiers must be simple constants or identifiers",
                    ))
                }
            };
            texts.push(text);
        }
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        self.env.typmod_in(typ.typmodin, &texts)
    }

    /// `make_const`: the constant node of a constant that the statement
    /// writes. A string has the type unknown until its use gives it a type.
    pub(super) fn make_const(&self, literal: &Literal) -> Result<Expr> {
        Ok(match literal {
            Literal::Null => make_const(UNKNOWNOID, -1, INVALID_OID, Datum::Null),
            Literal::Numeric(text) => match strtoint64(text) {
                // An integer is int4 when it fits, else int8, else numeric.
                Some(val64) => match i32::try_from(val64) {
                    Ok(val32) => make_int4_const(val32),
                    Err(_) => make_const(INT8OID, -1, INVALID_OID, Datum::Integer(val64)),
                },
                None => {
                    let value = self.env.input(F_NUMERIC_IN, text, INVALID_OID, -1)?;
                    make_const(NUMERICOID, -1, INVALID_OID, value)
                }
            },
            Literal::True => make_bool_const(true),
            Literal::False => make_bool_const(false),
            Literal::String(text) => make_const(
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
                return Err(Error::internal(format!(
                    "unrecognized node type: {literal:?}"
                )))
            }
        })
    }

    /// The branch of `make_const` for a bit-string constant: `b0101` or
    /// `x1F`, which `bit_in` reads.
    pub(super) fn make_bit_string_const(&self, text: &str) -> Result<Expr> {
        let value = self.env.input(F_BIT_IN, text, INVALID_OID, -1)?;
        Ok(make_const(BITOID, -1, INVALID_OID, value))
    }
}

/// `TypeNameToString`: a type name as the statement writes it, for a
/// message.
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

/// The text of a string constant. The AST holds it in quotes, with each
/// quote of the text doubled.
fn unquote_string(text: &str) -> String {
    match text
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
    {
        Some(inner) => inner.replace("''", "'"),
        None => text.to_string(),
    }
}

/// `pg_strtoint64_safe` for the text of a numeric constant: a decimal,
/// hexadecimal (`0x`), octal (`0o`) or binary (`0b`) integer with optional
/// `_` between digits. None for any other text and for a value that does not
/// fit in 64 bits.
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
    // The scanner accepts one `_` before each digit of a group. After a
    // radix prefix the first digit can follow a `_` too.
    let mut value: i128 = 0;
    let mut any_digit = false;
    let mut previous_underscore = radix == 10;
    for ch in digits.chars() {
        if ch == '_' {
            if previous_underscore && (radix == 10 || any_digit) {
                return None;
            }
            if radix == 10 && !any_digit {
                return None;
            }
            previous_underscore = true;
            continue;
        }
        let digit = ch.to_digit(radix)?;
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
