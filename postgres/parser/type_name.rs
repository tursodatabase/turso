//! A type name written as text, such as the argument of `regtypein` or
//! `to_regtype`, read with PostgreSQL's grammar (`typeStringToTypeName`).

use crate::ParseError;
use pg_query::protobuf::{a_const, node::Node, Token, TypeName};
use turso_pg_catalog::errcodes::{ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_SYNTAX_ERROR};

/// A type name as PostgreSQL's grammar reads it. The grammar turns the SQL
/// spellings into the name of the pg_type row: `integer` is `int4`,
/// `character varying(4)` is `varchar` with the modifier 4. A quoted name is
/// kept as it is written, so `"integer"` names no built-in type. `schema` is
/// the schema that the text names, and not the `pg_catalog` that the grammar
/// adds to an SQL spelling. `catalog` is the database that a name of three
/// parts names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenTypeName {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub name: String,
    pub modifiers: Vec<i64>,
    pub array_dimensions: u32,
}

impl WrittenTypeName {
    /// The name with its schema, as PostgreSQL writes it in the error for a
    /// type that does not exist.
    pub fn qualified_name(&self) -> String {
        match &self.schema {
            Some(schema) => format!("{schema}.{}", self.name),
            None => self.name.clone(),
        }
    }
}

/// Why [parse_type_name] did not read a type name.
#[derive(Debug)]
pub enum TypeNameError {
    /// PostgreSQL's "invalid type name" for a text of only whitespace or a
    /// name with `SETOF`. A caller that gives an `ErrorSaveContext` keeps
    /// this error there.
    Invalid(ParseError),
    /// An error that PostgreSQL always raises, such as an error of the
    /// grammar.
    Hard(ParseError),
}

/// Reads `text` as a type name (`typeStringToTypeName` of PostgreSQL).
pub fn parse_type_name(text: &str) -> Result<WrittenTypeName, TypeNameError> {
    let invalid = || {
        ParseError::sqlstate(
            ERRCODE_SYNTAX_ERROR,
            format!("invalid type name \"{text}\""),
        )
    };
    if text
        .bytes()
        .all(|byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | b'\x0c' | b'\x0b'))
    {
        return Err(TypeNameError::Invalid(invalid()));
    }
    // The grammar has no entry point for a type name alone, so the name is
    // read as the target of a cast. Text that closes the parenthesis of the
    // cast, such as `int4) --`, would go on as the rest of the statement.
    // PostgreSQL's grammar refuses such a text with a syntax error.
    match closes_a_parenthesis_it_did_not_open(text) {
        Some(false) => {}
        Some(true) | None => return Err(TypeNameError::Hard(invalid())),
    }
    let parsed =
        crate::parse(&format!("SELECT CAST(NULL AS {text})")).map_err(TypeNameError::Hard)?;
    let type_name = cast_type_name(&parsed).ok_or_else(|| TypeNameError::Hard(invalid()))?;
    if type_name.setof {
        return Err(TypeNameError::Invalid(invalid()));
    }
    if type_name.pct_type {
        // FIXME(pg-type-name): LookupTypeName reads `table.column%TYPE` as
        // the type of the column. The typer has no lookup of a column.
        return Err(TypeNameError::Hard(ParseError::sqlstate(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a type name with %TYPE is not supported here",
        )));
    }
    let mut written = written_type_name(type_name, text).map_err(TypeNameError::Hard)?;
    if written.schema.as_deref() == Some("pg_catalog")
        && written.catalog.is_none()
        && !names_pg_catalog(text)
    {
        written.schema = None;
    }
    Ok(written)
}

/// The type name of the one cast of `SELECT CAST(NULL AS ...)`, or None when
/// the statement is something else.
fn cast_type_name(parsed: &crate::ParseResult) -> Option<&TypeName> {
    let [statement] = parsed.protobuf.stmts.as_slice() else {
        return None;
    };
    let Some(Node::SelectStmt(select)) = statement.stmt.as_ref().and_then(|s| s.node.as_ref())
    else {
        return None;
    };
    let [target] = select.target_list.as_slice() else {
        return None;
    };
    let Some(Node::ResTarget(target)) = target.node.as_ref() else {
        return None;
    };
    let Some(Node::TypeCast(cast)) = target.val.as_ref().and_then(|val| val.node.as_ref()) else {
        return None;
    };
    let is_null_constant = matches!(
        cast.arg.as_ref().and_then(|arg| arg.node.as_ref()),
        Some(Node::AConst(constant)) if constant.isnull
    );
    is_null_constant.then_some(cast.type_name.as_ref()?)
}

/// None when the scanner of PostgreSQL cannot read `text`.
fn closes_a_parenthesis_it_did_not_open(text: &str) -> Option<bool> {
    let mut depth = 0i32;
    for token in pg_query::scan(text).ok()?.tokens {
        match token.token() {
            Token::Ascii40 => depth += 1,
            Token::Ascii41 => depth -= 1,
            _ => {}
        }
        if depth < 0 {
            return Some(true);
        }
    }
    Some(false)
}

fn names_pg_catalog(text: &str) -> bool {
    let text = text.trim_start();
    let text = text.strip_prefix('"').unwrap_or(text);
    text.get(.."pg_catalog".len())
        .is_some_and(|schema| schema.eq_ignore_ascii_case("pg_catalog"))
}

/// The parts of `type_name`, which the text `text` wrote.
fn written_type_name(type_name: &TypeName, text: &str) -> Result<WrittenTypeName, ParseError> {
    let mut names: Vec<String> = type_name
        .names
        .iter()
        .map(|name| match name.node.as_ref() {
            Some(Node::String(name)) => name.sval.clone(),
            other => unreachable!("the grammar gives a type name of strings, not {other:?}"),
        })
        .collect();
    // DeconstructQualifiedName.
    let (catalog, schema, name) = match names.len() {
        1 => (None, None, names.remove(0)),
        2 => {
            let name = names.remove(1);
            (None, Some(names.remove(0)), name)
        }
        3 => {
            let name = names.remove(2);
            let schema = names.remove(1);
            (Some(names.remove(0)), Some(schema), name)
        }
        _ => {
            return Err(ParseError::sqlstate(
                ERRCODE_SYNTAX_ERROR,
                format!(
                    "improper qualified name (too many dotted names): {}",
                    names.join(".")
                ),
            ))
        }
    };
    let modifiers = type_name
        .typmods
        .iter()
        .map(|modifier| match modifier.node.as_ref() {
            Some(Node::AConst(constant)) => match constant.val.as_ref() {
                Some(a_const::Val::Ival(integer)) => Some(i64::from(integer.ival)),
                _ => None,
            },
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
        // FIXME(pg-type-name): typenameTypeMod also passes a modifier that is
        // a string, a float or an identifier to the typmodin function of the
        // type, as text. No built-in type takes one.
        .ok_or_else(|| {
            ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("a type modifier that is not an integer is not supported: \"{text}\""),
            )
        })?;
    let array_dimensions = u32::try_from(type_name.array_bounds.len())
        .expect("the grammar gives fewer array bounds than u32::MAX");
    Ok(WrittenTypeName {
        catalog,
        schema,
        name,
        modifiers,
        array_dimensions,
    })
}

#[cfg(test)]
mod tests {
    use super::{parse_type_name, TypeNameError, WrittenTypeName};

    fn written(
        schema: Option<&str>,
        name: &str,
        modifiers: &[i64],
        dimensions: u32,
    ) -> WrittenTypeName {
        WrittenTypeName {
            catalog: None,
            schema: schema.map(str::to_string),
            name: name.to_string(),
            modifiers: modifiers.to_vec(),
            array_dimensions: dimensions,
        }
    }

    #[test]
    fn sql_spellings_become_the_names_of_pg_type() {
        for (text, expected) in [
            ("integer", written(None, "int4", &[], 0)),
            ("INT", written(None, "int4", &[], 0)),
            ("smallint", written(None, "int2", &[], 0)),
            ("boolean", written(None, "bool", &[], 0)),
            ("double precision", written(None, "float8", &[], 0)),
            ("character varying(4)", written(None, "varchar", &[4], 0)),
            ("numeric(10, 2)", written(None, "numeric", &[10, 2], 0)),
            (
                "timestamp with time zone",
                written(None, "timestamptz", &[], 0),
            ),
            ("int[]", written(None, "int4", &[], 1)),
            ("int4", written(None, "int4", &[], 0)),
            (
                "pg_catalog.int4",
                written(Some("pg_catalog"), "int4", &[], 0),
            ),
            (
                " PG_CATALOG.int4",
                written(Some("pg_catalog"), "int4", &[], 0),
            ),
            (
                "\"pg_catalog\".int4",
                written(Some("pg_catalog"), "int4", &[], 0),
            ),
            ("public.int4", written(Some("public"), "int4", &[], 0)),
            ("tinyint", written(None, "tinyint", &[], 0)),
        ] {
            assert_eq!(parse_type_name(text).unwrap(), expected, "{text}");
        }
    }

    #[test]
    fn quoted_name_is_kept_as_written() {
        assert_eq!(
            parse_type_name("\"integer\"").unwrap(),
            written(None, "integer", &[], 0)
        );
        assert_eq!(
            parse_type_name("\"INT4\"").unwrap(),
            written(None, "INT4", &[], 0)
        );
    }

    /// The texts that PostgreSQL's grammar refuses, and the soft errors of
    /// `typeStringToTypeName`.
    #[test]
    fn text_that_is_not_one_type_name_is_refused() {
        let error = |text: &str| match parse_type_name(text) {
            Err(TypeNameError::Invalid(error)) => ("soft", error.to_string()),
            Err(TypeNameError::Hard(error)) => ("hard", error.to_string()),
            Ok(written) => panic!("{text} is {written:?}"),
        };
        for text in ["", "  \t", "setof int4"] {
            let expected = ("soft", format!("invalid type name \"{text}\""));
            assert_eq!(error(text), expected, "{text}");
        }
        for text in [
            "int4), (1",
            "int4) FROM t --",
            "int4) --",
            "int4) GROUP BY (1",
            "int4) HAVING (true",
            "int4) OFFSET (1",
            "int4) WINDOW w AS (",
            "int4); SELECT (1",
        ] {
            let expected = ("hard", format!("invalid type name \"{text}\""));
            assert_eq!(error(text), expected, "{text}");
        }
        // The error of the grammar, as for a statement.
        let (kind, message) = error("int4 x");
        assert_eq!(kind, "hard");
        assert!(
            message.ends_with("syntax error at or near \"x\""),
            "{message}"
        );
        assert_eq!(
            error("a.b.c.d"),
            (
                "hard",
                "improper qualified name (too many dotted names): a.b.c.d".to_string()
            )
        );
    }

    #[test]
    fn a_name_of_three_parts_names_a_database() {
        let written = parse_type_name("db.s.t").unwrap();
        assert_eq!(written.catalog.as_deref(), Some("db"));
        assert_eq!(written.schema.as_deref(), Some("s"));
        assert_eq!(written.name, "t");
    }
}
