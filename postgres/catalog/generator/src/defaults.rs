//! The argument defaults of the built-in functions, from `system_functions.sql`.
//!
//! `genbki.pl` does not read that file, so `postgres.bki` has no default
//! for any argument. PostgreSQL's `initdb` runs the file after it loads
//! `postgres.bki`, and its `CREATE OR REPLACE FUNCTION` statements give
//! the defaults. This module reads those statements and sets
//! `pronargdefaults` and `proargdefaults` in the rows of `pg_proc`.
//!
//! `proargdefaults` holds the expressions of the defaults as the file
//! writes them, separated by `, `, in the order of the arguments that have
//! a default. PostgreSQL stores each expression after it coerced it to the
//! type of its argument.
//!
//! The rows of `initdb.bki` have the defaults as PostgreSQL stored them,
//! which is an expression tree. This module replaces the tree with the
//! expressions of the file, and checks that the number of defaults is the
//! same.

use crate::bki::{Catalog, Token};

pub(crate) const CREATE: &str = "CREATE OR REPLACE FUNCTION";

/// The type names of SQL that `pg_type` names differently.
const TYPE_ALIASES: [(&str, &str); 7] = [
    ("integer", "int4"),
    ("int", "int4"),
    ("smallint", "int2"),
    ("bigint", "int8"),
    ("boolean", "bool"),
    ("double precision", "float8"),
    ("real", "float4"),
];

pub(crate) struct Signature {
    pub(crate) name: String,
    /// The types of the arguments that are in `proargtypes`, as written.
    pub(crate) input_types: Vec<String>,
    pub(crate) defaults: Vec<String>,
}

/// Sets the argument defaults of the rows of `pg_proc` that the file gives
/// a default to.
pub(crate) fn apply(catalogs: &mut [Catalog], system_functions: &str) -> Result<(), String> {
    let type_oids = type_oids(catalogs)?;
    let proc = catalogs
        .iter_mut()
        .find(|catalog| catalog.name == "pg_proc")
        .ok_or("the file has no pg_proc")?;
    let column = |name: &str| {
        proc.columns
            .iter()
            .position(|column| column.name == name)
            .ok_or_else(|| format!("pg_proc has no column {name}"))
    };
    let (name, argtypes, count, defaults) = (
        column("proname")?,
        column("proargtypes")?,
        column("pronargdefaults")?,
        column("proargdefaults")?,
    );

    // The name and the argument types of each function that got its
    // defaults.
    let mut done: Vec<(String, String)> = Vec::new();
    for signature in signatures(system_functions)? {
        let wanted: Vec<String> = signature
            .input_types
            .iter()
            .map(|type_name| type_oid(&type_oids, type_name).map(|oid| oid.to_string()))
            .collect::<Result<_, _>>()?;
        let wanted = wanted.join(" ");
        let function = (signature.name.clone(), wanted.clone());
        if done.contains(&function) {
            return Err(format!("{} has defaults already", signature.name));
        }
        done.push(function);
        let mut rows = proc
            .rows
            .iter_mut()
            .filter(|row| row[name].text() == signature.name && row[argtypes].text() == wanted);
        let row = rows.next().ok_or_else(|| {
            format!(
                "{}({}) has no row in pg_proc",
                signature.name,
                signature.input_types.join(", ")
            )
        })?;
        if rows.next().is_some() {
            return Err(format!(
                "{}({}) has two rows in pg_proc",
                signature.name,
                signature.input_types.join(", ")
            ));
        }
        let new_count = signature.defaults.len().to_string();
        let new_defaults = Token::Quoted(signature.defaults.join(", "));
        // A row of `postgres.bki` has no defaults. A row of `initdb.bki`
        // has those that PostgreSQL stored, as an expression tree, and
        // their number is the number of the defaults of the file.
        if !row[defaults].is_null() && row[count].text() != new_count {
            return Err(format!(
                "{} has {} defaults in pg_proc and {new_count} in the file",
                signature.name,
                row[count].text()
            ));
        }
        row[count] = Token::Bare(new_count);
        row[defaults] = new_defaults;
    }
    // A function that `initdb` gives defaults in another file would keep
    // them as an expression tree.
    for row in &proc.rows {
        let function = (
            row[name].text().to_string(),
            row[argtypes].text().to_string(),
        );
        if !row[defaults].is_null() && !done.contains(&function) {
            return Err(format!(
                "{} has defaults in pg_proc and none in the file",
                function.0
            ));
        }
    }
    Ok(())
}

pub(crate) fn type_oids(catalogs: &[Catalog]) -> Result<Vec<(String, u32)>, String> {
    let types = catalogs
        .iter()
        .find(|catalog| catalog.name == "pg_type")
        .ok_or("the file has no pg_type")?;
    let position = |name: &str| {
        types
            .columns
            .iter()
            .position(|column| column.name == name)
            .ok_or_else(|| format!("pg_type has no column {name}"))
    };
    let (oid, name) = (position("oid")?, position("typname")?);
    types
        .rows
        .iter()
        .map(|row| {
            let value = row[oid].text();
            let oid = value
                .parse()
                .map_err(|_| format!("pg_type has the oid {value}"))?;
            Ok((row[name].text().to_string(), oid))
        })
        .collect()
}

pub(crate) fn type_oid(type_oids: &[(String, u32)], written: &str) -> Result<u32, String> {
    let (element, is_array) = match written.strip_suffix("[]") {
        Some(element) => (element.trim(), true),
        None => (written, false),
    };
    let element = TYPE_ALIASES
        .iter()
        .find(|(alias, _)| *alias == element)
        .map_or(element, |(_, typname)| typname);
    let typname = if is_array {
        format!("_{element}")
    } else {
        element.to_string()
    };
    let mut found = type_oids.iter().filter(|(name, _)| *name == typname);
    match (found.next(), found.next()) {
        (Some((_, oid)), None) => Ok(*oid),
        _ => Err(format!("{written} is not one type of pg_type")),
    }
}

/// The signature of each function in the file that has a default.
fn signatures(system_functions: &str) -> Result<Vec<Signature>, String> {
    let text = without_comments(system_functions);
    let mut signatures = Vec::new();
    let mut rest = text.as_str();
    while let Some(start) = rest.find(CREATE) {
        rest = &rest[start + CREATE.len()..];
        let open = rest.find('(').ok_or("a function has no argument list")?;
        let name = rest[..open].trim().trim_matches('"').to_string();
        let close = matching_paren(rest, open)?;
        let arguments = &rest[open + 1..close];
        rest = &rest[close + 1..];
        if !arguments.contains("DEFAULT") {
            continue;
        }
        let mut signature = Signature {
            name,
            input_types: Vec::new(),
            defaults: Vec::new(),
        };
        for argument in split_top_level(arguments, ',') {
            read_argument(argument.trim(), &mut signature)?;
        }
        signatures.push(signature);
    }
    Ok(signatures)
}

pub(crate) fn read_argument(argument: &str, signature: &mut Signature) -> Result<(), String> {
    let (declaration, default) = match argument.split_once("DEFAULT") {
        Some((declaration, default)) => (declaration.trim(), Some(default.trim())),
        None => (argument, None),
    };
    let (mode, declaration) = match declaration.split_once(' ') {
        Some((mode @ ("IN" | "OUT" | "INOUT" | "VARIADIC"), rest)) => (mode, rest.trim()),
        _ => ("IN", declaration),
    };
    if mode == "OUT" {
        return Ok(());
    }
    let type_name = match declaration.split_once(' ') {
        Some((_, type_name)) if !is_type_name(declaration) => type_name.trim(),
        _ => declaration,
    };
    signature.input_types.push(type_name.to_string());
    if let Some(default) = default {
        if default.contains(',') {
            return Err(format!("the default {default} has a comma"));
        }
        signature.defaults.push(default.to_string());
    }
    Ok(())
}

/// Whether `text` alone is a type name rather than an argument name and a
/// type name.
fn is_type_name(text: &str) -> bool {
    !text.contains(' ') || TYPE_ALIASES.iter().any(|(alias, _)| *alias == text)
}

pub(crate) fn without_comments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("/*") {
        out.push_str(&rest[..start]);
        match rest[start..].find("*/") {
            Some(end) => rest = &rest[start + end + 2..],
            None => return out,
        }
    }
    out.push_str(rest);
    out
}

/// The position of the parenthesis that closes the one at `open`.
pub(crate) fn matching_paren(text: &str, open: usize) -> Result<usize, String> {
    let mut depth = 0;
    let mut quote = None;
    for (position, c) in text.char_indices().skip_while(|(at, _)| *at < open) {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') => {
                depth -= 1;
                if depth == 0 {
                    return Ok(position);
                }
            }
            _ => {}
        }
    }
    Err("an argument list does not end".to_string())
}

pub(crate) fn split_top_level(text: &str, separator: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0;
    let mut quote = None;
    let mut start = 0;
    for (position, c) in text.char_indices() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') => depth -= 1,
            (None, c) if c == separator && depth == 0 => {
                parts.push(&text[start..position]);
                start = position + c.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str) -> Vec<(String, Vec<String>, Vec<String>)> {
        signatures(sql)
            .unwrap()
            .into_iter()
            .map(|s| (s.name, s.input_types, s.defaults))
            .collect()
    }

    #[test]
    fn a_function_with_defaults_that_the_file_does_not_give_stops_the_generation() {
        let bki = "create pg_type 1247\n (\n oid = oid ,\n typname = name\n )\n\
                   open pg_type\ninsert ( 23 int4 )\nclose pg_type\n\
                   create pg_proc 1255\n (\n oid = oid ,\n proname = name ,\n \
                   pronargdefaults = int2 ,\n proargtypes = oidvector ,\n \
                   proargdefaults = pg_node_tree\n )\n\
                   open pg_proc\ninsert ( 1 f 0 23 _null_ )\n\
                   insert ( 2 g 1 23 '({CONST})' )\nclose pg_proc\n";
        let mut catalogs = crate::bki::parse(bki).unwrap();
        let error = apply(&mut catalogs, "").err().unwrap();
        assert_eq!(error, "g has defaults in pg_proc and none in the file");
    }

    #[test]
    fn a_function_without_a_default_is_left_alone() {
        assert!(read("CREATE OR REPLACE FUNCTION lpad(text, integer) RETURNS text").is_empty());
    }

    #[test]
    fn an_argument_has_a_mode_a_name_a_type_and_a_default() {
        let sql = "/* DEFAULT in a comment */
            CREATE OR REPLACE FUNCTION \"normalize\"(text, text DEFAULT 'NFC')
            RETURNS text;
            CREATE OR REPLACE FUNCTION f(IN a double precision DEFAULT 1.5, OUT b int,
                VARIADIC c text[] DEFAULT '{}') RETURNS int;";
        assert_eq!(
            read(sql),
            [
                (
                    "normalize".to_string(),
                    vec!["text".to_string(), "text".to_string()],
                    vec!["'NFC'".to_string()]
                ),
                (
                    "f".to_string(),
                    vec!["double precision".to_string(), "text[]".to_string()],
                    vec!["1.5".to_string(), "'{}'".to_string()]
                ),
            ]
        );
    }

    #[test]
    fn a_default_with_a_comma_stops_the_generation() {
        let sql = "CREATE OR REPLACE FUNCTION f(a text DEFAULT 'x, y') RETURNS int;";
        assert!(signatures(sql).is_err());
    }

    #[test]
    fn a_function_that_pg_proc_does_not_have_stops_the_generation() {
        let mut catalogs = crate::bki::parse(include_str!("../../upstream/postgres.bki")).unwrap();
        let sql = "CREATE OR REPLACE FUNCTION nosuchfunction(a int DEFAULT 1) RETURNS int;";
        assert!(apply(&mut catalogs, sql).is_err());
    }
}
