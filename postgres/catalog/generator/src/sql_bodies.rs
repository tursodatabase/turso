//! The bodies of the built-in functions that are written in SQL, from
//! `system_functions.sql`.
//!
//! A function of `pg_catalog` in the language `sql` has its body in
//! `prosqlbody`, as a query tree that PostgreSQL made when `initdb` ran the
//! file. The tree is PostgreSQL's internal form, which a reader outside
//! PostgreSQL cannot read. The file has the same body as SQL text:
//! `RETURN` and an expression, or `BEGIN ATOMIC`, statements and `END`.
//! This module takes that text for each such row of `pg_proc`. The rows
//! keep the tree.

use crate::bki::Catalog;
use crate::defaults::{
    matching_paren, read_argument, split_top_level, type_oid, type_oids, without_comments,
    Signature, CREATE,
};

/// `pg_language.oid` of the language `sql`.
const SQL_LANGUAGE: &str = "14";
/// `pg_namespace.oid` of `pg_catalog`.
const PG_CATALOG: &str = "11";

/// The body of the row of `pg_proc` with the oid `oid`, as the file writes
/// it.
pub(crate) struct SqlBody {
    pub(crate) oid: u32,
    pub(crate) body: String,
}

/// The body of each function of `pg_catalog` in the language `sql` that
/// has a `prosqlbody`, in the order of the oid. Fails when the file gives
/// no body for such a row, or a body for another row.
pub(crate) fn read(catalogs: &[Catalog], system_functions: &str) -> Result<Vec<SqlBody>, String> {
    let type_oids = type_oids(catalogs)?;
    let proc = catalogs
        .iter()
        .find(|catalog| catalog.name == "pg_proc")
        .ok_or("the file has no pg_proc")?;
    let column = |name: &str| {
        proc.columns
            .iter()
            .position(|column| column.name == name)
            .ok_or_else(|| format!("pg_proc has no column {name}"))
    };
    let (oid, name, namespace, language, argtypes, sqlbody) = (
        column("oid")?,
        column("proname")?,
        column("pronamespace")?,
        column("prolang")?,
        column("proargtypes")?,
        column("prosqlbody")?,
    );
    let has_sql_body = |row: &[crate::bki::Token]| {
        row[namespace].text() == PG_CATALOG
            && row[language].text() == SQL_LANGUAGE
            && !row[sqlbody].is_null()
    };

    let mut bodies = Vec::new();
    // `initdb` reads the file in single-user mode, where a semicolon at the
    // end of a line before an empty line ends a statement.
    for statement in without_comments(system_functions).split(";\n\n") {
        let Some((signature, body)) = sql_function(statement)? else {
            continue;
        };
        let wanted: Vec<String> = signature
            .input_types
            .iter()
            .map(|type_name| type_oid(&type_oids, type_name).map(|oid| oid.to_string()))
            .collect::<Result<_, _>>()?;
        let wanted = wanted.join(" ");
        let mut rows = proc.rows.iter().filter(|row| {
            row[name].text() == signature.name
                && row[argtypes].text() == wanted
                && row[namespace].text() == PG_CATALOG
        });
        let (Some(row), None) = (rows.next(), rows.next()) else {
            return Err(format!(
                "{}({}) is not one row of pg_proc",
                signature.name,
                signature.input_types.join(", ")
            ));
        };
        if !has_sql_body(row) {
            return Err(format!(
                "{} has a body in the file and no prosqlbody in pg_proc",
                signature.name
            ));
        }
        let oid = row[oid].text();
        bodies.push(SqlBody {
            oid: oid
                .parse()
                .map_err(|_| format!("pg_proc has the oid {oid}"))?,
            body,
        });
    }
    for row in proc.rows.iter().filter(|row| has_sql_body(row)) {
        if !bodies
            .iter()
            .any(|body| body.oid.to_string() == row[oid].text())
        {
            return Err(format!(
                "{} has a prosqlbody in pg_proc and no body in the file",
                row[name].text()
            ));
        }
    }
    bodies.sort_by_key(|body| body.oid);
    Ok(bodies)
}

/// The signature and the body of `statement` when it creates a function in
/// the language `sql` with a body of the SQL standard, else None.
fn sql_function(statement: &str) -> Result<Option<(Signature, String)>, String> {
    let Some(start) = statement.find(CREATE) else {
        return Ok(None);
    };
    let rest = &statement[start + CREATE.len()..];
    let open = rest.find('(').ok_or("a function has no argument list")?;
    let close = matching_paren(rest, open)?;
    let options = &rest[close + 1..];
    let mut words = options.split_whitespace();
    let is_sql = words
        .by_ref()
        .find(|word| word.eq_ignore_ascii_case("LANGUAGE"))
        .and_then(|_| words.next())
        .is_some_and(|language| language.eq_ignore_ascii_case("sql"));
    if !is_sql {
        return Ok(None);
    }
    let mut signature = Signature {
        name: rest[..open].trim().trim_matches('"').to_string(),
        input_types: Vec::new(),
        defaults: Vec::new(),
    };
    for argument in split_top_level(&rest[open + 1..close], ',') {
        read_argument(argument.trim(), &mut signature)?;
    }
    let body = ["\nRETURN ", "\nBEGIN ATOMIC"]
        .iter()
        .filter_map(|form| options.find(form))
        .min()
        .ok_or_else(|| format!("{} has no RETURN or BEGIN ATOMIC body", signature.name))?;
    let body = options[body + 1..].trim_end().trim_end_matches(';');
    Ok(Some((signature, body.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SQL: &str = "/* RETURN in a comment */
CREATE OR REPLACE FUNCTION round(numeric)
 RETURNS numeric
 LANGUAGE sql
 IMMUTABLE PARALLEL SAFE STRICT COST 1
RETURN round($1, 0);

CREATE OR REPLACE FUNCTION obj_description(oid)
 RETURNS text
 LANGUAGE sql
 STABLE PARALLEL SAFE STRICT
BEGIN ATOMIC
select description from pg_description where objoid = $1 and objsubid = 0;
END;

CREATE OR REPLACE FUNCTION
  pg_promote(wait boolean DEFAULT true, wait_seconds integer DEFAULT 60)
  RETURNS boolean STRICT VOLATILE LANGUAGE INTERNAL AS 'pg_promote'
  PARALLEL SAFE;
";

    fn bodies(sql: &str) -> Vec<(String, Vec<String>, String)> {
        without_comments(sql)
            .split(";\n\n")
            .filter_map(|statement| sql_function(statement).unwrap())
            .map(|(signature, body)| (signature.name, signature.input_types, body))
            .collect()
    }

    #[test]
    fn a_function_in_sql_has_its_body_as_the_file_writes_it() {
        assert_eq!(
            bodies(SQL),
            [
                (
                    "round".to_string(),
                    vec!["numeric".to_string()],
                    "RETURN round($1, 0)".to_string()
                ),
                (
                    "obj_description".to_string(),
                    vec!["oid".to_string()],
                    "BEGIN ATOMIC\nselect description from pg_description where objoid = $1 \
                     and objsubid = 0;\nEND"
                        .to_string()
                ),
            ]
        );
    }

    #[test]
    fn each_function_of_pg_catalog_in_sql_has_its_body() {
        let upstream = crate::tests::UPSTREAM;
        let catalogs = crate::catalogs(&upstream).unwrap();
        let bodies = read(&catalogs, upstream.system_functions).unwrap();
        // PostgreSQL 18 has 50 functions of pg_catalog in SQL. Four of them
        // have their body as text in prosrc and no prosqlbody.
        assert_eq!(bodies.len(), 46);
        let date_part = bodies.iter().find(|body| body.oid == 1384).unwrap();
        assert_eq!(
            date_part.body,
            "RETURN date_part($1, cast($2 as timestamp))"
        );
    }

    #[test]
    fn a_body_that_pg_proc_does_not_have_stops_the_generation() {
        let upstream = crate::tests::UPSTREAM;
        let catalogs = crate::catalogs(&upstream).unwrap();
        let sql = "CREATE OR REPLACE FUNCTION nosuchfunction(int) RETURNS int\n \
                   LANGUAGE sql\nRETURN 1;\n\n";
        assert!(read(&catalogs, sql).is_err());
    }
}
