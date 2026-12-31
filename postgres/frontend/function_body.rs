//! Returns the body of an SQL function, which core puts in place of each call.
//! Example: `bit_length('ab'::text)` runs the body `RETURN (octet_length($1) * 8)`.
//! A body that reads tables becomes a scalar subquery.

use crate::typing::Oid;
use turso_core::dialect::SqlFunctionBody;
use turso_core::{ast, Result};
use turso_pg_catalog::PgProc;
use turso_pg_parser::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED;

use crate::error::{not_supported, sql_parse_error, sqlstate_error};
use crate::type_catalog::PgCatalog;

/// The `sql` language.
const SQLLANGUAGE_ID: Oid = 14;

/// [turso_core::dialect::DialectTyper::sql_function_body]: returns the expression that the
/// body of `function` selects, with `$n` for parameter n.
pub(crate) fn sql_body(
    catalog: &PgCatalog,
    function: ast::FunctionId,
) -> Result<Option<SqlFunctionBody>> {
    if let Some(function) = catalog.sql_function(function.0) {
        // FIXME(pg-plpgsql): PostgreSQL refuses a call of a trigger function when the call runs,
        // so a call that does not run, as in `SELECT f() WHERE false`, gives no error. tursopg
        // puts the body of a function in place of each call when it prepares the statement,
        // and a trigger function has no such body, so it refuses each call. A PL/pgSQL executor
        // that runs a call of a function would replace this.
        let Some(body) = function.definition.sql_body() else {
            return Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "trigger functions can only be called as triggers",
                None,
            ));
        };
        return Ok(Some(SqlFunctionBody {
            name: function.name.clone(),
            body: body.clone(),
        }));
    }
    let Some(row) = PgProc::by_oid(function.0) else {
        return Ok(None);
    };
    if row.prolang != SQLLANGUAGE_ID {
        return Ok(None);
    }
    let translator = turso_pg_parser::translator::PostgreSQLTranslator::for_built_in_function();
    let body = match built_in_body(row) {
        BuiltInBody::Select(source) => translator.translate_function_body(source),
        // `RETURN expr` is `SELECT expr`.
        BuiltInBody::Return(expr) => translator.translate_function_body(&format!("SELECT {expr}")),
        BuiltInBody::Atomic(statements) => {
            if row.proretset {
                // FIXME(pg-fmgr-sql): a set-returning function returns each row of its last
                // statement. The typer refuses such a call before here ([has_sql_source]).
                return Err(not_supported(format!(
                    "a call of the SQL function {} that returns a set",
                    row.proname
                )));
            }
            if row.provolatile == 'v' {
                // Workaround: a volatile function needs a new snapshot per statement, and a
                // subquery uses the caller's. No volatile pg_catalog function has such a body.
                // FIXME(pg-fmgr-sql): an SQL function executor replaces this.
                return Err(not_supported(format!(
                    "a call of the volatile SQL function {} whose body reads a table",
                    row.proname
                )));
            }
            translator.translate_function_query(statements)
        }
        BuiltInBody::Tree => {
            // FIXME(pg-fmgr-sql): the body is only a stored query tree, which we cannot read. No
            // pg_catalog function has one. The typer refuses the call before here
            // ([has_sql_source]).
            return Err(not_supported(format!(
                "a call of the SQL function {} whose body is a query tree",
                row.proname
            )));
        }
    }
    .map_err(sql_parse_error)?;
    Ok(Some(SqlFunctionBody {
        name: row.proname.to_string(),
        body,
    }))
}

/// The body forms of a built-in SQL function.
enum BuiltInBody {
    /// A query in pg_proc.prosrc.
    Select(&'static str),
    /// `RETURN expr`.
    Return(&'static str),
    /// `BEGIN ATOMIC ... END`.
    Atomic(&'static str),
    /// A body that the catalog has only as a query tree.
    Tree,
}

/// The body of the built-in SQL function `row`.
fn built_in_body(row: &PgProc) -> BuiltInBody {
    if row.prosqlbody.is_none() {
        return BuiltInBody::Select(row.prosrc);
    }
    let Some(text) = turso_pg_catalog::sql_body_text(row.oid) else {
        assert_ne!(
            row.pronamespace,
            turso_pg_catalog::PG_CATALOG_NAMESPACE,
            "the generated catalog has the body of each SQL function of pg_catalog"
        );
        return BuiltInBody::Tree;
    };
    if let Some(expr) = text.strip_prefix("RETURN ") {
        return BuiltInBody::Return(expr);
    }
    let Some(statements) = text
        .strip_prefix("BEGIN ATOMIC")
        .and_then(|text| text.strip_suffix("END"))
    else {
        panic!("the body of {} is RETURN or BEGIN ATOMIC", row.proname);
    };
    BuiltInBody::Atomic(statements)
}

/// Whether `function` is a built-in SQL function whose body [sql_body] can read.
pub(crate) fn has_sql_source(function: Oid) -> bool {
    PgProc::by_oid(function).is_some_and(|row| {
        row.prolang == SQLLANGUAGE_ID
            && match built_in_body(row) {
                BuiltInBody::Select(_) | BuiltInBody::Return(_) => true,
                BuiltInBody::Atomic(_) => !row.proretset,
                BuiltInBody::Tree => false,
            }
    })
}
