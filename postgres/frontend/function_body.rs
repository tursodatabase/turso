//! The body of a function written in SQL, which name binding puts in place
//! of a call of the function: the expression that PostgreSQL's planner
//! inlines (inline_function in clauses.c), or the scalar subquery that
//! gives what PostgreSQL's executor of SQL functions returns (fmgr_sql in
//! functions.c) for a body that reads tables.

use crate::typing::Oid;
use turso_core::dialect::SqlBody;
use turso_core::{ast, Result};
use turso_pg_catalog::PgProc;

use crate::error::{not_supported, sql_parse_error};
use crate::type_catalog::PgCatalog;

/// `pg_language.oid` of the language `sql`.
const SQLLANGUAGE_ID: Oid = 14;

/// [turso_core::dialect::DialectTyper::sql_function_body] for the PostgreSQL
/// frontend: the expression that the body of the SQL function `function`
/// selects, with parameter n as the numbered parameter n.
pub(crate) fn sql_body(catalog: &PgCatalog, function: ast::FunctionId) -> Result<Option<SqlBody>> {
    if let Some(function) = catalog.sql_function(function.0) {
        return Ok(Some(SqlBody {
            name: function.name.clone(),
            body: function.definition.body().clone(),
        }));
    }
    let Some(row) = PgProc::by_oid(function.0) else {
        return Ok(None);
    };
    if row.prolang != SQLLANGUAGE_ID {
        return Ok(None);
    }
    let translator = turso_pg_parser::translator::PostgreSQLTranslator::new();
    // FIXME(pg-search-path): PostgreSQL bound the names of a built-in body
    // when initdb created the function, with the search path pg_catalog.
    // Name binding binds the body with the search path of the calling
    // statement. Today both find the objects of pg_catalog: CREATE FUNCTION
    // refuses the name and number of parameters of a built-in function, and
    // the typer looks in pg_catalog before the schemas of the search path
    // also when the search path names pg_catalog later. A hook of the
    // statement typer that binds the body with the search path pg_catalog
    // replaces this.
    let body = match built_in_body(row) {
        BuiltInBody::Select(source) => translator.translate_function_body(source),
        // PostgreSQL's transformReturnStmt makes of `RETURN expr` the query
        // tree of `SELECT expr`.
        BuiltInBody::Return(expr) => translator.translate_function_body(&format!("SELECT {expr}")),
        BuiltInBody::Atomic(statements) => {
            if row.proretset {
                // FIXME(pg-fmgr-sql): the executor of SQL functions gives
                // each row of the last statement of a function that
                // returns a set (ts_debug). The typer refuses a call of
                // such a function before this point ([has_sql_source]).
                return Err(not_supported(format!(
                    "a call of the SQL function {} that returns a set",
                    row.proname
                )));
            }
            if row.provolatile == 'v' {
                // Workaround for the missing executor of SQL functions,
                // which gives each statement of a volatile function a new
                // snapshot. That snapshot sees the changes that the calling
                // statement made before the call. A subquery of the calling
                // statement reads with the snapshot of that statement, as
                // the body of a stable or immutable function does. No
                // function of pg_catalog with such a body is volatile.
                // FIXME(pg-fmgr-sql): the executor of SQL functions
                // replaces this.
                return Err(not_supported(format!(
                    "a call of the volatile SQL function {} whose body reads a table",
                    row.proname
                )));
            }
            translator.translate_function_query(statements)
        }
        BuiltInBody::Tree => {
            // FIXME(pg-fmgr-sql): the body of this function is only a
            // stored query tree (pg_proc.prosqlbody), which the frontend
            // cannot read. Such a function is not in pg_catalog: initdb
            // makes it from a file other than system_functions.sql, such
            // as information_schema.sql. The typer refuses a call of the
            // function before this point ([has_sql_source]).
            return Err(not_supported(format!(
                "a call of the SQL function {} whose body is a query tree",
                row.proname
            )));
        }
    }
    .map_err(sql_parse_error)?;
    Ok(Some(SqlBody {
        name: row.proname.to_string(),
        body,
    }))
}

/// The forms of the body of a built-in function written in SQL.
enum BuiltInBody {
    /// The text of a query in pg_proc.prosrc.
    Select(&'static str),
    /// The expression of a body `RETURN expr` of the SQL standard.
    Return(&'static str),
    /// The statements of a body `BEGIN ATOMIC ... END` of the SQL standard.
    Atomic(&'static str),
    /// A body of the SQL standard that the catalog has only as a query tree.
    Tree,
}

/// The body of `row`, a built-in function written in SQL. A row of
/// pg_catalog with a prosqlbody has the text of its body in
/// `PG_PROC_SQL_BODIES`, which [turso_pg_catalog::sql_body_text] reads.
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

/// Whether `function` is a built-in function written in SQL whose body
/// [sql_body] reads: a query in pg_proc.prosrc, a body `RETURN expr`, or a
/// body `BEGIN ATOMIC ... END` of a function that returns no set.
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
