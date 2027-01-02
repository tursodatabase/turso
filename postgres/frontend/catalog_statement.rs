//! The statements that core carries to the frontend's catalog without looking into them.
//!
//! The frontend only parses such a statement. The catalog looks up its names and checks it in
//! [`CatalogStatement::emit`], which core calls each time it compiles the statement. So the checks
//! see the schema that the bytecode changes. When another connection changes the schema before
//! the statement gets the write lock, core compiles the statement again.

use turso_core::{ast, CatalogEffect, CmdContext, ProgramBuilder};
use turso_pg_parser::extension_stmt::PgExtensionStmt;
use turso_pg_parser::translator::{PgCreateFunctionStmt, PgDropFunctionStmt};
use turso_pg_parser::triggers::{PgCreateTriggerStmt, PgDropTriggerStmt};
use turso_pg_parser::type_stmt::PgTypeStmt;

use crate::{extension_catalog, function_catalog, triggers, user_types};

/// A parsed statement about an object that only the frontend's catalog knows.
pub(crate) enum CatalogStatement {
    CreateFunction(Box<PgCreateFunctionStmt>),
    DropFunction(PgDropFunctionStmt),
    Extension(PgExtensionStmt),
    CreateTrigger(PgCreateTriggerStmt),
    DropTrigger(PgDropTriggerStmt),
    Type(PgTypeStmt),
}

impl CatalogStatement {
    /// The engine's statement for this statement with the text `sql`.
    pub(crate) fn into_stmt(self, sql: String) -> ast::Stmt {
        ast::Stmt::DialectCatalog(ast::DialectStatement::new(sql, self))
    }

    /// Checks the statement and emits the bytecode that writes the catalog rows. `sql` is the text
    /// of the statement.
    pub(crate) fn emit(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        sql: &str,
    ) -> turso_core::Result<CatalogEffect> {
        match self {
            Self::CreateFunction(stmt) => {
                function_catalog::emit_create_function(program, ctx, stmt)?;
                Ok(CatalogEffect::ChangesCatalog)
            }
            Self::DropFunction(stmt) => function_catalog::emit_drop_function(program, ctx, stmt),
            Self::Extension(stmt) => {
                extension_catalog::emit_extension_statement(program, ctx, stmt)
            }
            Self::CreateTrigger(stmt) => {
                triggers::emit_create(program, ctx, stmt)?;
                Ok(CatalogEffect::ChangesCatalog)
            }
            Self::DropTrigger(stmt) => triggers::emit_drop(program, ctx, stmt),
            Self::Type(stmt) => user_types::emit_type_statement(program, ctx, stmt, sql),
        }
    }
}

#[cfg(test)]
mod tests {
    use turso_pg_parser::translator::{frontend_stmt, FrontendStmt};

    use super::*;
    use crate::error::sqlstate;
    use crate::PgConnection;

    const REPLACE: &str =
        "CREATE OR REPLACE FUNCTION f(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x * 1000'";

    /// Core prepares `sql` on a connection that ran `before`. Then another connection runs
    /// `meanwhile`, and then `sql` runs. Returns the first connection, and the SQLSTATE of the
    /// error of `sql`.
    fn run_after_a_change(
        before: &[&str],
        sql: &str,
        meanwhile: &[&str],
    ) -> (PgConnection, Option<String>) {
        let (_, db) = crate::open_database(
            ":memory:",
            None,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        for sql in before {
            conn.execute(*sql).unwrap();
        }
        let mut stmt = conn.inner().prepare_ast_stmt(catalog_stmt(sql)).unwrap();
        let other = PgConnection::connect(&db).unwrap();
        for sql in meanwhile {
            other.execute(*sql).unwrap();
        }
        let result = stmt.run_ignore_rows();
        (conn, result.err().map(|error| sqlstate(&error).to_string()))
    }

    fn catalog_stmt(sql: &str) -> ast::Stmt {
        let parse_result = turso_pg_parser::parse(sql).unwrap();
        let stmt = match frontend_stmt(sql, &parse_result).unwrap() {
            Some(FrontendStmt::CreateFunction(stmt)) => CatalogStatement::CreateFunction(stmt),
            Some(FrontendStmt::DropFunction(stmt)) => CatalogStatement::DropFunction(stmt),
            Some(FrontendStmt::CreateTrigger(stmt)) => CatalogStatement::CreateTrigger(stmt),
            Some(FrontendStmt::DropTrigger(stmt)) => CatalogStatement::DropTrigger(stmt),
            _ => unreachable!("the tests are about functions and triggers"),
        };
        stmt.into_stmt(sql.to_string())
    }

    fn count(conn: &PgConnection, from: &str) -> i64 {
        let rows = conn
            .prepare(format!("SELECT count(*) FROM {from}"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        rows[0][0].as_int().unwrap()
    }

    #[test]
    fn replace_function_sees_a_new_index_that_uses_the_function() {
        let (conn, error) = run_after_a_change(
            &[
                "CREATE TABLE t (a int)",
                "INSERT INTO t VALUES (5)",
                "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x + 1'",
            ],
            REPLACE,
            &["CREATE INDEX i ON t (f(a))"],
        );

        assert_eq!(error.as_deref(), Some("0A000"));
        // The index has the keys that the function computes.
        assert_eq!(count(&conn, "t WHERE f(a) = 6"), 1);
        conn.execute("DELETE FROM t WHERE a = 5").unwrap();
    }

    #[test]
    fn replace_function_sees_a_new_function_of_another_role() {
        let (conn, error) = run_after_a_change(
            &[
                "CREATE ROLE alice",
                "CREATE ROLE bob",
                "GRANT CREATE ON SCHEMA public TO alice",
                "GRANT CREATE ON SCHEMA public TO bob",
                "SET ROLE alice",
            ],
            REPLACE,
            &[
                "SET ROLE bob",
                "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1'",
            ],
        );

        assert_eq!(error.as_deref(), Some("42501"));
        assert_eq!(count(&conn, "generate_series(1, 1) x WHERE f(x) = 2"), 1);
    }

    #[test]
    fn create_function_sees_that_the_schema_lost_a_type() {
        let create = "CREATE FUNCTION f(m mood) RETURNS int LANGUAGE sql AS 'SELECT 1'";
        let mood = "CREATE TYPE mood AS ENUM ('ok')";
        let (conn, error) = run_after_a_change(&[mood], create, &["DROP TYPE mood"]);

        assert_eq!(error.as_deref(), Some("42704"));
        conn.execute(mood).unwrap();
        conn.execute(create).unwrap();
        conn.execute("DROP FUNCTION f(mood)").unwrap();
    }

    #[test]
    fn create_function_sees_that_the_role_lost_a_privilege() {
        let (_, error) = run_after_a_change(
            &[
                "CREATE ROLE alice",
                "GRANT CREATE ON SCHEMA public TO alice",
                "SET ROLE alice",
            ],
            REPLACE,
            &["REVOKE CREATE ON SCHEMA public FROM alice"],
        );

        assert_eq!(error.as_deref(), Some("42501"));
    }

    #[test]
    fn drop_function_if_exists_drops_a_new_function() {
        let (conn, error) = run_after_a_change(&[], "DROP FUNCTION IF EXISTS f(int)", &[REPLACE]);

        assert_eq!(error, None);
        assert_eq!(count(&conn, "pg_proc WHERE proname = 'f'"), 0);
    }

    #[test]
    fn drop_function_sees_a_new_table_that_uses_the_function() {
        let (conn, error) = run_after_a_change(
            &["CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'"],
            "DROP FUNCTION f()",
            &["CREATE TABLE t (a int DEFAULT public.f())"],
        );

        assert_eq!(error.as_deref(), Some("2BP01"));
        conn.execute("INSERT INTO t DEFAULT VALUES").unwrap();
    }

    const KEEP: &str = "CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql \
                        AS 'BEGIN RETURN NEW; END'";
    const TRIGGER: &str =
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION keep()";

    #[test]
    fn drop_function_sees_a_new_trigger_that_executes_the_function() {
        let (conn, error) = run_after_a_change(
            &["CREATE TABLE t (a int)", KEEP],
            "DROP FUNCTION keep()",
            &[TRIGGER],
        );

        assert_eq!(error.as_deref(), Some("2BP01"));
        assert_eq!(count(&conn, "pg_trigger"), 1);
    }

    #[test]
    fn create_trigger_sees_that_the_schema_lost_the_function() {
        let (conn, error) = run_after_a_change(
            &["CREATE TABLE t (a int)", KEEP],
            TRIGGER,
            &["DROP FUNCTION keep()"],
        );

        assert_eq!(error.as_deref(), Some("42883"));
        assert_eq!(count(&conn, "pg_trigger"), 0);
    }

    #[test]
    fn drop_trigger_sees_that_the_table_has_a_new_owner() {
        let (conn, error) = run_after_a_change(
            &[
                "CREATE TABLE t (a int)",
                KEEP,
                TRIGGER,
                "CREATE ROLE alice",
                "ALTER TABLE t OWNER TO alice",
                "SET ROLE alice",
            ],
            "DROP TRIGGER tr ON t",
            &["CREATE ROLE bob", "ALTER TABLE t OWNER TO bob"],
        );

        assert_eq!(error.as_deref(), Some("42501"));
        assert_eq!(count(&conn, "pg_trigger"), 1);
    }
}
