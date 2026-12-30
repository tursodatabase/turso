//! The statements that core carries to the frontend's catalog without looking into them.
//!
//! The frontend only parses such a statement. The catalog looks up its names and checks it in
//! [`CatalogStatement::emit`], which core calls each time it compiles the statement. So the checks
//! see the schema that the bytecode changes. When another connection changes the schema before
//! the statement gets the write lock, core compiles the statement again.

use turso_core::{ast, CatalogEffect, CmdContext, ProgramBuilder};
use turso_pg_parser::extension_stmt::PgExtensionStmt;
use turso_pg_parser::type_stmt::PgTypeStmt;

/// A parsed statement about an object that only the frontend's catalog knows.
pub(crate) enum CatalogStatement {
    Extension(PgExtensionStmt),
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
            Self::Extension(stmt) => {
                crate::extension_catalog::emit_extension_statement(program, ctx, stmt)
            }
            Self::Type(stmt) => crate::user_types::emit_type_statement(program, ctx, stmt, sql),
        }
    }
}
