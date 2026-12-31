//! Statements about objects that only the dialect's catalog knows, such as the functions and the
//! types that users define. The engine does not store these objects.

use std::sync::Arc;

use crate::ast;
use crate::{
    dialect::{CatalogEffect, CmdContext},
    translate::{
        emitter::Resolver, expr::check_typed_sql_function_body, schema::emit_schema_cookie,
    },
    vdbe::builder::ProgramBuilder,
    Connection, Result, MAIN_DB_ID,
};

/// A statement that only the dialect's catalog knows ([ast::Stmt::DialectCatalog]).
pub(super) fn translate_dialect_catalog(
    statement: &ast::DialectStatement,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let cmd_context = CmdContext::new(connection, resolver, MAIN_DB_ID);
    let effect = resolver.catalog.dialect.catalog().emit_dialect_statement(
        program,
        &cmd_context,
        statement,
    )?;
    match effect {
        CatalogEffect::ChangesCatalog => {
            program.begin_write_on_database(MAIN_DB_ID, resolver)?;
            emit_schema_cookie(resolver, program);
        }
        CatalogEffect::ChangesNothing => {}
    }
    Ok(())
}

/// Binds and types the body of a new SQL function with the declared types.
pub(crate) fn check_sql_function_body(
    body: &ast::Expr,
    types: &ast::FunctionTypes,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    // Each call types the text of the body again, so `SELECT 'today'::date` in it is the
    // day of the call.
    resolver.typing.with_clock(Some(connection), || {
        check_typed_sql_function_body(body, types, resolver)
    })
}
