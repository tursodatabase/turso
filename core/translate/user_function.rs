//! `CREATE FUNCTION` and `DROP FUNCTION` of functions that users define. The
//! engine does not store such functions: the dialect's catalog does, and a
//! catalog that stores none refuses the statements.

use std::sync::Arc;

use crate::ast;
use crate::{
    dialect::{CatalogCmd, CmdContext, CreateFunction, DropFunction},
    translate::{
        catalog::check_sql_function_body, emitter::Resolver, expr::check_typed_sql_function_body,
        schema::emit_schema_cookie,
    },
    vdbe::builder::ProgramBuilder,
    Connection, Result, MAIN_DB_ID,
};

/// `CREATE [OR REPLACE] FUNCTION`. With `types`, the body is bound and
/// typed with the declared types first, as PostgreSQL's validator of SQL
/// functions analyzes it with check_function_bodies on. With no types, it
/// fails when the engine cannot compile `body` in place of a call, so the
/// catalog stores no function that every call of would fail.
#[expect(clippy::too_many_arguments)]
pub(super) fn translate_create_function(
    or_replace: bool,
    name: &ast::QualifiedName,
    argument_count: usize,
    body: &ast::Expr,
    types: Option<&ast::FunctionTypes>,
    sql: &str,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    match types {
        Some(types) => {
            crate::turso_assert_eq!(
                types.parameters.len(),
                argument_count,
                "the statement declares the type of each parameter"
            );
            check_typed_sql_function_body(body, types, resolver)?;
        }
        None => check_sql_function_body(
            name.name.as_str(),
            body,
            &*resolver.catalog.dialect,
            resolver.catalog.symbol_table,
        )?,
    }
    let cmd = CatalogCmd::CreateFunction(CreateFunction {
        or_replace,
        name,
        argument_count,
        sql,
    });
    translate_function_cmd(&cmd, resolver, program, connection)
}

/// `DROP FUNCTION`.
pub fn translate_drop_function(
    if_exists: bool,
    functions: &[ast::FunctionSignature],
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let cmd = CatalogCmd::DropFunction(DropFunction {
        if_exists,
        functions,
    });
    translate_function_cmd(&cmd, resolver, program, connection)
}

/// A statement about an object that only the dialect's catalog knows
/// ([ast::Stmt::DialectCatalog]).
pub(super) fn translate_dialect_catalog(
    sql: &str,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let cmd = CatalogCmd::DialectCatalog(DialectCatalog { sql });
    translate_function_cmd(&cmd, resolver, program, connection)
}

/// Functions are objects of the main database, which the dialect's catalog
/// stores in the statement's transaction.
fn translate_function_cmd(
    cmd: &CatalogCmd<'_>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    program.begin_write_on_database(MAIN_DB_ID, resolver)?;
    let cmd_context = CmdContext::new(connection, resolver, MAIN_DB_ID);
    resolver
        .catalog
        .dialect
        .catalog()
        .emit(program, &cmd_context, cmd)?;
    emit_schema_cookie(resolver, program);
    Ok(())
}
