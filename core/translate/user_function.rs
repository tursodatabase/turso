//! `CREATE FUNCTION` and `DROP FUNCTION` of functions that users define. The
//! engine does not store such functions: the dialect's catalog does, and a
//! catalog that stores none refuses the statements.

use std::sync::Arc;

use crate::ast;
use crate::{
    dialect::{CatalogCmd, CatalogEffect, CmdContext, CreateFunction, DropFunction},
    translate::{
        emitter::Resolver, expr::check_typed_sql_function_body, schema::emit_schema_cookie,
    },
    vdbe::builder::ProgramBuilder,
    Connection, Result, MAIN_DB_ID,
};

/// `CREATE [OR REPLACE] FUNCTION`. With `types`, the inlined expression is first bound and
/// typed with the declared types, as PostgreSQL does with check_function_bodies on. A function
/// without an inlined expression has nothing to check: the frontend refuses each call of it.
#[expect(clippy::too_many_arguments)]
pub(super) fn translate_create_function(
    or_replace: bool,
    name: &ast::QualifiedName,
    argument_count: usize,
    inlined_expression: Option<&ast::Expr>,
    types: Option<&ast::FunctionTypes>,
    sql: &str,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    if let Some(types) = types {
        crate::turso_assert_eq!(
            types.parameters.len(),
            argument_count,
            "the statement declares the type of each parameter"
        );
        if let Some(expression) = inlined_expression {
            check_sql_function_body(expression, types, resolver, connection)?;
        }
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
pub(super) fn translate_drop_function(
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
