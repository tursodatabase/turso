//! `CREATE FUNCTION` and `DROP FUNCTION` of functions that users define, and
//! `CREATE TRIGGER` and `DROP TRIGGER` of the triggers that run them. The
//! engine does not store such functions and triggers: the dialect's catalog
//! does, and a catalog that stores none refuses the statements.

use std::sync::Arc;

use crate::ast;
use crate::{
    dialect::{CatalogCmd, CmdContext, CreateFunction, DropFunction},
    translate::{catalog::check_sql_function_body, emitter::Resolver, schema::emit_schema_cookie},
    vdbe::builder::ProgramBuilder,
    Connection, Result, MAIN_DB_ID,
};

/// `CREATE [OR REPLACE] FUNCTION`. Fails when the engine cannot compile
/// `inlined_expression` in place of a call, so the catalog stores no
/// function that every call of would fail.
#[expect(clippy::too_many_arguments)]
pub(super) fn translate_create_function(
    or_replace: bool,
    name: &ast::QualifiedName,
    argument_count: usize,
    inlined_expression: Option<&ast::Expr>,
    sql: &str,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    if let Some(expression) = inlined_expression {
        check_sql_function_body(
            name.name.as_str(),
            expression,
            &*resolver.catalog.dialect,
            resolver.catalog.symbol_table,
        )?;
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

/// Functions and the triggers that run them are objects of the main
/// database, which the dialect's catalog stores in the statement's
/// transaction.
pub(super) fn translate_function_cmd(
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
