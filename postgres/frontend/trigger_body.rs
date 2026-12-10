//! The bodies of tursopg triggers.
//!
//! FIXME(pg-plpgsql): tursopg cannot run a trigger function yet. In a test
//! build, it translates `EXECUTE FUNCTION test_assign('column', 'expression',
//! ...)` into a trigger whose commands are `SELECT test_assign('column',
//! value)` (see the feature test_assign of turso_pg_parser). Each command sets
//! the column of NEW to the value, as the PL/pgSQL function test_assign of the
//! conformance tests does in PostgreSQL. A compiled PL/pgSQL function will
//! write the body in place of these commands.

use turso_core::ast;
use turso_core::schema::Trigger;
use turso_core::trigger_body::TriggerBody;
use turso_core::Result;

/// Writes the body of `trigger` into `body`. A test_assign command sets a
/// column of NEW. Any other command runs as in a SQLite trigger: the parser
/// of tursopg falls back to the parser of core, so a trigger can be in core
/// syntax.
pub(crate) fn compile_trigger_body(
    trigger: &Trigger,
    body: &mut TriggerBody<'_, '_, '_>,
) -> Result<()> {
    for command in &trigger.commands {
        #[cfg(feature = "test_assign")]
        if let Some((column, value)) = assignment(command) {
            let column = body.column(&column)?;
            body.write_new(column, value)?;
            continue;
        }
        let statement = turso_sqlite::trigger_command_statement(command, body);
        body.run(statement)?;
    }
    Ok(())
}

/// The columns of NEW that the assignments among `commands` set.
#[cfg(feature = "test_assign")]
pub(crate) fn columns_written(commands: &[ast::TriggerCmd]) -> Vec<ast::Name> {
    commands
        .iter()
        .filter_map(|command| assignment(command).map(|(column, _)| column))
        .collect()
}

/// The columns of NEW that `commands` set. Only a test build creates
/// triggers.
#[cfg(not(feature = "test_assign"))]
pub(crate) fn columns_written(_commands: &[ast::TriggerCmd]) -> Vec<ast::Name> {
    Vec::new()
}

/// The column and the value of `command` when it is `SELECT
/// test_assign('column', value)` with no other clause. None for any other
/// command.
#[cfg(feature = "test_assign")]
fn assignment(command: &ast::TriggerCmd) -> Option<(ast::Name, &ast::Expr)> {
    let ast::TriggerCmd::Select(select) = command else {
        return None;
    };
    let ast::Expr::FunctionCall {
        name,
        distinctness: None,
        args,
        order_by,
        within_group,
        filter_over,
        ..
    } = turso_core::single_value_of(select)?
    else {
        return None;
    };
    if !name
        .as_str()
        .eq_ignore_ascii_case(turso_pg_parser::translator::TEST_ASSIGN_FUNCTION)
        || !order_by.is_empty()
        || !within_group.is_empty()
        || filter_over.filter_clause.is_some()
        || filter_over.over_clause.is_some()
    {
        return None;
    }
    let [column, value] = args.as_slice() else {
        return None;
    };
    let ast::Expr::Literal(ast::Literal::String(column)) = column.as_ref() else {
        return None;
    };
    // The literal keeps its quotes, and a quote inside it is doubled.
    let column = column
        .strip_prefix('\'')?
        .strip_suffix('\'')?
        .replace("''", "'");
    Some((ast::Name::exact(column), value))
}
