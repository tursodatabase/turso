//! The bodies of tursopg triggers.

#[cfg(feature = "test_assign")]
use turso_core::ast;
use turso_core::schema::{SqliteTriggerData, Trigger};
use turso_core::trigger_body::TriggerBodyBuilder;
use turso_core::Result;
use turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED;

use crate::error::sqlstate_error;
use crate::triggers::PgTriggerData;

/// Writes the commands of `trigger` into `builder`, in their order. The parser
/// of tursopg falls back to the parser of core, so a trigger of
/// `sqlite_schema` can have commands in the syntax of core. Such a command
/// runs as in a SQLite trigger.
pub(crate) fn compile_trigger_body(
    trigger: &Trigger,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    // FIXME(pg-plpgsql): The body of a trigger of pg_trigger calls its
    // trigger function, and tursopg cannot run one. A compiled PL/pgSQL
    // function replaces this refusal.
    if PgTriggerData::of(trigger).is_some() {
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "the statement fires trigger \"{}\", and tursopg cannot run a trigger function yet",
                trigger.name
            ),
            None,
        ));
    }
    for command in &SqliteTriggerData::of(trigger).commands {
        // FIXME(pg-plpgsql): tursopg cannot run a trigger function. In a test
        // build, the parser makes the trigger `EXECUTE FUNCTION
        // test_assign(...)` with one command `SELECT test_assign('column',
        // value)` for each assignment. The body runs this command as
        // `NEW.column := value`, as the PL/pgSQL function test_assign of the
        // tests does. A compiled PL/pgSQL function will write its assignments
        // to NEW in place of these commands.
        #[cfg(feature = "test_assign")]
        if let Some((column, value)) = test_assignment(command) {
            builder.append_new_row_assignment(&column, value.clone())?;
            continue;
        }
        let statement = turso_sqlite::trigger_cmd_to_stmt(command, builder);
        builder.append_statement(statement)?;
    }
    Ok(())
}

/// The column and the value of `command` when it is `SELECT
/// test_assign('column', value)` with no other clause (see the feature
/// test_assign of turso_pg_parser). None for any other command.
#[cfg(feature = "test_assign")]
fn test_assignment(command: &ast::TriggerCmd) -> Option<(ast::Name, &ast::Expr)> {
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
    Some((ast::Name::exact(crate::deparse::unquote(column)?), value))
}
