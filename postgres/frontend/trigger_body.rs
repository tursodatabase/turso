//! The bodies of tursopg triggers.

#[cfg(feature = "test_assign")]
use turso_core::ast;
use turso_core::schema::{Schema, SqliteTriggerData, Trigger};
use turso_core::trigger_body::TriggerBodyBuilder;
use turso_core::{LimboError, Result};

use crate::sql_functions::Body;
use crate::triggers::PgTriggerData;

/// Writes the body of `trigger` into `builder`. A trigger of `pg_trigger`
/// runs its trigger function, which `schema` has. A trigger of
/// `sqlite_schema` runs its commands in their order. The parser of tursopg
/// falls back to the parser of core, so such a trigger can have commands in
/// the syntax of core. Such a command runs as in a SQLite trigger.
pub(crate) fn compile_trigger_body(
    schema: &Schema,
    trigger: &Trigger,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    if let Some(data) = PgTriggerData::of(trigger) {
        let function = data.function(schema)?;
        // CREATE TRIGGER takes only a trigger function, and CREATE OR REPLACE
        // FUNCTION keeps the return type of a function.
        let Body::Trigger(returned) = function.definition()?.body else {
            return Err(LimboError::Corrupt(format!(
                "trigger \"{}\" executes function {}, which is not a trigger function",
                trigger.name, function.name
            )));
        };
        let table = data.table(schema);
        return crate::plpgsql::write_trigger_body(returned, trigger, &table, builder);
    }
    for command in &SqliteTriggerData::of(trigger).commands {
        // FIXME(pg-plpgsql): tursopg cannot run an assignment to NEW in a
        // trigger function. In a test build, the parser makes the trigger
        // `EXECUTE FUNCTION test_assign(...)` with one command `SELECT
        // test_assign('column', value)` for each assignment. The body runs
        // this command as `NEW.column := value`, as the PL/pgSQL function
        // test_assign of the tests does. A compiled PL/pgSQL function will
        // write its assignments to NEW in place of these commands.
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
