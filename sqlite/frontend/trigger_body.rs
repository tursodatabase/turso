//! The bodies of SQLite triggers. A SQLite trigger runs the commands of its
//! body in order, and then the statement continues with its row.

use turso_core::ast;
use turso_core::schema::Trigger;
use turso_core::trigger_body::TriggerBody;
use turso_core::Result;

/// Writes the body of a SQLite trigger into `body`.
pub(crate) fn compile_trigger_body(
    trigger: &Trigger,
    body: &mut TriggerBody<'_, '_, '_>,
) -> Result<()> {
    for command in &trigger.commands {
        let statement = trigger_command_statement(command, body);
        body.run(statement)?;
    }
    Ok(())
}

/// The statement that runs `command` of the body of a trigger, by the rules
/// of SQLite. The statement takes the conflict resolution that the statement
/// that fires the trigger imposes, if any. A table that the command names
/// without a database is in the attached database of the trigger, if the
/// trigger is in one.
///
/// It returns the statement in a [Box] and it is not inlined, so that the
/// frames on the recursive path of nested programs keep only the [Box].
#[inline(never)]
pub fn trigger_command_statement(
    command: &ast::TriggerCmd,
    body: &TriggerBody<'_, '_, '_>,
) -> Box<ast::Stmt> {
    let conflict_override = body.conflict_override();
    let tbl_name = |name: &ast::Name| ast::QualifiedName {
        namespace: body.trigger_database().cloned(),
        name: name.clone(),
        alias: None,
    };
    match command {
        ast::TriggerCmd::Insert {
            or_conflict,
            tbl_name: name,
            col_names,
            select,
            upsert,
            returning,
        } => Box::new(ast::Stmt::Insert {
            overriding_system_value: false,
            with: None,
            or_conflict: conflict_override.or(*or_conflict),
            tbl_name: tbl_name(name),
            columns: col_names.clone(),
            body: ast::InsertBody::Select(select.clone(), upsert.clone()),
            returning: returning.clone(),
        }),
        ast::TriggerCmd::Update {
            or_conflict,
            tbl_name: name,
            sets,
            from,
            where_clause,
        } => Box::new(ast::Stmt::Update(ast::Update {
            with: None,
            or_conflict: conflict_override.or(*or_conflict),
            tbl_name: tbl_name(name),
            indexed: None,
            sets: sets.clone(),
            from: from.clone(),
            where_clause: where_clause.clone(),
            returning: vec![],
        })),
        ast::TriggerCmd::Delete {
            tbl_name: name,
            where_clause,
        } => Box::new(ast::Stmt::Delete {
            tbl_name: tbl_name(name),
            where_clause: where_clause.clone(),
            returning: vec![],
            indexed: None,
            with: None,
            truncate: false,
        }),
        ast::TriggerCmd::Select(select) => Box::new(ast::Stmt::Select(select.clone())),
    }
}
