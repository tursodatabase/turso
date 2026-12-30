//! The statements of the bodies of SQLite triggers.

use turso_core::ast;
use turso_core::trigger_body::TriggerBodyBuilder;

/// Converts a command of a trigger body to the statement that the body runs,
/// by the rules of SQLite. The statement takes the conflict resolution of
/// [TriggerBodyBuilder::conflict_override] in place of its own, if it is set,
/// and an unqualified table is in [TriggerBodyBuilder::trigger_database], the
/// attached database of the trigger. NEW and OLD stay as they are:
/// [TriggerBodyBuilder::append_statement] rewrites them.
///
/// The compilation of a statement of a body can compile the body of a nested
/// trigger. Thus this function returns the statement in a [Box] and it is not
/// inlined, so that the frames on this recursive path keep only the [Box].
#[inline(never)]
pub fn trigger_cmd_to_stmt(
    cmd: &ast::TriggerCmd,
    builder: &TriggerBodyBuilder<'_>,
) -> Box<ast::Stmt> {
    use ast::{InsertBody, QualifiedName};

    let conflict_override = builder.conflict_override();
    let database = builder.trigger_database();
    let tbl_name = |name: &ast::Name| QualifiedName {
        namespace: database.cloned(),
        name: name.clone(),
        alias: None,
    };
    match cmd {
        ast::TriggerCmd::Insert {
            or_conflict,
            tbl_name: name,
            col_names,
            select,
            upsert,
            returning,
        } => Box::new(ast::Stmt::Insert {
            overriding_system_value: false,
            default_columns: vec![],
            with: None,
            or_conflict: conflict_override.or(*or_conflict),
            tbl_name: tbl_name(name),
            columns: col_names.clone(),
            body: InsertBody::Select(select.clone(), upsert.clone()),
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
