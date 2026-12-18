//! Role keywords in the SQL text that the engine keeps.
//!
//! The translator gives a role keyword to the engine as a keyword literal
//! ([`RoleKeyword::literal`]), and the engine prints the word of the literal
//! as it is: the keyword in backquotes ([`RoleKeyword::word`]). The text
//! that the engine keeps is SQLite syntax, and the SQLite parser reads that
//! word back as a name in backquotes. No other name in the kept text has
//! backquotes, so such a name is the keyword. The functions here put the
//! keyword back.

use turso_core::{ast, rewrite_select_expressions, walk_expr_mut, Result, WalkControl};
use turso_pg_parser::role_keyword::RoleKeyword;

/// Puts the role keywords back in a definition that the engine stored: a
/// table, a view, a trigger or a domain. Another statement is not changed,
/// because the engine and the frontend write those as SQLite text, where the
/// words are names.
pub(crate) fn restore_in_stmt(stmt: &mut ast::Stmt) -> Result<()> {
    // The match names each kind of statement, so that a new kind does not
    // build until it has an arm here.
    match stmt {
        ast::Stmt::CreateTable { body, .. } => match body {
            ast::CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints,
                ..
            } => {
                for column in columns {
                    restore_in_column(column)?;
                }
                for constraint in constraints {
                    if let ast::TableConstraint::Check { expr, .. } = &mut constraint.constraint {
                        restore_in_expr(expr)?;
                    }
                }
                Ok(())
            }
            ast::CreateTableBody::AsSelect(select) => restore_in_select(select),
        },
        ast::Stmt::CreateView { select, .. } | ast::Stmt::CreateMaterializedView { select, .. } => {
            restore_in_select(select)
        }
        ast::Stmt::CreateTrigger {
            when_clause,
            commands,
            ..
        } => {
            if let Some(when_clause) = when_clause {
                restore_in_expr(when_clause)?;
            }
            for command in commands {
                match command {
                    ast::TriggerCmd::Select(select) => restore_in_select(select)?,
                    // The frontend writes a trigger with SELECT commands only
                    // (`translate_create_trigger`). Another command is SQLite
                    // text that a user of the library gave, where a word in
                    // backquotes is a name.
                    ast::TriggerCmd::Update { .. }
                    | ast::TriggerCmd::Insert { .. }
                    | ast::TriggerCmd::Delete { .. } => {}
                }
            }
            Ok(())
        }
        ast::Stmt::CreateDomain {
            default,
            constraints,
            ..
        } => {
            if let Some(default) = default {
                restore_in_expr(default)?;
            }
            for constraint in constraints {
                restore_in_expr(&mut constraint.check)?;
            }
            Ok(())
        }
        // The frontend refuses a role keyword in an index, because the
        // keyword is not immutable. The engine keeps a policy as its
        // expressions, which the frontend reads with `restore_in_expr`.
        ast::Stmt::CreateIndex { .. } | ast::Stmt::CreatePolicy { .. } => Ok(()),
        // The text of a function is PostgreSQL text, which the PostgreSQL
        // parser reads.
        ast::Stmt::CreateFunction { .. } => Ok(()),
        // The arguments of a trigger are text, not expressions.
        ast::Stmt::CreateFunctionTrigger { .. } => Ok(()),
        // These definitions have no expression.
        ast::Stmt::CreateVirtualTable { .. }
        | ast::Stmt::CreateType { .. }
        | ast::Stmt::CreateRole { .. }
        | ast::Stmt::CreateSequence { .. }
        | ast::Stmt::CreateSchema { .. } => Ok(()),
        // The engine keeps none of these.
        ast::Stmt::AlterTable { .. }
        | ast::Stmt::AlterType { .. }
        | ast::Stmt::AlterSequenceOwnedBy { .. }
        | ast::Stmt::Analyze { .. }
        | ast::Stmt::Attach { .. }
        | ast::Stmt::Begin { .. }
        | ast::Stmt::Commit { .. }
        | ast::Stmt::Delete { .. }
        | ast::Stmt::Detach { .. }
        | ast::Stmt::DropDomain { .. }
        | ast::Stmt::DropFunction { .. }
        | ast::Stmt::DropFunctionTrigger { .. }
        | ast::Stmt::DropIndex { .. }
        | ast::Stmt::DropPolicy { .. }
        | ast::Stmt::DropRole { .. }
        | ast::Stmt::DropSchema { .. }
        | ast::Stmt::DropSequence { .. }
        | ast::Stmt::DropTable { .. }
        | ast::Stmt::DropTrigger { .. }
        | ast::Stmt::DropType { .. }
        | ast::Stmt::DropView { .. }
        | ast::Stmt::Grant { .. }
        | ast::Stmt::Insert { .. }
        | ast::Stmt::Optimize { .. }
        | ast::Stmt::Pragma { .. }
        | ast::Stmt::Reindex { .. }
        | ast::Stmt::Release { .. }
        | ast::Stmt::Rollback { .. }
        | ast::Stmt::Savepoint { .. }
        | ast::Stmt::Select { .. }
        | ast::Stmt::Update { .. }
        | ast::Stmt::Vacuum { .. } => Ok(()),
    }
}

/// Puts the role keywords back in the default, the CHECK constraints and the
/// generation expression of a column definition that the engine stored.
pub(crate) fn restore_in_column(column: &mut ast::ColumnDefinition) -> Result<()> {
    for constraint in &mut column.constraints {
        match &mut constraint.constraint {
            ast::ColumnConstraint::Default(expr)
            | ast::ColumnConstraint::Check { expr, .. }
            | ast::ColumnConstraint::Generated { expr, .. } => restore_in_expr(expr)?,
            ast::ColumnConstraint::PrimaryKey { .. }
            | ast::ColumnConstraint::NotNull { .. }
            | ast::ColumnConstraint::Unique(_)
            | ast::ColumnConstraint::Collate { .. }
            | ast::ColumnConstraint::ForeignKey { .. }
            | ast::ColumnConstraint::Identity(_) => {}
        }
    }
    Ok(())
}

/// Puts the role keywords back in an expression that the engine stored.
pub(crate) fn restore_in_expr(expr: &mut ast::Expr) -> Result<()> {
    walk_expr_mut(expr, &mut |node: &mut ast::Expr| {
        restore_node(node)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

fn restore_in_select(select: &mut ast::Select) -> Result<()> {
    rewrite_select_expressions(select, &mut restore_node)
}

/// Makes `node` the role keyword when it is the name that the engine stored
/// for one, and goes into the query of a subquery, which the walks of
/// expressions do not enter.
fn restore_node(node: &mut ast::Expr) -> Result<()> {
    match node {
        ast::Expr::Id(name) => {
            if let Some(keyword) = RoleKeyword::from_stored_name(name) {
                *node = keyword.literal();
            }
            Ok(())
        }
        ast::Expr::Subquery(select)
        | ast::Expr::Exists(select)
        | ast::Expr::InSelect { rhs: select, .. } => restore_in_select(select),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_parser::parser::Parser;

    /// The first statement of `sql`, as the engine reads its kept text.
    fn stored(sql: &str) -> ast::Stmt {
        let Some(ast::Cmd::Stmt(mut stmt)) = Parser::new(sql.as_bytes()).next_cmd().unwrap() else {
            panic!("expected a statement");
        };
        restore_in_stmt(&mut stmt).unwrap();
        stmt
    }

    #[test]
    fn stored_definitions_are_printed_as_they_were_read() {
        // A word in backquotes is the keyword, and a bare word or a word in
        // double quotes is a name. The printer writes each back in the same
        // form.
        for sql in [
            "CREATE TABLE t (user TEXT DEFAULT `USER`, b TEXT DEFAULT (`SESSION_USER`), \
             c TEXT CHECK (c <> `CURRENT_ROLE`), CHECK (user <> `CURRENT_USER`))",
            "CREATE VIEW v AS SELECT user, \"user\", `USER` AS u, (SELECT `CURRENT_USER`) AS s \
             FROM t WHERE user = `USER` AND EXISTS (SELECT 1 FROM t WHERE b = `SESSION_USER`) \
             ORDER BY `CURRENT_ROLE`",
        ] {
            assert_eq!(stored(sql).to_string(), sql);
        }
    }

    #[test]
    fn stored_trigger_and_materialized_view_get_the_keyword_back() {
        for sql in [
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW WHEN `USER` <> 'x' \
             BEGIN SELECT test_assign('b', `CURRENT_USER`); END",
            "CREATE MATERIALIZED VIEW mv AS SELECT a, `SESSION_USER` AS u FROM t \
             WHERE b = `CURRENT_ROLE`",
        ] {
            // Each statement has two keywords, and a walk that skips one
            // leaves it as a name.
            assert_eq!(format!("{:?}", stored(sql)).matches("Keyword(").count(), 2);
        }
    }

    #[test]
    fn only_a_word_in_backquotes_is_the_keyword() {
        let ast::Stmt::CreateView { select, .. } = stored(
            "CREATE VIEW v AS SELECT `CURRENT_ROLE`, current_role, \"CURRENT_ROLE\", \
             `current_role`, t.`USER` FROM t",
        ) else {
            panic!("expected CREATE VIEW");
        };
        let ast::OneSelect::Select { columns, .. } = &select.body.select else {
            panic!("expected SELECT");
        };
        let exprs: Vec<&ast::Expr> = columns
            .iter()
            .map(|column| match column {
                ast::ResultColumn::Expr(expr, _) => expr.as_ref(),
                _ => panic!("expected an expression"),
            })
            .collect();
        assert_eq!(exprs[0], &RoleKeyword::CurrentRole.literal());
        // A bare name is a column, as the engine writes the name of a column
        // that it renames.
        assert!(matches!(exprs[1], ast::Expr::Id(name) if !name.quoted()));
        assert!(matches!(exprs[2], ast::Expr::Id(name) if name.quoted_with('"')));
        // The engine prints the keyword in capital letters only.
        assert!(matches!(exprs[3], ast::Expr::Id(name) if name.quoted_with('`')));
        assert!(matches!(exprs[4], ast::Expr::Qualified(..)));
    }

    /// The engine writes the new name of a column into the stored
    /// expressions that read the column. When the database is opened again,
    /// that name must still be the column, and the keyword still the keyword.
    #[test]
    fn column_renamed_to_a_keyword_spelling_stays_a_column_after_reopen() {
        use std::sync::Arc;
        use turso_core::{ConnectOpts, SessionRole, Value};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("renamed-column.db");
        let io = Arc::new(crate::PlatformIO::new().unwrap());
        for reopen in [false, true] {
            let db = crate::session::open_database_with_io(
                io.clone(),
                path.to_str().unwrap(),
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new(),
            )
            .unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.set_search_path(Some(vec!["public".to_string()]));
            if !reopen {
                for sql in [
                    "CREATE TABLE t (c text CHECK (c <> 'bad'), d text DEFAULT user, \
                     CHECK (c <> user))",
                    "ALTER TABLE t RENAME COLUMN c TO \"user\"",
                    "INSERT INTO t (\"user\") VALUES ('good')",
                ] {
                    conn.execute(sql).unwrap();
                }
            }
            assert!(conn
                .execute("INSERT INTO t (\"user\") VALUES ('bad')")
                .is_err());
            assert!(conn
                .execute("INSERT INTO t (\"user\") VALUES (user)")
                .is_err());
            let rows = conn
                .prepare("SELECT \"user\", d = user AS same FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(
                rows,
                vec![vec![Value::from_text("good"), Value::from_i64(1)]]
            );
        }
    }

    #[test]
    fn other_statements_keep_the_words_as_names() {
        let sql = "SELECT `USER` FROM t";
        let ast::Stmt::Select(select) = stored(sql) else {
            panic!("expected SELECT");
        };
        let ast::OneSelect::Select { columns, .. } = &select.body.select else {
            panic!("expected SELECT");
        };
        assert!(matches!(
            &columns[0],
            ast::ResultColumn::Expr(expr, _) if matches!(expr.as_ref(), ast::Expr::Id(_))
        ));
    }
}
