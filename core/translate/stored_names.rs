//! Binds the names in the expressions that a statement stores in the schema:
//! a default or a CHECK constraint. A name that is looked up by the search
//! path gets the namespace that it resolves to when the object is made, so the
//! stored expression keeps its sequence or function after the search path
//! changes.

use crate::ast;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::translate::sequence::bind_sequence_call;
use crate::util::rewrite_select_expressions;
use crate::Result;
use std::borrow::Cow;

/// What a statement that makes an object stores for the names in the
/// expressions of the object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredNames {
    /// The names as the statement wrote them, so the text of the statement
    /// says what is stored.
    AsWritten,
    /// At least one name with the namespace that it resolves to now, so
    /// the stored text is written from the changed statement.
    Bound,
}

/// Qualifies each sequence named without a schema in the expressions that
/// `stmt` stores in the schema with the schema it resolves to now, so the
/// expressions keep that sequence after the search path changes. A dialect
/// that does not bind names when an object is made keeps them as written.
pub(super) fn bind_names_in_stored_expressions(
    stmt: &mut ast::Stmt,
    resolver: &Resolver,
) -> Result<StoredNames> {
    if !resolver.catalog.dialect.binds_names_at_create() {
        return Ok(StoredNames::AsWritten);
    }
    let bound = match stmt {
        ast::Stmt::CreateTable { body, .. } => bind_names_in_table_body(body, resolver),
        ast::Stmt::AlterTable(alter) => match &mut alter.body {
            ast::AlterTableBody::AddColumn(column)
            | ast::AlterTableBody::AlterColumn { new: column, .. } => {
                bind_names_in_column_constraints(&mut column.constraints, resolver)
            }
            ast::AlterTableBody::ChangeColumn {
                change: ast::ColumnChange::SetDefault(expr),
                ..
            } => bind_names(expr, resolver),
            ast::AlterTableBody::AddConstraint(ast::NamedTableConstraint {
                constraint: ast::TableConstraint::Check { expr, .. },
                ..
            }) => bind_names(expr, resolver),
            ast::AlterTableBody::RenameTo(_)
            | ast::AlterTableBody::RenameColumn { .. }
            | ast::AlterTableBody::ChangeColumn { .. }
            | ast::AlterTableBody::DropColumn(_)
            | ast::AlterTableBody::AddConstraint(_)
            | ast::AlterTableBody::OwnerTo { .. }
            | ast::AlterTableBody::EnableRowSecurity
            | ast::AlterTableBody::DisableRowSecurity => Ok(false),
        },
        ast::Stmt::CreateView { .. }
        | ast::Stmt::CreateMaterializedView { .. }
        | ast::Stmt::Analyze { .. }
        | ast::Stmt::Attach { .. }
        | ast::Stmt::Begin { .. }
        | ast::Stmt::Commit { .. }
        | ast::Stmt::CreateIndex { .. }
        | ast::Stmt::CreatePolicy(_)
        | ast::Stmt::CreateTrigger { .. }
        | ast::Stmt::CreateVirtualTable(_)
        | ast::Stmt::CreateRole { .. }
        | ast::Stmt::DropRole { .. }
        | ast::Stmt::CreateFunction { .. }
        | ast::Stmt::DialectCatalog { .. }
        | ast::Stmt::DropFunction { .. }
        | ast::Stmt::Grant(_)
        | ast::Stmt::Delete { .. }
        | ast::Stmt::Detach { .. }
        | ast::Stmt::DropIndex { .. }
        | ast::Stmt::DropTable { .. }
        | ast::Stmt::DropTrigger { .. }
        | ast::Stmt::DropView { .. }
        | ast::Stmt::Insert { .. }
        | ast::Stmt::Pragma { .. }
        | ast::Stmt::Reindex { .. }
        | ast::Stmt::Release { .. }
        | ast::Stmt::Rollback { .. }
        | ast::Stmt::Savepoint { .. }
        | ast::Stmt::Select(_)
        | ast::Stmt::Update(_)
        | ast::Stmt::Vacuum { .. }
        | ast::Stmt::Optimize { .. }
        | ast::Stmt::CreateSequence { .. }
        | ast::Stmt::DropSequence { .. }
        | ast::Stmt::AlterSequenceOwnedBy { .. }
        | ast::Stmt::CreateSchema { .. }
        | ast::Stmt::DropSchema { .. }
        | ast::Stmt::DropPolicy { .. } => Ok(false),
    }?;
    Ok(if bound {
        StoredNames::Bound
    } else {
        StoredNames::AsWritten
    })
}

/// Returns the text of a CREATE TABLE, ALTER TABLE, CREATE INDEX or CREATE POLICY with
/// each unqualified user function or type call qualified by the schema that the typer
/// chose. Call it after the stored expressions are bound. Example: with search_path `app`,
/// `CHECK (f(a))` is stored as `CHECK (app.f(a))`.
pub(super) fn statement_with_call_schemas<'a>(
    statement: &'a str,
    resolver: &Resolver,
) -> Result<Cow<'a, str>> {
    let written_calls = resolver.typing.written_calls();
    if written_calls.is_empty() {
        return Ok(Cow::Borrowed(statement));
    }
    resolver
        .catalog
        .dialect
        .qualify_calls_in_ddl(statement, &written_calls, resolver.catalog.typer())
        .map(Cow::Owned)
}

fn bind_names_in_table_body(body: &mut ast::CreateTableBody, resolver: &Resolver) -> Result<bool> {
    match body {
        ast::CreateTableBody::ColumnsAndConstraints {
            columns,
            constraints,
            ..
        } => {
            let mut bound = false;
            for column in columns {
                bound |= bind_names_in_column_constraints(&mut column.constraints, resolver)?;
            }
            for constraint in constraints {
                match &mut constraint.constraint {
                    ast::TableConstraint::Check { expr, .. } => {
                        bound |= bind_names(expr, resolver)?;
                    }
                    ast::TableConstraint::PrimaryKey { .. }
                    | ast::TableConstraint::Unique { .. }
                    | ast::TableConstraint::ForeignKey { .. } => {}
                }
            }
            Ok(bound)
        }
        ast::CreateTableBody::AsSelect(_) => Ok(false),
    }
}

fn bind_names_in_column_constraints(
    constraints: &mut [ast::NamedColumnConstraint],
    resolver: &Resolver,
) -> Result<bool> {
    let mut bound = false;
    for constraint in constraints {
        match &mut constraint.constraint {
            ast::ColumnConstraint::Default(expr) | ast::ColumnConstraint::Check { expr, .. } => {
                bound |= bind_names(expr, resolver)?;
            }
            ast::ColumnConstraint::PrimaryKey { .. }
            | ast::ColumnConstraint::NotNull { .. }
            | ast::ColumnConstraint::Unique(_)
            | ast::ColumnConstraint::Collate { .. }
            | ast::ColumnConstraint::ForeignKey { .. }
            | ast::ColumnConstraint::Generated { .. }
            | ast::ColumnConstraint::Identity(_) => {}
        }
    }
    Ok(bound)
}

fn bind_names(expr: &mut ast::Expr, resolver: &Resolver) -> Result<bool> {
    let mut bound = false;
    walk_expr_mut(expr, &mut |expr: &mut ast::Expr| {
        bound |= bind_name(expr, resolver)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(bound)
}

fn bind_names_in_select(select: &mut ast::Select, resolver: &Resolver) -> Result<bool> {
    let mut bound = false;
    rewrite_select_expressions(select, &mut |expr: &mut ast::Expr| {
        bound |= bind_name(expr, resolver)?;
        Ok(())
    })?;
    Ok(bound)
}

/// Binds the sequence name of call `expr` and the names in subquery `expr`.
/// Returns whether a name changed.
fn bind_name(expr: &mut ast::Expr, resolver: &Resolver) -> Result<bool> {
    let mut bound = bind_sequence_call(expr, resolver);
    if let ast::Expr::Subquery(select)
    | ast::Expr::Exists(select)
    | ast::Expr::InSelect { rhs: select, .. } = expr
    {
        bound |= bind_names_in_select(select, resolver)?;
    }
    Ok(bound)
}
