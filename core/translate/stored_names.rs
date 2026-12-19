//! Binds the names in the expressions that a statement stores in the schema:
//! a default or a CHECK constraint. A name found by the search path is stored with its
//! schema, so it keeps meaning the same object when the search path changes.

use crate::ast;
use crate::dialect::CallQualifier;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::translate::sequence::bind_sequence_call;
use crate::util::rewrite_select_expressions;
use crate::{LimboError, Result};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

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

/// Qualifies each unqualified sequence name in the stored expressions of `stmt` with its
/// current schema: `DEFAULT nextval('s')` becomes `DEFAULT nextval('app.s')`. Functions are
/// handled by [statement_with_call_schemas].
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
            ast::AlterTableBody::AddConstraint(ast::NamedTableConstraint {
                constraint: ast::TableConstraint::Check { expr, .. },
                ..
            }) => bind_names(expr, resolver),
            ast::AlterTableBody::RenameTo(_)
            | ast::AlterTableBody::RenameColumn { .. }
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
        | ast::Stmt::CreateType { .. }
        | ast::Stmt::CreateRole { .. }
        | ast::Stmt::DropRole { .. }
        | ast::Stmt::CreateFunction { .. }
        | ast::Stmt::DialectCatalog { .. }
        | ast::Stmt::DropFunction { .. }
        | ast::Stmt::Grant(_)
        | ast::Stmt::CreateDomain { .. }
        | ast::Stmt::Delete { .. }
        | ast::Stmt::Detach { .. }
        | ast::Stmt::DropIndex { .. }
        | ast::Stmt::DropTable { .. }
        | ast::Stmt::DropTrigger { .. }
        | ast::Stmt::DropView { .. }
        | ast::Stmt::AlterType { .. }
        | ast::Stmt::DropType { .. }
        | ast::Stmt::DropDomain { .. }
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
    let typer = resolver.catalog.typer();
    // For each written name: the schema of each typer choice, and the argument counts.
    let mut choices: BTreeMap<String, (BTreeSet<Option<String>>, BTreeSet<usize>)> =
        BTreeMap::new();
    for call in written_calls {
        let (schemas, args) = choices.entry(call.name).or_default();
        schemas.insert(typer.call_schema_qualifier(call.target));
        args.insert(call.args);
    }
    let mut calls = Vec::new();
    for (name, (schemas, args)) in choices {
        let mut schemas = schemas.into_iter();
        let (Some(schema), None) = (schemas.next(), schemas.next()) else {
            // FIXME(pg-search-path): one name in the stored text cannot name functions of
            // two schemas. PostgreSQL stores function oids. A stored oid would replace this
            // refusal, which also refuses calls that differ in argument count.
            return Err(LimboError::NotSupported(format!(
                "a table definition that calls functions of more than one schema by the \
                 name {name} without a schema is not supported"
            )));
        };
        if let Some(schema) = schema {
            calls.extend(args.into_iter().map(|args| CallQualifier {
                name: name.clone(),
                args,
                schema: schema.clone(),
            }));
        }
    }
    if calls.is_empty() {
        return Ok(Cow::Borrowed(statement));
    }
    // FIXME(pg-search-path): user operators, collations and text search configurations
    // also need qualifying. The frontend has none yet.
    resolver
        .catalog
        .dialect
        .qualify_calls_in_ddl(statement, &calls)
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
