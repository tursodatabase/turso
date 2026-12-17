//! Binds the names in the expressions that a statement stores in the schema:
//! a default, a CHECK constraint, a policy or the query of a view. A name
//! that is looked up by the search path gets the namespace that it resolves
//! to when the object is made, so the stored expression keeps its sequence
//! or function after the search path changes.

use crate::ast;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::translate::sequence::bind_sequence_call;
use crate::util::rewrite_select_expressions;
use crate::Result;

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

/// Qualifies each sequence, and each SQL function of the dialect,
/// named without a schema in the expressions that `stmt` stores in the
/// schema with the schema it resolves to now, so the expressions keep that
/// sequence or function after the search path changes. A dialect that does
/// not bind names when an object is made keeps them as written.
pub(crate) fn bind_names_in_stored_expressions(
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

/// The text of `statement`, a CREATE TABLE, ALTER TABLE, CREATE INDEX or
/// CREATE POLICY statement, that the stored text of the table, of the index
/// or of the policy is made from: `statement` with the schema of each
/// function or type of a user before the name of a call that `statement`
/// writes without a schema. The function or type of a call (the type of the
/// call form of a cast, such as `mydomain(x)`) is the one that the typer chose
/// when the statement bound its DEFAULT and CHECK expressions, the
/// expressions of its index, or the conditions of its policy
/// ([crate::translate::typing::Typing::keep_written_calls]), so this comes after those binds. The stored text is read with the search
/// path of no session, which finds only the functions for which the typer
/// gives no schema ([crate::dialect::DialectTyper::written_name_schema]).
pub(super) fn statement_with_call_schemas<'a>(
    statement: &'a str,
    resolver: &Resolver,
) -> Result<Cow<'a, str>> {
    let written_calls = resolver.typing.written_calls();
    if written_calls.is_empty() {
        return Ok(Cow::Borrowed(statement));
    }
    let typer = resolver.catalog.typer();
    // For each written name, the schema of each choice of the typer, and
    // the numbers of arguments of the calls.
    let mut choices: BTreeMap<String, (BTreeSet<Option<String>>, BTreeSet<usize>)> =
        BTreeMap::new();
    for call in written_calls {
        let (schemas, args) = choices.entry(call.name).or_default();
        schemas.insert(typer.written_name_schema(call.target));
        args.insert(call.args);
    }
    let mut calls = Vec::new();
    for (name, (schemas, args)) in choices {
        let mut schemas = schemas.into_iter();
        let (Some(schema), None) = (schemas.next(), schemas.next()) else {
            // FIXME(pg-search-path): the stored text names a function, and
            // one name with one schema cannot name functions of two schemas.
            // A choice with no schema (pg_catalog in PostgreSQL) counts:
            // the name with no schema must find it. PostgreSQL stores the
            // oid of each function in pg_attrdef.adbin and
            // pg_constraint.conbin. A stored oid, or a schema at each call
            // by its place in the text, replaces this refusal.
            // The refusal is wider than it must be: it also refuses calls
            // that differ in their number of arguments, which the text can
            // tell apart. An example is `abs(v)` of pg_catalog in a CHECK
            // of the table and `abs(1, 2)` of a schema of a user in the
            // DEFAULT that ALTER TABLE ADD COLUMN adds. PostgreSQL accepts
            // that statement.
            return Err(LimboError::NotSupported(format!(
                "a table definition that calls functions of more than one schema by the \
                 name {name} without a schema is not supported"
            )));
        };
        if let Some(schema) = schema {
            calls.extend(args.into_iter().map(|args| CallSchema {
                name: name.clone(),
                args,
                schema: schema.clone(),
            }));
        }
    }
    if calls.is_empty() {
        return Ok(Cow::Borrowed(statement));
    }
    // FIXME(pg-search-path): an operator with a schema, a collation and a
    // text search configuration of a user are found by the search path
    // too. The frontend has none of them yet.
    resolver
        .catalog
        .dialect
        .table_statement_with_call_schemas(statement, &calls)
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
        bound |= bind_sequence_call(expr, resolver);
        bound |= bind_function_name(expr, resolver)?;
        if let ast::Expr::Subquery(select)
        | ast::Expr::Exists(select)
        | ast::Expr::InSelect { rhs: select, .. } = expr
        {
            bound |= bind_names_in_select(select, resolver)?;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(bound)
}

fn bind_names_in_select(select: &mut ast::Select, resolver: &Resolver) -> Result<bool> {
    let mut bound = false;
    rewrite_select_expressions(select, &mut |expr: &mut ast::Expr| {
        bound |= bind_sequence_call(expr, resolver);
        bound |= bind_function_name(expr, resolver)?;
        if let ast::Expr::Subquery(select)
        | ast::Expr::Exists(select)
        | ast::Expr::InSelect { rhs: select, .. } = expr
        {
            bound |= bind_names_in_select(select, resolver)?;
        }
        Ok(())
    })?;
    Ok(bound)
}

/// Gives the call `expr` of an SQL function the name that finds the function
/// with any search path. Returns whether the name changed.
fn bind_function_name(expr: &mut ast::Expr, resolver: &Resolver) -> Result<bool> {
    let ast::Expr::FunctionCall { name, args, .. } = expr else {
        return Ok(false);
    };
    let Some(function) = resolver
        .catalog
        .resolve_sql_function(name.as_str(), args.len())?
    else {
        return Ok(false);
    };
    if function.qualified_name == name.as_str() {
        return Ok(false);
    }
    *name = ast::Name::exact(function.qualified_name);
    Ok(true)
}
