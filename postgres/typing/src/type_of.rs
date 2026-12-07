use turso_ast as ast;
use turso_pg_parser::translator::PostgreSQLTranslator;

use turso_binder::{bind_names, NameError};

use crate::catalog::{Catalog, Relation};
use crate::relations::Relations;
use crate::{Answer, Error, Failure, Reason, TypeFunctions, TypeNames};

/// What `pg_typeof(expression)` gives for the expression, by typing the Turso AST that the
/// PostgreSQL translator makes of `SELECT expression`.
pub fn type_of(
    expression: &str,
    relations: Vec<Relation>,
    _parameters: &[i64],
    catalog: &dyn Catalog,
    names: &dyn TypeNames,
    types: &dyn TypeFunctions,
) -> Answer<String> {
    let relations = Relations::new(&relations);
    let typed = select_item(&format!("SELECT {expression}"))
        .and_then(|item| bind(item, &relations))
        .and_then(|item| type_id(&item, &relations, catalog, names))
        .and_then(|type_id| {
            types
                .format_type(type_id, None)
                .ok_or(Failure::Unsupported(Reason::FormatType))
        });
    typed.into()
}

fn bind(mut item: ast::Expr, relations: &Relations) -> Result<ast::Expr, Failure> {
    bind_names(&mut item, relations.sources()).map_err(name_error)?;
    Ok(item)
}

fn name_error(error: NameError) -> Failure {
    let (sqlstate, message) = match error {
        NameError::NoSuchColumn(name) => ("42703", format!("column \"{name}\" does not exist")),
        NameError::AmbiguousColumn(name) => {
            ("42702", format!("column reference \"{name}\" is ambiguous"))
        }
        NameError::AmbiguousUsing(_) => return Failure::Unsupported(Reason::Node),
    };
    Failure::Error(Error::Failed {
        sqlstate,
        message,
        hint: None,
        detail: None,
    })
}

fn select_item(sql: &str) -> Result<ast::Expr, Failure> {
    let parsed = turso_pg_parser::parse(sql).map_err(|_| Failure::Unsupported(Reason::Node))?;
    let statement = PostgreSQLTranslator::new()
        .translate(&parsed)
        .map_err(|_| Failure::Unsupported(Reason::Node))?;
    let ast::Stmt::Select(select) = statement else {
        return Err(Failure::Unsupported(Reason::Node));
    };
    let ast::OneSelect::Select { mut columns, .. } = select.body.select else {
        return Err(Failure::Unsupported(Reason::Node));
    };
    match columns.pop() {
        Some(ast::ResultColumn::Expr(expr, _)) if columns.is_empty() => Ok(*expr),
        _ => Err(Failure::Unsupported(Reason::Node)),
    }
}

fn type_id(
    expr: &ast::Expr,
    relations: &Relations,
    catalog: &dyn Catalog,
    names: &dyn TypeNames,
) -> Result<i64, Failure> {
    match expr {
        ast::Expr::Column { table, column, .. } => relations
            .column_type(*table, *column)
            .ok_or(Failure::Unsupported(Reason::Node)),
        ast::Expr::Literal(ast::Literal::Numeric(text)) => {
            builtin_type(catalog, numeric_literal_type(text))
        }
        ast::Expr::Literal(ast::Literal::String(_) | ast::Literal::Null) => {
            builtin_type(catalog, "unknown")
        }
        ast::Expr::Parenthesized(items) if items.len() == 1 => {
            type_id(&items[0], relations, catalog, names)
        }
        ast::Expr::Cast {
            type_name: Some(type_name),
            ..
        } => named_type(type_name, catalog, names),
        _ => Err(Failure::Unsupported(Reason::Node)),
    }
}

fn numeric_literal_type(text: &str) -> &'static str {
    match text.parse::<i64>() {
        Ok(value) if i32::try_from(value).is_ok() => "int4",
        Ok(_) => "int8",
        Err(_) => "numeric",
    }
}

fn builtin_type(catalog: &dyn Catalog, name: &str) -> Result<i64, Failure> {
    catalog
        .pg_type_oid(name)
        .ok_or(Failure::Unsupported(Reason::MissingType))
}

fn named_type(
    type_name: &ast::Type,
    catalog: &dyn Catalog,
    names: &dyn TypeNames,
) -> Result<i64, Failure> {
    let element = names
        .type_oid(type_name)
        .ok_or(Failure::Unsupported(Reason::MissingType))?;
    (0..type_name.array_dimensions).try_fold(element, |_, _| {
        match catalog.pg_type(element).map_or(0, |row| row.array_type) {
            0 => Err(Failure::Unsupported(Reason::MissingType)),
            array => Ok(array),
        }
    })
}
