use crate::resolve::{
    resolve_qualified_column, resolve_unqualified_column_except, NameError, NameSource,
};
use crate::walk::{walk_expr_mut, WalkControl};
use turso_ast as ast;

/// Replace each identifier of the expression with the column of `tables` that it names.
pub fn bind_names<S: NameSource>(expr: &mut ast::Expr, tables: &[S]) -> Result<(), NameError> {
    walk_expr_mut(expr, &mut |node: &mut ast::Expr| {
        let (resolved, name) = match node {
            ast::Expr::Id(name) => (
                resolve_unqualified_column_except(tables, name.as_str(), &[])?,
                name.as_str().to_string(),
            ),
            ast::Expr::Qualified(table, column) => (
                resolve_qualified_column(tables, table.as_str(), column.as_str())?,
                format!("{}.{}", table.as_str(), column.as_str()),
            ),
            _ => return Ok(WalkControl::Continue),
        };
        *node = resolved.ok_or(NameError::NoSuchColumn(name))?.expr;
        Ok(WalkControl::SkipChildren)
    })
    .map(|_| ())
}
