use crate::ast;
use crate::schema::ident::{same, IdentRules};
use crate::translate::expr::{walk_expr_mut, WalkControl};

/// Rewrite column name references; used in e.g. ALTER TABLE RENAME COLUMN
/// to rewrite references to the old column name to the new column name.
/// Replaces `Id(old)` and `Name(old)` with `Id(new)`, and updates the
/// column name in `Qualified(tbl, old)` and `DoublyQualified(schema, tbl, old)`
/// references.
pub fn rename_identifiers(rules: &dyn IdentRules, expr: &mut ast::Expr, from: &str, to: &str) {
    // The closure is infallible, so walk_expr_mut cannot fail.
    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Id(ref name) | ast::Expr::Name(ref name)
                    if same(rules, name.as_str(), from) =>
                {
                    *e = ast::Expr::Id(ast::Name::exact(to.to_owned()));
                }
                ast::Expr::Qualified(ref tbl, ref col_name)
                    if same(rules, col_name.as_str(), from) =>
                {
                    let tbl = tbl.clone();
                    *e = ast::Expr::Qualified(tbl, ast::Name::exact(to.to_owned()));
                }
                // SQLite binds `schema.tbl.col` in a CHECK, a generated column
                // or an index WHERE to the own table whatever the schema name
                // is, so the schema name does not decide here.
                ast::Expr::DoublyQualified(_, _, ref mut col_name)
                    if same(rules, col_name.as_str(), from) =>
                {
                    *col_name = ast::Name::exact(to.to_owned());
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    );
}

/// Writes the qualifier `qualifier` in front of each reference to table
/// `tbl` in `select` that has no qualifier. A reference to a CTE named `tbl`
/// is left as written.
pub fn qualify_select_table_refs(
    rules: &dyn IdentRules,
    select: &mut ast::Select,
    tbl: &str,
    qualifier: &str,
) {
    TableQualifier {
        rules,
        tbl,
        qualifier,
    }
    .select(select);
}

/// Writes `qualifier` in front of each reference to the table `tbl`.
struct TableQualifier<'a> {
    rules: &'a dyn IdentRules,
    tbl: &'a str,
    qualifier: &'a str,
}

impl TableQualifier<'_> {
    fn is_table(&self, name: &ast::Name) -> bool {
        same(self.rules, name.as_str(), self.tbl)
    }

    fn table(&self, name: &mut ast::QualifiedName) {
        // A reference that has a qualifier keeps it.
        if name.namespace.is_none() && self.is_table(&name.name) {
            name.namespace = Some(ast::Name::exact(self.qualifier.to_owned()));
        }
    }

    fn select(&self, select: &mut ast::Select) {
        // A CTE with the name of the table hides the table in the whole
        // statement, the bodies of the CTEs included.
        if let Some(with) = &mut select.with {
            if with.ctes.iter().any(|cte| self.is_table(&cte.tbl_name)) {
                return;
            }
            for cte in &mut with.ctes {
                self.select(&mut cte.select);
            }
        }
        self.one_select(&mut select.body.select);
        for compound in &mut select.body.compounds {
            self.one_select(&mut compound.select);
        }
        for col in &mut select.order_by {
            self.expr(&mut col.expr);
        }
        if let Some(limit) = &mut select.limit {
            self.expr(&mut limit.expr);
            if let Some(offset) = &mut limit.offset {
                self.expr(offset);
            }
        }
    }

    fn one_select(&self, one: &mut ast::OneSelect) {
        match one {
            ast::OneSelect::Select {
                from,
                where_clause,
                columns,
                group_by,
                window_clause,
                distinctness,
            } => {
                if let Some(from) = from {
                    self.qualify_from_clause(from);
                }
                for window_def in window_clause {
                    for expr in &mut window_def.window.partition_by {
                        self.expr(expr);
                    }
                    for col in &mut window_def.window.order_by {
                        self.expr(&mut col.expr);
                    }
                }
                if let Some(where_clause) = where_clause {
                    self.expr(where_clause);
                }
                for col in columns {
                    match col {
                        ast::ResultColumn::Expr(expr, _) => self.expr(expr),
                        ast::ResultColumn::TableStar(_) | ast::ResultColumn::Star => {}
                    }
                }
                for expr in distinctness
                    .iter_mut()
                    .flat_map(|distinctness| distinctness.exprs_mut())
                {
                    self.expr(expr);
                }
                if let Some(group_by) = group_by {
                    for expr in &mut group_by.exprs {
                        self.expr(expr);
                    }
                    if let Some(having) = &mut group_by.having {
                        self.expr(having);
                    }
                }
            }
            ast::OneSelect::Values(rows) => {
                for expr in rows.iter_mut().flatten() {
                    self.expr(expr);
                }
            }
        }
    }

    fn qualify_from_clause(&self, from: &mut ast::FromClause) {
        self.select_table(&mut from.select);
        for join in &mut from.joins {
            self.select_table(&mut join.table);
            if let Some(ast::JoinConstraint::On(expr)) = &mut join.constraint {
                self.expr(expr);
            }
        }
    }

    fn select_table(&self, table: &mut ast::SelectTable) {
        match table {
            ast::SelectTable::Table(name, _, _) => self.table(name),
            // The name of a table-valued function is not a table.
            ast::SelectTable::TableCall(_, args, _) => {
                for arg in args {
                    self.expr(arg);
                }
            }
            ast::SelectTable::Select { select, .. } => self.select(select),
            ast::SelectTable::Sub(from, _) => self.qualify_from_clause(from),
        }
    }

    fn expr(&self, expr: &mut ast::Expr) {
        // The closure is infallible, so walk_expr_mut cannot fail.
        let _ = walk_expr_mut(
            expr,
            &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
                match e {
                    ast::Expr::Exists(select)
                    | ast::Expr::Subquery(select)
                    | ast::Expr::InSelect { rhs: select, .. } => self.select(select),
                    ast::Expr::InTable { rhs, .. } => self.table(rhs),
                    _ => {}
                }
                Ok(WalkControl::Continue)
            },
        );
    }
}
