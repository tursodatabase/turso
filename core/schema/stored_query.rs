//! The form in which the schema stores an expression with subqueries, such as
//! the condition of a row security policy, and what the expression reads.
//!
//! A stored expression is SQL text, and each statement that uses it looks its
//! names up again. The schema and the statement around the expression can be
//! different at that time, so a name as written can find a different object:
//! after `ALTER TABLE u ADD COLUMN owner`, the name `owner` in a subquery on
//! `u` no longer means the column of the outer table. PostgreSQL does not have
//! this problem, because it stores the parsed query with the identity of each
//! table and column.
//!
//! [`bind_stored_condition`] looks each name up one time, when the statement
//! creates the object, and writes what it found in a form that has only one
//! meaning:
//!
//! - A table has its schema, so neither the search path nor a `WITH` name of
//!   the statement around the expression changes it.
//! - A table in `FROM` has an alias that no other table in the expression has.
//! - A column has the alias of its table, so a new column in a different table
//!   cannot take its place. The row of the table that has the policy is
//!   `$row`.
//! - `*` is the list of the columns that the table has now.
//! - An `ORDER BY` or `GROUP BY` name that means a result column is the
//!   position of that column.
//!
//! For example, a policy of table `t` stores
//!
//! ```sql
//! EXISTS (SELECT * FROM u WHERE u.id = t.id AND owner = current_user)
//! ```
//!
//! as
//!
//! ```sql
//! EXISTS (SELECT "u"."id" FROM "public"."u" AS "u"
//!         WHERE "u"."id" = "$row"."id" AND "$row"."owner" = `CURRENT_USER`)
//! ```
//!
//! An error here refuses the object. So a name that is missing or ambiguous is
//! an error, with none of the fallbacks that SQLite has for such names, and a
//! clause that this module does not know is not supported.
//!
//! FIXME(pg-rewrite): PostgreSQL stores the parsed query as a tree
//! (`pg_node_tree`), in which a table is its oid and a column its attnum. A
//! stored tree replaces this text form.

use std::collections::BTreeSet;
use std::sync::Arc;

use rustc_hash::FxHashSet;

use super::ident::{self, IdentRules};
use super::{BTreeTable, Column};
use crate::ast;
use crate::error::bail_error;
use crate::namespace::NamespaceId;
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::{bail_parse_error, LimboError, Result};

/// The name that a stored condition gives the row that it is about. The
/// aliases that [`bind_stored_condition`] gives to tables are different.
pub(crate) const ROW_ALIAS: &str = "$row";

/// A table that a name in a condition was found to mean.
#[derive(Debug, Clone)]
pub struct FoundTable {
    pub namespace: NamespaceId,
    /// The name that finds the namespace with any search path.
    pub namespace_name: String,
    pub table: Arc<BTreeTable>,
}

/// What a stored expression reads of one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRead {
    pub namespace: NamespaceId,
    /// The name of the table, as the schema looks it up.
    pub table: String,
    /// The columns, which can be none, as in `EXISTS (SELECT 1 FROM t)`.
    pub columns: BTreeSet<String>,
}

/// Puts `expr`, a condition on a row of `row_table`, in the form that the
/// schema stores, and returns what it reads. `find_table` finds the table that
/// a name in a `FROM` clause means.
pub fn bind_stored_condition(
    expr: &mut ast::Expr,
    row_table: FoundTable,
    find_table: &dyn Fn(&ast::QualifiedName) -> Result<FoundTable>,
) -> Result<Vec<TableRead>> {
    let rules = row_table.table.name.rules();
    let row = NamedTable {
        name: row_table.table.name.as_str().to_string(),
        has_written_alias: false,
        alias: ROW_ALIAS.to_string(),
        found: row_table,
    };
    let mut binder = Binder {
        rules,
        find_table,
        scopes: vec![vec![row]],
        aliases: FxHashSet::from_iter([rules.key(ROW_ALIAS).into_owned()]),
        reads: Vec::new(),
    };
    binder.bind_expr(expr)?;
    Ok(binder.reads)
}

/// A table that the names of columns can refer to.
struct NamedTable {
    /// The name that the statement calls the table by.
    name: String,
    /// Whether `name` is an alias, which a schema cannot qualify.
    has_written_alias: bool,
    /// The alias that the stored form calls the table by.
    alias: String,
    found: FoundTable,
}

struct Binder<'a> {
    rules: &'static dyn IdentRules,
    find_table: &'a dyn Fn(&ast::QualifiedName) -> Result<FoundTable>,
    /// The tables in scope: those of the outermost query first. The first
    /// scope has only the row of the condition.
    scopes: Vec<Vec<NamedTable>>,
    /// The keys of the aliases that the stored form has.
    aliases: FxHashSet<String>,
    reads: Vec<TableRead>,
}

impl Binder<'_> {
    fn bind_expr(&mut self, expr: &mut ast::Expr) -> Result<()> {
        walk_expr_mut(expr, &mut |expr: &mut ast::Expr| {
            match expr {
                ast::Expr::Id(column) => *expr = self.unqualified_column(column)?,
                ast::Expr::Qualified(table, column) => {
                    *expr = self.qualified_column(None, table, column)?;
                }
                ast::Expr::DoublyQualified(namespace, table, column) => {
                    *expr = self.qualified_column(Some(namespace), table, column)?;
                }
                // The walk goes to the left side of IN, but not into a query.
                ast::Expr::Exists(select)
                | ast::Expr::Subquery(select)
                | ast::Expr::InSelect { rhs: select, .. } => self.bind_select(select)?,
                ast::Expr::InTable { .. } => return Err(not_supported("IN with a table name")),
                ast::Expr::Parameter(_) => return Err(not_supported("a parameter")),
                ast::Expr::Name(_) | ast::Expr::Raise(..) | ast::Expr::Default => {
                    return Err(not_supported("this expression"))
                }
                ast::Expr::Between { .. }
                | ast::Expr::Binary(..)
                | ast::Expr::Case { .. }
                | ast::Expr::Cast { .. }
                | ast::Expr::Collate(..)
                | ast::Expr::FieldAccess { .. }
                | ast::Expr::FunctionCall { .. }
                | ast::Expr::FunctionCallStar { .. }
                | ast::Expr::InList { .. }
                | ast::Expr::IsNull(_)
                | ast::Expr::Like { .. }
                | ast::Expr::Literal(_)
                | ast::Expr::NotNull(_)
                | ast::Expr::Parenthesized(_)
                | ast::Expr::Unary(..)
                | ast::Expr::Array { .. }
                | ast::Expr::Subscript { .. } => {}
                // The walk goes to the operands, but not into the query of
                // `ARRAY(SELECT ..)`.
                ast::Expr::Unresolved(unresolved) => {
                    if let ast::Unresolved::ArraySubLink(select) = unresolved.as_mut() {
                        self.bind_select(select)?;
                    }
                }
                ast::Expr::AggregateOfEnclosingQuery { .. }
                | ast::Expr::Column { .. }
                | ast::Expr::MergedColumn(_)
                | ast::Expr::Register { .. }
                | ast::Expr::RowId { .. }
                | ast::Expr::SubqueryResult { .. }
                | ast::Expr::Typed(_)
                | ast::Expr::TypedCall { .. }
                | ast::Expr::TypedConst { .. } => {
                    unreachable!("a parser does not make the nodes that the translator makes")
                }
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(())
    }

    fn bind_select(&mut self, select: &mut ast::Select) -> Result<()> {
        let ast::Select {
            with,
            body,
            order_by,
            limit,
        } = select;
        if with.is_some() {
            return Err(not_supported("WITH"));
        }
        if body.compounds.is_empty() {
            self.bind_one_select(&mut body.select, order_by)?;
        } else {
            if !order_by.is_empty() {
                return Err(not_supported("ORDER BY on a UNION, INTERSECT or EXCEPT"));
            }
            self.bind_one_select(&mut body.select, &mut [])?;
            for compound in &mut body.compounds {
                self.bind_one_select(&mut compound.select, &mut [])?;
            }
        }
        // LIMIT can name the columns of the queries around this one, but not
        // the columns of this one.
        if let Some(ast::Limit { expr, offset }) = limit {
            self.bind_expr(expr)?;
            if let Some(offset) = offset {
                self.bind_expr(offset)?;
            }
        }
        Ok(())
    }

    fn bind_one_select(
        &mut self,
        select: &mut ast::OneSelect,
        order_by: &mut [ast::SortedColumn],
    ) -> Result<()> {
        match select {
            ast::OneSelect::Values(rows) => {
                if !order_by.is_empty() {
                    return Err(not_supported("ORDER BY on VALUES"));
                }
                for expr in rows.iter_mut().flatten() {
                    self.bind_expr(expr)?;
                }
            }
            ast::OneSelect::Select {
                distinctness,
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
            } => {
                if !window_clause.is_empty() {
                    return Err(not_supported("WINDOW"));
                }
                let tables = match from {
                    Some(from) => self.bind_from(from)?,
                    None => Vec::new(),
                };
                self.scopes.push(tables);
                if let Some(where_clause) = where_clause {
                    self.bind_expr(where_clause)?;
                }
                self.bind_result_columns(columns)?;
                if let Some(distinctness) = distinctness {
                    for expr in distinctness.exprs_mut() {
                        self.bind_order_by_term(expr, columns)?;
                    }
                }
                if let Some(ast::GroupBy { exprs, having }) = group_by {
                    for expr in exprs {
                        self.bind_group_by_term(expr, columns)?;
                    }
                    if let Some(having) = having {
                        self.bind_expr(having)?;
                    }
                }
                for term in order_by {
                    self.bind_order_by_term(&mut term.expr, columns)?;
                }
                self.scopes.pop();
            }
        }
        Ok(())
    }

    fn bind_from(&mut self, from: &mut ast::FromClause) -> Result<Vec<NamedTable>> {
        let mut tables = vec![self.bind_table(&mut from.select)?];
        let mut first_since_comma = 0;
        for join in &mut from.joins {
            match join.operator {
                ast::JoinOperator::Comma => first_since_comma = tables.len(),
                ast::JoinOperator::TypedJoin(Some(kind))
                    if kind.contains(ast::JoinType::NATURAL) =>
                {
                    return Err(not_supported("NATURAL JOIN"));
                }
                ast::JoinOperator::TypedJoin(_) => {}
            }
            let table = self.bind_table(&mut join.table)?;
            // As in PostgreSQL, two tables from different schemas can have the
            // same name if neither has an alias.
            if tables.iter().any(|other| {
                ident::same(self.rules, &other.name, &table.name)
                    && (other.has_written_alias
                        || table.has_written_alias
                        || other.found.namespace == table.found.namespace)
            }) {
                bail_error!(
                    DuplicateAlias,
                    "table name \"{}\" specified more than once",
                    table.name
                );
            }
            tables.push(table);
            match &mut join.constraint {
                None => {}
                // As in PostgreSQL, where JOIN binds tighter than a comma, the
                // condition sees only the tables since the last comma.
                Some(ast::JoinConstraint::On(condition)) => {
                    self.scopes.push(tables.split_off(first_since_comma));
                    self.bind_expr(condition)?;
                    tables.extend(self.scopes.pop().expect("the scope was pushed above"));
                }
                // USING merges columns, and a new column in one of the tables
                // can change which columns it merges.
                Some(ast::JoinConstraint::Using(_)) => return Err(not_supported("JOIN ... USING")),
            }
        }
        Ok(tables)
    }

    fn bind_table(&mut self, table: &mut ast::SelectTable) -> Result<NamedTable> {
        let (name, written_alias) = match table {
            ast::SelectTable::Table(name, alias, None) => (name, alias),
            ast::SelectTable::Table(_, _, Some(_)) => return Err(not_supported("INDEXED BY")),
            // The PostgreSQL parser makes a subquery of most functions in FROM.
            ast::SelectTable::TableCall(..) | ast::SelectTable::Select { .. } => {
                return Err(not_supported("a subquery or a function in FROM"))
            }
            ast::SelectTable::Sub(..) => {
                return Err(not_supported("a join in parentheses in FROM"))
            }
        };
        let found = (self.find_table)(name)?;
        read_of(&mut self.reads, &found);
        let called = written_alias
            .as_ref()
            .map_or(&name.name, |alias| alias.name())
            .as_str()
            .to_string();
        let alias = self.unused_alias(&called);
        *name = ast::QualifiedName::fullname(
            quoted(&found.namespace_name),
            quoted(found.table.name.as_str()),
        );
        let has_written_alias = written_alias.replace(ast::As::As(quoted(&alias))).is_some();
        Ok(NamedTable {
            name: called,
            has_written_alias,
            alias,
            found,
        })
    }

    /// `name`, with a number after it if a table already has that alias.
    fn unused_alias(&mut self, name: &str) -> String {
        let mut alias = name.to_string();
        let mut number = 0;
        while !self.aliases.insert(self.rules.key(&alias).into_owned()) {
            number += 1;
            alias = format!("{name}_{number}");
        }
        alias
    }

    /// Binds the result columns of the innermost query, and puts the columns
    /// of the tables in the place of `*`.
    fn bind_result_columns(&mut self, columns: &mut Vec<ast::ResultColumn>) -> Result<()> {
        for mut column in std::mem::take(columns) {
            let tables = match &mut column {
                ast::ResultColumn::Expr(expr, _) => {
                    self.bind_expr(expr)?;
                    columns.push(column);
                    continue;
                }
                ast::ResultColumn::Star => {
                    let scope = self.scopes.len() - 1;
                    (0..self.scopes[scope].len())
                        .map(|table| (scope, table))
                        .collect()
                }
                ast::ResultColumn::TableStar(name) => vec![self.table_named(None, name)?],
            };
            if tables.is_empty() {
                bail_parse_error!("SELECT * with no tables specified is not valid");
            }
            for position in tables {
                let (scope, table) = position;
                let names: Vec<String> = self.scopes[scope][table]
                    .found
                    .table
                    .columns()
                    .iter()
                    .filter(|column| !column.hidden())
                    .map(|column| column.name.clone())
                    .collect();
                for name in names {
                    let column = self.column_of(position, &name)?;
                    columns.push(ast::ResultColumn::Expr(Box::new(column), None));
                }
            }
        }
        Ok(())
    }

    /// Binds a term of `ORDER BY` or `DISTINCT ON`, where a name alone means a
    /// result column before it means a column of a table.
    fn bind_order_by_term(
        &mut self,
        term: &mut ast::Expr,
        columns: &[ast::ResultColumn],
    ) -> Result<()> {
        if let ast::Expr::Id(name) = term {
            if let Some(position) = self.result_column_named(name, columns)? {
                *term = position;
                return Ok(());
            }
        }
        self.bind_expr(term)
    }

    /// Binds a term of `GROUP BY`, where a name alone means a column of a
    /// table of the query before it means a result column.
    fn bind_group_by_term(
        &mut self,
        term: &mut ast::Expr,
        columns: &[ast::ResultColumn],
    ) -> Result<()> {
        if let ast::Expr::Id(name) = term {
            let tables = self.scopes.last().expect("a query has a scope");
            let names_a_table_column = tables
                .iter()
                .any(|table| visible_column(&table.found.table, name.as_str()).is_some());
            if !names_a_table_column {
                if let Some(position) = self.result_column_named(name, columns)? {
                    *term = position;
                    return Ok(());
                }
            }
        }
        self.bind_expr(term)
    }

    /// The position of the result column called `name`, as the number that
    /// `ORDER BY` and `GROUP BY` take. The expressions of `columns` are bound.
    fn result_column_named(
        &self,
        name: &ast::Name,
        columns: &[ast::ResultColumn],
    ) -> Result<Option<ast::Expr>> {
        let mut named = columns
            .iter()
            .enumerate()
            .filter_map(|(position, column)| match column {
                ast::ResultColumn::Expr(expr, alias) => {
                    let column_name = match (alias, expr.as_ref()) {
                        (Some(alias), _) => alias.name(),
                        (None, ast::Expr::Qualified(_, column)) => column,
                        (None, _) => return None,
                    };
                    ident::same(self.rules, column_name.as_str(), name.as_str())
                        .then_some((position, expr))
                }
                ast::ResultColumn::Star | ast::ResultColumn::TableStar(_) => {
                    unreachable!("bind_result_columns replaces each star")
                }
            });
        let Some((position, expr)) = named.next() else {
            return Ok(None);
        };
        if named.any(|(_, other)| other != expr) {
            bail_parse_error!("column reference \"{}\" is ambiguous", name.as_str());
        }
        Ok(Some(ast::Expr::Literal(ast::Literal::Numeric(
            (position + 1).to_string(),
        ))))
    }

    /// The column `name` of the innermost query that has such a column.
    fn unqualified_column(&mut self, name: &ast::Name) -> Result<ast::Expr> {
        for (scope, tables) in self.scopes.iter().enumerate().rev() {
            let mut with_column = tables
                .iter()
                .enumerate()
                .filter(|(_, table)| visible_column(&table.found.table, name.as_str()).is_some());
            let Some((table, _)) = with_column.next() else {
                continue;
            };
            if with_column.next().is_some() {
                bail_parse_error!("column reference \"{}\" is ambiguous", name.as_str());
            }
            return self.column_of((scope, table), name.as_str());
        }
        Err(no_such_column(name.as_str()))
    }

    fn qualified_column(
        &mut self,
        namespace: Option<&ast::Name>,
        table: &ast::Name,
        column: &ast::Name,
    ) -> Result<ast::Expr> {
        let position = self.table_named(namespace, table)?;
        self.column_of(position, column.as_str())
    }

    /// The scope, and the position in that scope, of the innermost table that
    /// the statement calls `name`.
    fn table_named(
        &self,
        namespace: Option<&ast::Name>,
        name: &ast::Name,
    ) -> Result<(usize, usize)> {
        let is_named = |table: &NamedTable| {
            ident::same(self.rules, &table.name, name.as_str())
                && namespace.is_none_or(|namespace| {
                    !table.has_written_alias
                        && ident::same(self.rules, &table.found.namespace_name, namespace.as_str())
                })
        };
        for (scope, tables) in self.scopes.iter().enumerate().rev() {
            let mut named = (0..tables.len()).filter(|table| is_named(&tables[*table]));
            let Some(table) = named.next() else {
                continue;
            };
            if named.next().is_some() {
                bail_error!(
                    AmbiguousAlias,
                    "table reference \"{}\" is ambiguous",
                    name.as_str()
                );
            }
            return Ok((scope, table));
        }
        bail_error!(
            UndefinedTable,
            "missing FROM-clause entry for table \"{}\"",
            name.as_str()
        )
    }

    /// The stored form of column `name` of the table at `position`, which is
    /// recorded as read.
    fn column_of(&mut self, (scope, table): (usize, usize), name: &str) -> Result<ast::Expr> {
        let table = &self.scopes[scope][table];
        let column =
            visible_column(&table.found.table, name).ok_or_else(|| no_such_column(name))?;
        read_of(&mut self.reads, &table.found)
            .columns
            .insert(column.name.clone());
        Ok(ast::Expr::Qualified(
            quoted(&table.alias),
            quoted(&column.name),
        ))
    }
}

/// The entry of `table` in `reads`, which is added if there is none.
fn read_of<'a>(reads: &'a mut Vec<TableRead>, table: &FoundTable) -> &'a mut TableRead {
    let key = table.table.name.key();
    let position = reads
        .iter()
        .position(|read| read.namespace == table.namespace && read.table == key)
        .unwrap_or_else(|| {
            reads.push(TableRead {
                namespace: table.namespace,
                table: key,
                columns: BTreeSet::new(),
            });
            reads.len() - 1
        });
    &mut reads[position]
}

fn visible_column<'a>(table: &'a BTreeTable, name: &str) -> Option<&'a Column> {
    let (_, column) = table.get_column(name)?;
    (!column.hidden()).then_some(column)
}

/// `name` in double quotes, so that a name like a keyword, such as `true`, is
/// still a name when the text is read.
fn quoted(name: &str) -> ast::Name {
    ast::Name::from_string(format!("\"{}\"", name.replace('"', "\"\"")))
}

fn no_such_column(name: &str) -> LimboError {
    LimboError::UndefinedColumn(format!("column \"{name}\" does not exist"))
}

fn not_supported(what: &str) -> LimboError {
    LimboError::NotSupported(format!("{what} is not supported in a policy"))
}
