//! What `new.x` and `old.x` name in the body and the WHEN clause of a
//! trigger, as SQLite's lookupName (resolve.c) finds it. The run of a
//! trigger reads the rows of the trigger only for the names that
//! [RowItemTables::references_to_from_items] does not give. ALTER TABLE reads
//! the triggers with [RowReferenceWalk] when it renames a column, and when it
//! checks the INSTEAD OF triggers of the views that it changes.

use rustc_hash::{FxHashMap, FxHashSet};

use crate::ast;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::view::ViewColumnSchema;
use crate::schema::{Column, Schema};
use crate::translate::emitter::Resolver;
use crate::translate::expr::WalkControl;
use crate::util::{normalize_ident, EnclosingScopes, FromScope};
use crate::Result;

use super::TriggerRow;

/// What a reference `new.x` or `old.x` of a trigger names, as SQLite's
/// lookupName (resolve.c) finds it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::translate) enum RowReference {
    /// A column of a FROM item named `new` or `old`. `altered` tells whether
    /// the item is the table that the ALTER TABLE changes.
    FromItem { altered: bool },
    /// A column of the row NEW or OLD of the trigger.
    TriggerRow,
    /// No column. The trigger fails with "no such column".
    Missing,
}

/// Where the FROM items of a trigger find their tables, for a
/// [RowReferenceWalk].
#[derive(Clone, Copy)]
pub(in crate::translate) struct RowItemTables<'a> {
    pub(in crate::translate) resolver: &'a Resolver<'a>,
    /// The database of the trigger, whose rules find the table of a name
    /// (see [super::trigger_table_namespace]). A subquery and a CTE find
    /// their tables in the schema of this database only. So a `*` in a
    /// subquery of a TEMP trigger gives no column for a table of main, and
    /// such an item does not hide the row.
    pub(in crate::translate) trigger_database_id: usize,
    /// Schemas that the walk reads in place of the schemas of their
    /// databases, such as copies of a schema before or after an ALTER TABLE.
    pub(in crate::translate) schemas: &'a [(usize, &'a Schema)],
}

impl RowItemTables<'_> {
    /// The references `new.x` and `old.x` in `part`, a part of a trigger on a
    /// table with the columns `row_columns`, whose event is `event`, that name
    /// a FROM item (see [RowReferenceWalk]). The run of the trigger leaves
    /// them to the binding of the statement, which finds the item, and reads
    /// the rows of the trigger for the other references. The set holds the
    /// addresses of the expressions, so it is valid while the expressions do
    /// not move. It is empty when the dialect does not let FROM items hide the
    /// rows (see [crate::Dialect::trigger_rows_after_from_items]).
    pub(super) fn references_to_from_items(
        self,
        row_columns: &[Column],
        event: &ast::TriggerEvent,
        part: TriggerPart<'_>,
    ) -> Result<FxHashSet<*const ast::Expr>> {
        let mut references = FxHashSet::default();
        let mut walk = RowReferenceWalk::new(
            self,
            row_columns,
            event,
            None,
            |expr: &ast::Expr, reference: RowReference| {
                if matches!(reference, RowReference::FromItem { .. }) {
                    references.insert(std::ptr::from_ref(expr));
                }
            },
        );
        if walk.items_hide_rows {
            match part {
                TriggerPart::Statement(statement) => crate::util::visit_stmt(statement, &mut walk)?,
                TriggerPart::Expression(expr) => {
                    crate::util::visit_expr_with_subqueries(expr, &mut walk)?
                }
            }
        }
        drop(walk);
        Ok(references)
    }

    /// Calls `f` with the schema of the database `database_id`, or with the
    /// schema of [Self::schemas] for it.
    fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
        match self.schemas.iter().find(|(id, _)| *id == database_id) {
            Some((_, schema)) => f(schema),
            None => self.resolver.with_schema(database_id, f),
        }
    }

    /// The names of the columns of the table or view `table`, which a FROM
    /// clause of the trigger, or the target of one of its statements, names.
    /// None when the database of the name does not have it.
    fn table_columns(&self, table: &ast::QualifiedName) -> Option<Vec<String>> {
        let name = table.name.as_str();
        let namespace = super::trigger_table_namespace(
            self.resolver,
            self.trigger_database_id,
            name,
            table.namespace.as_ref().map(|db| db.as_str()),
        )?;
        self.with_schema(namespace.database_id, |schema| {
            if let Some(table) = schema.get_table(namespace.id, name) {
                return Some(
                    table
                        .columns()
                        .iter()
                        .map(|column| column.name.clone())
                        .collect(),
                );
            }
            let view = schema.get_view(namespace.id, name)?;
            let columns =
                crate::schema::view::current_view_columns(namespace.id, &view, schema).ok()?;
            Some(columns.iter().map(|column| column.name.clone()).collect())
        })
    }
}

/// A part of a trigger that [RowItemTables::references_to_from_items] reads.
pub(super) enum TriggerPart<'a> {
    /// A statement of the body.
    Statement(&'a ast::Stmt),
    /// The WHEN clause, or a value that the body assigns to a column of NEW.
    Expression(&'a ast::Expr),
}

/// Walks a trigger and gives each reference `new.x` or `old.x` to
/// `on_reference`, with what the reference names. SQLite's lookupName
/// (resolve.c) looks for the qualifier in the FROM items of the query of the
/// reference, and then in the rows of the trigger. If neither has the
/// column, it does the same in the enclosing query, and so on outward. So a
/// FROM item named new hides the row NEW in its query and in the subqueries
/// of the query, when the item has the column. And the row NEW hides the
/// FROM items of the enclosing queries, when the row has the column. The
/// table that an UPDATE or a DELETE writes is a FROM item of the statement.
pub(in crate::translate) struct RowReferenceWalk<'a, F> {
    tables: RowItemTables<'a>,
    /// Whether a FROM item can hide a row of the trigger (see
    /// [crate::Dialect::trigger_rows_after_from_items]).
    items_hide_rows: bool,
    /// The columns of the rows of the trigger.
    row_columns: &'a [Column],
    /// The event of the trigger, which tells which rows the trigger has.
    event: &'a ast::TriggerEvent,
    /// The namespace and the normalized name of the table that an ALTER
    /// TABLE changes, which [RowReference::FromItem] tells about, if any.
    altered_table: Option<(NamespaceRef, &'a str)>,
    /// The columns of the CTEs of each enclosing WITH clause, with the CTEs of
    /// the outer clauses, or None when the walk cannot find them.
    ctes: Vec<Option<FxHashMap<String, ViewColumnSchema>>>,
    /// The FROM scopes around the expression that the walk visits, innermost
    /// last (see [crate::util::AstVisitor::enter_from_scope]).
    scopes: Vec<RowItemScope>,
    on_reference: F,
}

impl<'a, F: FnMut(&ast::Expr, RowReference)> RowReferenceWalk<'a, F> {
    pub(in crate::translate) fn new(
        tables: RowItemTables<'a>,
        row_columns: &'a [Column],
        event: &'a ast::TriggerEvent,
        altered_table: Option<(NamespaceRef, &'a str)>,
        on_reference: F,
    ) -> Self {
        Self {
            tables,
            items_hide_rows: tables
                .resolver
                .catalog
                .dialect
                .trigger_rows_after_from_items(),
            row_columns,
            event,
            altered_table,
            ctes: Vec::new(),
            scopes: Vec::new(),
            on_reference,
        }
    }
}

impl<F: FnMut(&ast::Expr, RowReference)> crate::util::AstVisitor for RowReferenceWalk<'_, F> {
    fn expr(&mut self, expr: &ast::Expr) -> Result<WalkControl> {
        if let ast::Expr::Qualified(row, column) = expr {
            if let Some(reference) = self.resolve(row.as_str(), column.as_str()) {
                (self.on_reference)(expr, reference);
            }
        }
        Ok(WalkControl::Continue)
    }

    fn enter_with(&mut self, with: &ast::With) {
        let no_ctes = Default::default();
        let outer = match self.ctes.last() {
            Some(None) => None,
            Some(Some(ctes)) => Some(ctes),
            None => Some(&no_ctes),
        };
        let ctes = outer.and_then(|outer| {
            self.tables
                .with_schema(self.tables.trigger_database_id, |schema| {
                    crate::schema::view::extract_cte_columns(
                        NamespaceId::ROOT,
                        Some(with),
                        schema,
                        outer,
                    )
                })
                .ok()
        });
        self.ctes.push(ctes);
    }

    fn leave_with(&mut self) {
        self.ctes.pop();
    }

    fn enter_from_scope(&mut self, scope: FromScope<'_>, enclosing: EnclosingScopes) {
        let target = scope.target.and_then(|target| {
            let name = target.alias.as_ref().unwrap_or(&target.name).as_str();
            TriggerRow::from_qualifier(name)?;
            Some(RowItem {
                name: name.to_owned(),
                columns: self.tables.table_columns(target),
                altered: self.is_altered(target),
            })
        });
        let from_items = scope
            .from
            .map(crate::util::sqlite_from_items)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|item| {
                let name = match (item.alias, item.table) {
                    (Some(alias), _) => alias.as_str(),
                    (
                        None,
                        ast::SelectTable::Table(table, ..) | ast::SelectTable::TableCall(table, ..),
                    ) => table.name.as_str(),
                    (None, ast::SelectTable::Select { .. } | ast::SelectTable::Sub(..)) => {
                        return None
                    }
                };
                TriggerRow::from_qualifier(name)?;
                Some(RowItem {
                    name: name.to_owned(),
                    columns: self.item_columns(item.table),
                    altered: self.is_altered_item(item.table),
                })
            });
        let items = target.into_iter().chain(from_items).collect();
        self.scopes.push(RowItemScope { items, enclosing });
    }

    fn leave_from_scope(&mut self) {
        self.scopes.pop();
    }
}

impl<F> RowReferenceWalk<'_, F> {
    /// What `row.column` names where the walk is, or None when `row` is not
    /// `new` or `old`.
    fn resolve(&self, row: &str, column: &str) -> Option<RowReference> {
        let trigger_row = TriggerRow::from_qualifier(row)?;
        let rules = self.tables.resolver.schema().ident_rules();
        let has_column = |columns: &[String]| {
            columns
                .iter()
                .any(|name| crate::schema::ident::same(rules, name, column))
        };
        let row_has_column = trigger_row.exists_for(self.event)
            && self
                .row_columns
                .iter()
                .any(|candidate| crate::schema::ident::same(rules, &candidate.name, column));
        if self.items_hide_rows {
            let visible = self
                .scopes
                .iter()
                .rposition(|scope| scope.enclosing == EnclosingScopes::Hidden)
                .unwrap_or(0);
            for scope in self.scopes[visible..].iter().rev() {
                // An item whose columns the walk cannot list does not hide the
                // row. The run of the trigger reads the row for such a name,
                // as it did before it read the FROM items.
                let item = scope.items.iter().find(|item| {
                    crate::schema::ident::same(rules, &item.name, row)
                        && item.columns.as_deref().is_some_and(has_column)
                });
                if let Some(item) = item {
                    return Some(RowReference::FromItem {
                        altered: item.altered,
                    });
                }
                if row_has_column {
                    return Some(RowReference::TriggerRow);
                }
            }
        }
        Some(if row_has_column {
            RowReference::TriggerRow
        } else {
            RowReference::Missing
        })
    }

    /// The names of the columns of `item`, a FROM item, which can be a table,
    /// a view, a subquery or a CTE. None when the walk cannot list them: a
    /// table that no database has, or a CTE of a WITH clause whose columns it
    /// cannot find.
    fn item_columns(&self, item: &ast::SelectTable) -> Option<Vec<String>> {
        let no_ctes = Default::default();
        let ctes = match self.ctes.last() {
            Some(None) => return None,
            Some(Some(ctes)) => ctes,
            None => &no_ctes,
        };
        if let ast::SelectTable::Table(table, ..) = item {
            if !self.is_cte(table) {
                return self.tables.table_columns(table);
            }
        }
        let columns = self
            .tables
            .with_schema(self.tables.trigger_database_id, |schema| {
                crate::schema::view::select_table_column_names(
                    NamespaceId::ROOT,
                    item,
                    schema,
                    ctes,
                )
            })
            .ok()?;
        // A table-valued function that the schema does not have gives no
        // column.
        (!columns.is_empty()).then_some(columns)
    }

    /// Whether the name `table` of a FROM item names a CTE. A CTE hides a
    /// table of the same name. When the walk cannot find the CTEs, it takes
    /// the item to be one.
    fn is_cte(&self, table: &ast::QualifiedName) -> bool {
        table.namespace.is_none()
            && match self.ctes.last() {
                Some(None) => true,
                Some(Some(ctes)) => ctes.contains_key(&normalize_ident(
                    self.tables.resolver.schema().ident_rules(),
                    table.name.as_str(),
                )),
                None => false,
            }
    }

    /// Whether `item`, a FROM item, is the table that the ALTER TABLE
    /// changes.
    fn is_altered_item(&self, item: &ast::SelectTable) -> bool {
        matches!(item, ast::SelectTable::Table(table, ..) if !self.is_cte(table) && self.is_altered(table))
    }

    /// Whether `table`, a table that the trigger names, is the table that the
    /// ALTER TABLE changes.
    fn is_altered(&self, table: &ast::QualifiedName) -> bool {
        let Some((namespace, name)) = self.altered_table else {
            return false;
        };
        crate::schema::ident::same(
            self.tables.resolver.schema().ident_rules(),
            table.name.as_str(),
            name,
        ) && super::trigger_table_namespace(
            self.tables.resolver,
            self.tables.trigger_database_id,
            table.name.as_str(),
            table.namespace.as_ref().map(|db| db.as_str()),
        ) == Some(namespace)
    }
}

/// A FROM item named `new` or `old` (see [RowReferenceWalk]).
struct RowItem {
    name: String,
    /// The names of the columns of the item, or None where the walk cannot
    /// list them.
    columns: Option<Vec<String>>,
    /// Whether the item is the table that the ALTER TABLE changes.
    altered: bool,
}

/// The FROM items named `new` or `old` of a scope of [RowReferenceWalk].
struct RowItemScope {
    items: Vec<RowItem>,
    enclosing: EnclosingScopes,
}
