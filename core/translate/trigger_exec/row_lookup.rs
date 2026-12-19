//! What `new.x` and `old.x` name in the body and the WHEN clause of a
//! trigger, as SQLite's lookupName (resolve.c) finds it. ALTER TABLE reads
//! the triggers with [RowReferenceWalk] when it renames a column, and when it
//! checks the INSTEAD OF triggers of the views that it changes.

use crate::ast;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::translate::emitter::Resolver;
use crate::translate::expr::WalkControl;
use crate::util::{normalize_ident, EnclosingScopes};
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

/// Walks a trigger and gives each reference `new.x` or `old.x` to
/// `on_reference`, with what the reference names. SQLite's lookupName
/// (resolve.c) looks for the qualifier in the FROM items of the query of the
/// reference, and then in the rows of the trigger. If neither has the
/// column, it does the same in the enclosing query, and so on outward. So a
/// FROM item named new hides the row NEW in its query and in the subqueries
/// of the query, when the item has the column. And the row NEW hides the
/// FROM items of the enclosing queries, when the row has the column.
pub(in crate::translate) struct RowReferenceWalk<'a, F> {
    /// The schema where a FROM item finds its table.
    schema: &'a crate::schema::Schema,
    /// The columns of the rows of the trigger.
    row_columns: &'a [crate::schema::Column],
    /// The event of the trigger, which tells which rows the trigger has.
    event: &'a ast::TriggerEvent,
    /// The table that [RowReference::FromItem] tells about, if any.
    altered_table: Option<AlteredTable<'a>>,
    /// The columns of the CTEs of each enclosing WITH clause, with the CTEs of
    /// the outer clauses, or None when the walk cannot find them.
    ctes: Vec<Option<rustc_hash::FxHashMap<String, crate::schema::view::ViewColumnSchema>>>,
    /// The FROM scopes around the expression that the walk visits, innermost
    /// last (see [crate::util::AstVisitor::enter_from_scope]).
    scopes: Vec<RowItemScope>,
    on_reference: F,
}

impl<'a, F: FnMut(&ast::Expr, RowReference)> RowReferenceWalk<'a, F> {
    pub(in crate::translate) fn new(
        schema: &'a crate::schema::Schema,
        row_columns: &'a [crate::schema::Column],
        event: &'a ast::TriggerEvent,
        altered_table: Option<AlteredTable<'a>>,
        on_reference: F,
    ) -> Self {
        Self {
            schema,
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
            crate::schema::view::extract_cte_columns(
                NamespaceId::ROOT,
                Some(with),
                self.schema,
                outer,
            )
            .ok()
        });
        self.ctes.push(ctes);
    }

    fn leave_with(&mut self) {
        self.ctes.pop();
    }

    fn enter_from_scope(&mut self, from: Option<&ast::FromClause>, enclosing: EnclosingScopes) {
        let items = from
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
                    altered: self.is_altered_table(item.table),
                })
            })
            .collect();
        self.scopes.push(RowItemScope { items, enclosing });
    }

    fn leave_from_scope(&mut self) {
        self.scopes.pop();
    }
}

impl<F> RowReferenceWalk<'_, F> {
    /// What `row.column` names where the walk is, or None when `row` is not
    /// `new` or `old`. An item whose columns the walk cannot list has every
    /// column, so that the walk does not miss a column that exists.
    fn resolve(&self, row: &str, column: &str) -> Option<RowReference> {
        let trigger_row = TriggerRow::from_qualifier(row)?;
        let rules = self.schema.ident_rules();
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
        let visible = self
            .scopes
            .iter()
            .rposition(|scope| scope.enclosing == EnclosingScopes::Hidden)
            .unwrap_or(0);
        for scope in self.scopes[visible..].iter().rev() {
            let item = scope.items.iter().find(|item| {
                crate::schema::ident::same(rules, &item.name, row)
                    && item.columns.as_deref().is_none_or(has_column)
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
        Some(if row_has_column {
            RowReference::TriggerRow
        } else {
            RowReference::Missing
        })
    }

    /// The names of the columns of `item`, a FROM item, which can be a table,
    /// a view, a subquery or a CTE. None when the walk cannot list them: a
    /// table that the schema does not have, such as a table of another
    /// database, or a CTE of a WITH clause whose columns it cannot find.
    fn item_columns(&self, item: &ast::SelectTable) -> Option<Vec<String>> {
        let no_ctes = Default::default();
        let ctes = match self.ctes.last() {
            Some(None) => return None,
            Some(Some(ctes)) => ctes,
            None => &no_ctes,
        };
        let columns = crate::schema::view::select_table_column_names(
            NamespaceId::ROOT,
            item,
            self.schema,
            ctes,
        )
        .ok()?;
        // A table that the schema does not have gives no column.
        (!columns.is_empty()).then_some(columns)
    }

    /// Whether `item`, a FROM item, is the table that the ALTER TABLE
    /// changes. A CTE hides a table of the same name.
    fn is_altered_table(&self, item: &ast::SelectTable) -> bool {
        let (Some(altered_table), ast::SelectTable::Table(table, ..)) = (&self.altered_table, item)
        else {
            return false;
        };
        let is_cte = table.namespace.is_none()
            && match self.ctes.last() {
                // The walk cannot tell, so it takes the item to be a CTE.
                Some(None) => true,
                Some(Some(ctes)) => ctes.contains_key(&normalize_ident(
                    self.schema.ident_rules(),
                    table.name.as_str(),
                )),
                None => false,
            };
        !is_cte && altered_table.is_named_by(table)
    }
}

/// A FROM item named `new` or `old` (see [RowReferenceWalk]).
struct RowItem {
    name: String,
    /// The names of the columns of the item, or None where the walk cannot
    /// list them, such as for a table of another database.
    columns: Option<Vec<String>>,
    /// Whether the item is the table that the ALTER TABLE changes.
    altered: bool,
}

/// The FROM items named `new` or `old` of a scope of [RowReferenceWalk].
struct RowItemScope {
    items: Vec<RowItem>,
    enclosing: EnclosingScopes,
}

/// The table that an ALTER TABLE changes, as a FROM item of a trigger can
/// name it.
#[derive(Clone, Copy)]
pub(in crate::translate) struct AlteredTable<'a> {
    pub(in crate::translate) resolver: &'a Resolver<'a>,
    /// The database of the trigger, which tells where a name finds its table.
    pub(in crate::translate) trigger_database_id: usize,
    pub(in crate::translate) namespace: NamespaceRef,
    /// The normalized name of the table.
    pub(in crate::translate) name: &'a str,
}

impl AlteredTable<'_> {
    /// Whether `table`, a table that a FROM clause of the trigger names, is
    /// this table.
    fn is_named_by(&self, table: &ast::QualifiedName) -> bool {
        crate::schema::ident::same(
            self.resolver.schema().ident_rules(),
            table.name.as_str(),
            self.name,
        ) && super::trigger_table_namespace(
            self.resolver,
            self.trigger_database_id,
            table.name.as_str(),
            table.namespace.as_ref().map(|db| db.as_str()),
        ) == Some(self.namespace)
    }
}
