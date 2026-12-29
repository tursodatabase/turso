//! The form of an expression that a catalog stores: PostgreSQL's
//! `pg_node_tree`, which `adbin`, `conbin`, `indexprs` and `indpred` hold.
//!
//! It is the typed tree of an expression, with two changes that make it
//! independent of the schema that the engine has in memory:
//!
//! - A column of the table of the expression has its number (`attnum`) and
//!   its type, as a `Var` of PostgreSQL has. The typed tree has the position
//!   of the column in the table, which changes when a column before it is
//!   dropped, and the type is in the table. With the type in the stored
//!   form, `pg_get_expr` prints the expression for a relation that is not
//!   the table of the expression.
//! - A call of an SQL function is the call, not the body of the function.
//!   The body can change with `CREATE OR REPLACE FUNCTION`.

use std::collections::BTreeMap;

use crate::attributes::{AttrNumber, ColumnNumbers};
use turso_core::ast::{Expr, TableInternalId, Typed, ValueType};
use turso_core::schema::Column;
use turso_core::{turso_assert, Result, WalkControl};

/// A node of a stored expression that [NodeTree::for_each_node] gives.
pub(crate) enum Node<'a> {
    /// A column of the table of the expression, as its number.
    Column(AttrNumber),
    Typed(&'a Typed),
}

/// An expression in the form that a catalog stores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NodeTree {
    /// The typed tree. `column` of an [Expr::Column] is the number of the
    /// column, not its position.
    tree: Expr,
    /// The type of each column that the tree reads, by the number of the
    /// column.
    column_types: BTreeMap<AttrNumber, ValueType>,
}

impl NodeTree {
    /// The stored form of `analyzed`, an expression that
    /// `analyze_new_expression` or `analyze_stored_expression` typed.
    /// `columns` are the columns of the table of the expression and
    /// `numbers` their numbers. An expression that reads no column, such as
    /// the CHECK of a domain, has no table.
    pub(crate) fn of_analyzed(
        analyzed: Expr,
        columns: &[Column],
        numbers: &ColumnNumbers,
    ) -> Result<Self> {
        Self::with_column_types(analyzed, numbers, &|position| {
            columns[position]
                .value_type()
                .expect("a column of a table of a user has a type")
        })
    }

    /// [NodeTree::of_analyzed] with `type_of`, which gives the type of the
    /// column at a position in the table.
    fn with_column_types(
        mut analyzed: Expr,
        numbers: &ColumnNumbers,
        type_of: &dyn Fn(usize) -> ValueType,
    ) -> Result<Self> {
        crate::ruleutils::keep_calls(&mut analyzed)?;
        let mut column_types = BTreeMap::new();
        turso_core::walk_expr_mut(&mut analyzed, &mut |node: &mut Expr| {
            if let Expr::Column { table, column, .. } = node {
                turso_assert!(
                    *table == TableInternalId::SELF_TABLE,
                    "a stored expression reads only the columns of its table"
                );
                let number = numbers.number(*column);
                column_types.insert(number, type_of(*column));
                *column = usize::try_from(number.stored()).expect("a column number is positive");
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(Self {
            tree: analyzed,
            column_types,
        })
    }

    /// Gives each column and each typed node of the expression to `visit`.
    /// The tree itself stays private: its columns are numbers, and code
    /// that reads a typed tree takes them for positions.
    pub(crate) fn for_each_node(&self, visit: &mut dyn FnMut(Node<'_>)) {
        turso_core::walk_expr(&self.tree, &mut |node: &Expr| {
            match node {
                Expr::Column { column, .. } => visit(Node::Column(Self::column_number(*column))),
                Expr::Typed(typed) => visit(Node::Typed(typed)),
                _ => {}
            }
            Ok(WalkControl::Continue)
        })
        .expect("the walk does not fail");
    }

    /// The number of the column that `column` of an [Expr::Column] of the
    /// tree has.
    fn column_number(column: usize) -> AttrNumber {
        i64::try_from(column)
            .ok()
            .and_then(AttrNumber::from_stored)
            .expect("a stored expression has column numbers")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(column: usize) -> Expr {
        Expr::Column {
            database: None,
            table: TableInternalId::SELF_TABLE,
            column,
            is_rowid_alias: false,
        }
    }

    /// The type of the column at `position` in the tests: the type with the
    /// oid 100 for the first column, 101 for the second one.
    fn type_of(position: usize) -> ValueType {
        ValueType {
            ty: turso_core::ast::DialectType::plain(turso_core::ast::TypeId(100 + position as u32)),
            collation: turso_core::ast::CollationId::NONE,
        }
    }

    /// The stored form of `analyzed`, an expression of a table whose columns
    /// have the numbers `numbers`.
    fn stored(analyzed: Expr, numbers: &ColumnNumbers) -> NodeTree {
        NodeTree::with_column_types(analyzed, numbers, &type_of).unwrap()
    }

    /// A column keeps its number in the stored form when the table lost a
    /// column before it, and the form has the type of the column.
    #[test]
    fn a_column_has_its_number_and_its_type() {
        let first = AttrNumber::FIRST;
        let columns = ColumnNumbers::of_new_relation(3).without(first);
        let analyzed = Expr::Parenthesized(vec![Box::new(column(0)), Box::new(column(1))]);

        let stored = stored(analyzed, &columns);

        let mut numbers = vec![];
        stored.for_each_node(&mut |node| {
            if let Node::Column(number) = node {
                numbers.push(number.stored());
            }
        });
        assert_eq!(numbers, [2, 3]);
        let types: Vec<(i64, u32)> = stored
            .column_types
            .iter()
            .map(|(number, ty)| (number.stored(), ty.ty.id.0))
            .collect();
        assert_eq!(types, [(2, 100), (3, 101)]);
    }
}
