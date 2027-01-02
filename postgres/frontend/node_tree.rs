//! The form of an expression that a catalog stores: PostgreSQL's
//! `pg_node_tree`, which `adbin`, `conbin`, `indexprs` and `indpred` hold.
//!
//! It is the typed tree of an expression, with three changes that make it
//! independent of the schema that the engine has in memory:
//!
//! - A column of the table of the expression has its number (`attnum`) and
//!   its type, as a `Var` of PostgreSQL has. The typed tree has the position
//!   of the column in the table, which changes when a column before it is
//!   dropped, and the type is in the table. With the type in the stored
//!   form, `pg_get_expr` prints the expression for a relation that is not
//!   the table of the expression. A column of a trigger WHEN condition also
//!   has the row that it reads: [TableInternalId::OLD_ROW] or
//!   [TableInternalId::NEW_ROW].
//! - A call of an SQL function is the call, not the body of the function.
//!   The body can change with `CREATE OR REPLACE FUNCTION`.
//! - The whole row of a table ([Typed::WholeRow]) has no fields. As a `Var`
//!   with the number 0 of PostgreSQL, it is the columns that the table has
//!   when a statement reads the row.

use std::collections::BTreeMap;

use crate::attributes::{AttrNumber, ColumnNumbers};
use crate::node_text;
use turso_core::ast::{Expr, TableInternalId, Typed, ValueType};
use turso_core::schema::Column;
use turso_core::{turso_assert, Result, WalkControl};

/// A node of a stored expression that [NodeTree::for_each_node] gives.
pub(crate) enum Node<'a> {
    /// A column of the table of the expression, as its number.
    Column(AttrNumber),
    Typed(&'a Typed),
}

/// The version of the text that [NodeTree::encode] writes.
///
/// The text has the fields of each node of the tree, in their order. So if
/// someone changes a node that an expression can have, an old text no longer
/// means the same. Raise this number then. A text with another number is
/// refused and never read wrongly. PostgreSQL has the same rule: a major
/// version reads only the `pg_node_tree` that it wrote itself.
const VERSION: u32 = 1;

/// The three parts of the text of a [NodeTree], as the writer needs them.
#[derive(serde::Serialize)]
struct Written<'a> {
    version: u32,
    column_types: &'a BTreeMap<i64, ValueType>,
    #[serde(with = "node_text::chains")]
    tree: &'a Expr,
}

/// The same three parts, as the reader gives them back.
#[derive(serde::Deserialize)]
struct Read {
    version: u32,
    column_types: BTreeMap<i64, ValueType>,
    #[serde(with = "node_text::chains")]
    tree: Expr,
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
            if let Expr::Typed(typed) = node {
                if let Typed::WholeRow { row_id, fields, .. } = &mut **typed {
                    *row_id = None;
                    fields.clear();
                }
            }
            if let Expr::Column { table, column, .. } = node {
                turso_assert!(
                    matches!(
                        *table,
                        TableInternalId::SELF_TABLE
                            | TableInternalId::OLD_ROW
                            | TableInternalId::NEW_ROW
                    ),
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

    /// Writes the expression as the text that goes into a catalog column of
    /// the type `pg_node_tree`. [node_text] says how the text looks.
    ///
    /// It fails with 0A000 when the expression has too many levels in one
    /// another, because the reader could not read that text back. A very deep
    /// text is written on its own thread. If that thread cannot start, the
    /// error is the same.
    pub(crate) fn encode(&self) -> Result<String> {
        let column_types = self
            .column_types
            .iter()
            .map(|(number, ty)| (number.stored(), *ty))
            .collect();
        let written = Written {
            version: VERSION,
            column_types: &column_types,
            tree: &self.tree,
        };
        match node_text::to_text(&written) {
            Ok(text) => Ok(text),
            Err(node_text::Error::TooDeep) => Err(crate::environment::unsupported(format!(
                "an expression that the catalog stores with more than {} levels is not supported",
                node_text::MAX_DEPTH
            ))),
            Err(node_text::Error::Invalid(reason)) => {
                unreachable!("a typed tree has a text: {reason}")
            }
        }
    }

    /// Reads back a text that [NodeTree::encode] wrote. The answer is None
    /// when `stored` is not such a text, or when it has another version
    /// number.
    pub(crate) fn decode(stored: &str) -> Option<Self> {
        let read: Read = node_text::from_text(stored).ok()?;
        if read.version != VERSION {
            return None;
        }
        let column_types = read
            .column_types
            .into_iter()
            .map(|(number, ty)| Some((AttrNumber::from_stored(number)?, ty)))
            .collect::<Option<BTreeMap<_, _>>>()?;
        // Check each column that the tree reads: its number must be a column
        // number, and the text must have its type.
        let mut has_each_type = true;
        turso_core::walk_expr(&read.tree, &mut |node: &Expr| {
            if let Expr::Column { column, .. } = node {
                has_each_type &= i64::try_from(*column)
                    .ok()
                    .and_then(AttrNumber::from_stored)
                    .is_some_and(|number| column_types.contains_key(&number));
            }
            Ok(WalkControl::Continue)
        })
        .expect("the walk does not fail");
        has_each_type.then_some(Self {
            tree: read.tree,
            column_types,
        })
    }

    /// The text that a `pg_node_tree` column holds for a list of
    /// expressions, as `pg_index.indexprs` does: the list of the texts of
    /// the expressions. So a list has no more levels than its expressions.
    /// It fails as [NodeTree::encode] does.
    pub(crate) fn encode_list(trees: &[NodeTree]) -> Result<String> {
        let texts = trees
            .iter()
            .map(NodeTree::encode)
            .collect::<Result<Vec<String>>>()?;
        Ok(node_text::to_text(&texts).expect("a list of texts has one level"))
    }

    /// The expressions that `stored`, a text of [NodeTree::encode_list],
    /// holds. None when `stored` is not such a text, or when another
    /// version of the form wrote an expression.
    pub(crate) fn decode_list(stored: &str) -> Option<Vec<Self>> {
        let texts: Vec<String> = node_text::from_text(stored).ok()?;
        texts.iter().map(|text| Self::decode(text)).collect()
    }

    /// The expression without a COLLATE around the whole of it.
    /// PostgreSQL prints the COLLATE of an index key after the key.
    pub(crate) fn without_collate(&self) -> Self {
        let mut tree = &self.tree;
        while let Expr::Typed(typed) = tree {
            let Typed::Collate { arg, .. } = &**typed else {
                break;
            };
            tree = arg;
        }
        Self {
            tree: tree.clone(),
            column_types: self.column_types.clone(),
        }
    }

    /// Gives the tree in the form that the engine uses. In this form a
    /// column is not its number. It is its position in the table. `columns`
    /// says which position each column number has in that table. The fields
    /// of a whole row are all these columns.
    ///
    /// The answer is None when the tree reads a column number that the table
    /// does not have.
    pub(crate) fn analyzed(&self, columns: &ColumnNumbers) -> Option<Expr> {
        let mut analyzed = self.tree.clone();
        let mut has_each_column = true;
        turso_core::walk_expr_mut(&mut analyzed, &mut |node: &mut Expr| {
            if let Expr::Typed(typed) = node {
                if let Typed::WholeRow { table, fields, .. } = &mut **typed {
                    let field = |column| Expr::Column {
                        database: None,
                        table: *table,
                        column,
                        is_rowid_alias: false,
                    };
                    *fields = (0..columns.numbers().count()).map(field).collect();
                    // The new fields already have positions.
                    return Ok(WalkControl::SkipChildren);
                }
            }
            if let Expr::Column { column, .. } = node {
                match columns.position(Self::column_number(*column)) {
                    Some(position) => *column = position,
                    None => has_each_column = false,
                }
            }
            Ok(WalkControl::Continue)
        })
        .expect("the walk does not fail");
        has_each_column.then_some(analyzed)
    }

    /// The type of each column that the expression reads. The key is the
    /// number of the column.
    pub(crate) fn column_types(&self) -> &BTreeMap<AttrNumber, ValueType> {
        &self.column_types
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
        assert_eq!(
            stored.analyzed(&columns),
            Some(Expr::Parenthesized(vec![
                Box::new(column(0)),
                Box::new(column(1))
            ]))
        );
        // The table lost the column 2.
        let fewer = columns.without(AttrNumber::from_stored(2).unwrap());
        assert_eq!(stored.analyzed(&fewer), None);
    }

    #[test]
    fn the_text_gives_the_same_expression() {
        let columns = ColumnNumbers::of_new_relation(2);
        let analyzed = Expr::Parenthesized(vec![Box::new(column(0)), Box::new(column(1))]);
        let stored = stored(analyzed, &columns);

        let text = stored.encode().unwrap();
        assert_eq!(
            text,
            "(1 [2 1 ((100 -1) 0) 2 ((101 -1) 0)] \
             <Parenthesized [2 <Column ~ 0 1 f> <Column ~ 0 2 f>]>)"
        );
        assert_eq!(NodeTree::decode(&text), Some(stored));
    }

    /// The fields of a whole row are the columns that the table has when the
    /// tree is read, not those that it had when the tree was stored.
    #[test]
    fn a_whole_row_has_the_columns_of_the_table() {
        let whole_row = |fields: Vec<Expr>| {
            Expr::Typed(Box::new(Typed::WholeRow {
                table: TableInternalId::SELF_TABLE,
                row_id: None,
                fields,
                colnames: None,
                ty: turso_core::ast::TypeId(16384),
            }))
        };
        let columns = ColumnNumbers::of_new_relation(2);

        let stored = stored(whole_row(vec![column(0), column(1)]), &columns);

        assert!(stored.column_types().is_empty());
        let stored = NodeTree::decode(&stored.encode().unwrap()).unwrap();
        for count in [1, 3] {
            assert_eq!(
                stored.analyzed(&ColumnNumbers::of_new_relation(count)),
                Some(whole_row((0..count).map(column).collect()))
            );
        }
    }

    #[test]
    fn the_text_of_a_list_gives_the_same_trees() {
        let columns = ColumnNumbers::of_new_relation(2);
        let trees: Vec<NodeTree> = [0, 1]
            .into_iter()
            .map(|position| stored(column(position), &columns))
            .collect();

        let text = NodeTree::encode_list(&trees).unwrap();
        assert_eq!(NodeTree::decode_list(&text), Some(trees.clone()));
        // The text of one expression is not the text of a list.
        assert_eq!(NodeTree::decode_list(&trees[0].encode().unwrap()), None);
        assert_eq!(NodeTree::decode(&text), None);
    }

    #[test]
    fn a_text_of_another_form_is_not_an_expression() {
        for other in [
            "",
            r#"{"adbin":16390}"#,
            // Another version.
            "(0 [0] <Parenthesized [0]>)",
            // The column 2 has no type.
            "(1 [1 1 ((100 -1) 0)] <Column ~ 0 2 f>)",
            // 0 is not the number of a column.
            "(1 [1 0 ((100 -1) 0)] <Column ~ 0 0 f>)",
        ] {
            assert_eq!(NodeTree::decode(other), None, "{other}");
        }
    }

    /// An expression that is too deep has no text. So the statement that
    /// wants to write it into the catalog gets an error, and the catalog
    /// never holds a text that the reader cannot read.
    #[test]
    fn an_expression_that_is_too_deep_is_not_stored() {
        let nested = |levels: usize| {
            (0..levels).fold(column(0), |inner, _| {
                Expr::Parenthesized(vec![Box::new(inner)])
            })
        };
        let columns = ColumnNumbers::of_new_relation(1);
        // Count the levels. Each pair of parentheses is two levels. The text
        // has one level around the whole tree. The column is one more.
        let deepest = (node_text::MAX_DEPTH - 2) / 2;
        let with = |levels| NodeTree::with_column_types(nested(levels), &columns, &type_of);
        let stored = with(deepest).unwrap();
        assert_eq!(NodeTree::decode(&stored.encode().unwrap()), Some(stored));
        let Err(error) = with(deepest + 1).unwrap().encode() else {
            panic!("an expression with one more level has a text");
        };
        assert!(
            error.to_string().contains("more than 512 levels"),
            "{error}"
        );
    }
}
