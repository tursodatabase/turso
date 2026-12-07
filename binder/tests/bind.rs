mod common;

use common::table;
use turso_ast::{Expr, Name, Operator, TableInternalId};
use turso_binder::{bind_names, NameError};

fn id(name: &str) -> Expr {
    Expr::Id(Name::from_string(name))
}

fn qualified(table: &str, column: &str) -> Expr {
    Expr::Qualified(Name::from_string(table), Name::from_string(column))
}

fn column(table: usize, column: usize) -> Expr {
    Expr::Column {
        database: None,
        table: TableInternalId::from(table),
        column,
        is_rowid_alias: false,
    }
}

fn add(lhs: Expr, rhs: Expr) -> Expr {
    Expr::Binary(Box::new(lhs), Operator::Add, Box::new(rhs))
}

#[test]
fn identifiers_inside_an_expression_become_columns() {
    let tables = [table(1, &["a", "b"], None), table(2, &["c"], None)];
    let mut expr = add(
        id("a"),
        Expr::Parenthesized(vec![Box::new(add(id("c"), id("b")))]),
    );
    bind_names(&mut expr, &tables).unwrap();
    assert_eq!(
        expr,
        add(
            column(1, 0),
            Expr::Parenthesized(vec![Box::new(add(column(2, 0), column(1, 1)))])
        )
    );
}

#[test]
fn a_qualified_name_picks_its_table() {
    let tables = [table(1, &["a"], None), table(2, &["a"], None)];
    let mut expr = qualified("t2", "a");
    bind_names(&mut expr, &tables).unwrap();
    assert_eq!(expr, column(2, 0));
}

#[test]
fn an_unknown_name_is_an_error() {
    let tables = [table(1, &["a"], None)];
    assert_eq!(
        bind_names(&mut id("z"), &tables),
        Err(NameError::NoSuchColumn("z".into()))
    );
    assert_eq!(
        bind_names(&mut qualified("t1", "z"), &tables),
        Err(NameError::NoSuchColumn("t1.z".into()))
    );
}

#[test]
fn an_unqualified_name_in_two_tables_is_ambiguous() {
    let tables = [table(1, &["a"], None), table(2, &["a"], None)];
    assert_eq!(
        bind_names(&mut id("a"), &tables),
        Err(NameError::AmbiguousColumn("a".into()))
    );
}
