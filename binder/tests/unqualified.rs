use turso_ast::{Expr, Name, TableInternalId};
use turso_binder::{
    resolve_unqualified_column_except, ColumnLookup, JoinInfo, JoinType, NameError, NameSource,
};

struct MockTable {
    id: TableInternalId,
    columns: Vec<&'static str>,
    rowid_alias: Option<usize>,
    join: Option<JoinInfo>,
}

impl NameSource for MockTable {
    fn internal_id(&self) -> TableInternalId {
        self.id
    }

    fn join_info(&self) -> Option<&JoinInfo> {
        self.join.as_ref()
    }

    fn lookup_column(&self, name: &str, _include_rowid_names: bool) -> ColumnLookup {
        match self
            .columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
        {
            Some(index) => ColumnLookup::Found(index),
            None => ColumnLookup::Missing,
        }
    }

    fn is_rowid_alias(&self, column_index: usize) -> bool {
        self.rowid_alias == Some(column_index)
    }
}

fn table(id: usize, columns: &[&'static str], join: Option<(JoinType, &[&str])>) -> MockTable {
    MockTable {
        id: TableInternalId::from(id),
        columns: columns.to_vec(),
        rowid_alias: (columns.first() == Some(&"id")).then_some(0),
        join: join.map(|(join_type, using)| JoinInfo {
            join_type,
            using: using.iter().map(|name| Name::from_string(*name)).collect(),
            no_reorder: false,
            lateral: false,
        }),
    }
}

fn column(id: usize, column: usize, is_rowid_alias: bool) -> Expr {
    Expr::Column {
        database: None,
        table: TableInternalId::from(id),
        column,
        is_rowid_alias,
    }
}

fn resolve(tables: &[MockTable], name: &str) -> Result<Option<Expr>, NameError> {
    resolve_unqualified_column_except(tables, name, &[]).map(|found| found.map(|f| f.expr))
}

#[test]
fn a_name_in_one_table_binds_to_its_column() {
    let tables = [table(1, &["id", "a"], None), table(2, &["b"], None)];
    assert_eq!(resolve(&tables, "a"), Ok(Some(column(1, 1, false))));
    assert_eq!(resolve(&tables, "id"), Ok(Some(column(1, 0, true))));
    assert_eq!(resolve(&tables, "B"), Ok(Some(column(2, 0, false))));
    assert_eq!(resolve(&tables, "zzz"), Ok(None));
}

#[test]
fn a_name_in_two_tables_is_ambiguous() {
    let tables = [table(1, &["a"], None), table(2, &["a"], None)];
    assert_eq!(
        resolve(&tables, "a"),
        Err(NameError::AmbiguousColumn("a".into()))
    );
}

#[test]
fn inner_join_using_keeps_the_left_column() {
    let tables = [
        table(1, &["a"], None),
        table(2, &["a"], Some((JoinType::Inner, &["a"]))),
    ];
    assert_eq!(resolve(&tables, "a"), Ok(Some(column(1, 0, false))));
}

#[test]
fn right_join_using_takes_the_right_column() {
    let tables = [
        table(1, &["a"], None),
        table(2, &["a"], Some((JoinType::RightOuter, &["a"]))),
    ];
    assert_eq!(resolve(&tables, "a"), Ok(Some(column(2, 0, false))));
}

#[test]
fn full_join_using_merges_both_columns() {
    let tables = [
        table(1, &["a"], None),
        table(2, &["a"], Some((JoinType::FullOuter, &["a"]))),
    ];
    assert_eq!(
        resolve(&tables, "a"),
        Ok(Some(Expr::MergedColumn(vec![
            Box::new(column(1, 0, false)),
            Box::new(column(2, 0, false)),
        ])))
    );
}

#[test]
fn an_excluded_table_has_no_columns() {
    let tables = [table(1, &["a"], None), table(2, &["a"], None)];
    let found = resolve_unqualified_column_except(&tables, "a", &[TableInternalId::from(1)])
        .unwrap()
        .unwrap();
    assert_eq!(found.expr, column(2, 0, false));
}
