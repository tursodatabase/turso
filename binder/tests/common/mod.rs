use turso_ast::{Name, TableInternalId};
use turso_binder::{ColumnLookup, JoinInfo, JoinType, NameSource};

pub struct MockTable {
    pub id: TableInternalId,
    pub name: &'static str,
    pub columns: Vec<&'static str>,
    pub rowid_alias: Option<usize>,
    pub join: Option<JoinInfo>,
}

impl NameSource for MockTable {
    fn internal_id(&self) -> TableInternalId {
        self.id
    }

    fn identifier(&self) -> &str {
        self.name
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

pub fn table(id: usize, columns: &[&'static str], join: Option<(JoinType, &[&str])>) -> MockTable {
    MockTable {
        id: TableInternalId::from(id),
        name: ["t0", "t1", "t2", "t3"][id],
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
