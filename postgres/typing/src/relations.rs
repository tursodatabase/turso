use turso_ast::TableInternalId;
use turso_binder::{ColumnLookup, JoinInfo, NameSource};

use crate::catalog::Relation;

/// The tables of the FROM clause of a query, as the binder sees them.
pub(crate) struct Relations<'a>(Vec<RelationSource<'a>>);

pub(crate) struct RelationSource<'a> {
    id: TableInternalId,
    relation: &'a Relation,
}

impl<'a> Relations<'a> {
    pub(crate) fn new(relations: &'a [Relation]) -> Self {
        Relations(
            relations
                .iter()
                .enumerate()
                .map(|(index, relation)| RelationSource {
                    id: TableInternalId::from(index + 1),
                    relation,
                })
                .collect(),
        )
    }

    pub(crate) fn sources(&self) -> &[RelationSource<'a>] {
        &self.0
    }

    pub(crate) fn column_type(&self, table: TableInternalId, column: usize) -> Option<i64> {
        let source = self.0.get(usize::from(table).checked_sub(1)?)?;
        Some(source.relation.columns.get(column)?.type_id)
    }
}

impl NameSource for RelationSource<'_> {
    fn internal_id(&self) -> TableInternalId {
        self.id
    }

    fn identifier(&self) -> &str {
        self.relation
            .alias
            .as_deref()
            .unwrap_or(&self.relation.name)
    }

    fn join_info(&self) -> Option<&JoinInfo> {
        None
    }

    fn lookup_column(&self, name: &str, _include_rowid_names: bool) -> ColumnLookup {
        match self
            .relation
            .columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
        {
            Some(index) => ColumnLookup::Found(index),
            None => ColumnLookup::Missing,
        }
    }

    fn is_rowid_alias(&self, _column_index: usize) -> bool {
        false
    }
}
