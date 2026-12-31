//! A relation of the schema: what the name of a table, a view, a sequence or an index
//! in a statement means.

use bitflags::bitflags;

use super::{Index, RelationKind, Schema, Sequence, Table, View};
use crate::incremental::view::IncrementalView;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::sync::{Arc, Mutex};

bitflags! {
    /// A set of kinds of relation. A statement says with it which relations it accepts
    /// where it names one.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct RelationKinds: u8 {
        const TABLE = 1;
        const VIEW = 1 << 1;
        const MATERIALIZED_VIEW = 1 << 2;
        const SEQUENCE = 1 << 3;
        const INDEX = 1 << 4;
        /// The kinds that a statement on a table accepts: a table, and a view or a
        /// materialized view, which the statement changes or refuses with its own
        /// message.
        const TABLES_AND_VIEWS = Self::TABLE.bits()
            | Self::VIEW.bits()
            | Self::MATERIALIZED_VIEW.bits();
        /// The kinds that a statement can read rows from.
        const TABLE_LIKE = Self::TABLE.bits()
            | Self::VIEW.bits()
            | Self::MATERIALIZED_VIEW.bits()
            | Self::SEQUENCE.bits();
    }
}

impl RelationKinds {
    /// Whether the set has `kind`.
    pub fn accepts(self, kind: RelationKind) -> bool {
        self.contains(match kind {
            RelationKind::Table => Self::TABLE,
            RelationKind::View => Self::VIEW,
            RelationKind::MaterializedView => Self::MATERIALIZED_VIEW,
            RelationKind::Sequence => Self::SEQUENCE,
            RelationKind::Index => Self::INDEX,
        })
    }
}

/// A relation that a name in a statement means.
#[derive(Clone)]
pub struct Relation {
    /// The namespace that has the relation.
    pub namespace: NamespaceRef,
    pub kind: RelationKind,
    pub object: RelationObject,
}

impl Relation {
    /// The index, when the relation is one.
    pub(crate) fn into_index(self) -> Option<Arc<Index>> {
        match self.object {
            RelationObject::Index(index) => Some(index),
            _ => None,
        }
    }

    /// The table of the relation: the relation itself, or the table that holds the rows
    /// of a materialized view. None for a relation of another kind.
    pub(crate) fn into_table(self) -> Option<Arc<Table>> {
        match self.object {
            RelationObject::Table(table) => Some(table),
            _ => None,
        }
    }
}

/// What the schema holds for a relation.
#[derive(Clone)]
pub enum RelationObject {
    /// A table, or the table that holds the rows of a materialized view.
    Table(Arc<Table>),
    View(Arc<View>),
    /// A materialized view that has no table.
    MaterializedView(Arc<Mutex<IncrementalView>>),
    Sequence(Arc<Sequence>),
    Index(Arc<Index>),
}

impl Schema {
    /// The relation `name` of `namespace`, a namespace of this schema, when it is of one
    /// of `kinds`.
    pub fn relation(
        &self,
        namespace: NamespaceRef,
        name: &str,
        kinds: RelationKinds,
    ) -> Option<Relation> {
        let (kind, object) = self.relation_object(namespace.id, name, kinds)?;
        Some(Relation {
            namespace,
            kind,
            object,
        })
    }

    /// What the schema holds for the relation `name` of `namespace`, and its kind, when
    /// it is of one of `kinds`: a table, a view, a materialized view that has no table,
    /// a sequence or an index, in this order. The table of a materialized view is a
    /// materialized view.
    pub(super) fn relation_object(
        &self,
        id: NamespaceId,
        name: &str,
        kinds: RelationKinds,
    ) -> Option<(RelationKind, RelationObject)> {
        let found = |kind: RelationKind, object: RelationObject| {
            kinds.accepts(kind).then_some((kind, object))
        };
        let materialized_view = self.get_materialized_view(id, name);
        let table = self.get_table(id, name).and_then(|table| {
            let kind = if materialized_view.is_some() {
                RelationKind::MaterializedView
            } else {
                RelationKind::Table
            };
            found(kind, RelationObject::Table(table))
        });
        table
            .or_else(|| {
                let view = self.get_view(id, name)?;
                found(RelationKind::View, RelationObject::View(view))
            })
            .or_else(|| {
                let view = materialized_view?;
                found(
                    RelationKind::MaterializedView,
                    RelationObject::MaterializedView(view),
                )
            })
            .or_else(|| {
                let sequence = self.get_sequence(id, name)?.clone();
                found(RelationKind::Sequence, RelationObject::Sequence(sequence))
            })
            .or_else(|| {
                let index = self.get_index_by_name(id, name)?.clone();
                found(RelationKind::Index, RelationObject::Index(index))
            })
    }
}
