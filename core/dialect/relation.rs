//! The namespaces that a statement looks a relation name up in.

use crate::namespace::NamespaceRef;
use crate::schema::{Relation, RelationKinds, Schema};

/// Calls its argument with each namespace of a [RelationScope], in order, and the schema
/// of the database of that namespace, until the argument returns true.
type VisitNamespaces<'a> = dyn Fn(&mut dyn FnMut(NamespaceRef, &Schema) -> bool) + 'a;

/// The namespaces that a statement looks a relation name up in, in order: the namespace
/// that the name is written with, or else the lookup order of the session.
pub struct RelationScope<'a> {
    visit: &'a VisitNamespaces<'a>,
}

impl<'a> RelationScope<'a> {
    /// The scope of the namespaces that `visit` calls its argument with.
    pub fn new(visit: &'a VisitNamespaces<'a>) -> Self {
        Self { visit }
    }

    /// The relation that `name` means in SQLite for a statement that accepts `kinds`: the
    /// first relation of one of `kinds`. A relation of another kind does not stop the
    /// lookup, with one exception. A sequence shares the names of the tables and views of
    /// its database. So for a statement that accepts a table or a view, the name means a
    /// sequence that comes first, also when the statement does not accept a sequence.
    pub fn first_relation(&self, name: &str, kinds: RelationKinds) -> Option<Relation> {
        let stops_at = if kinds.intersects(RelationKinds::TABLES_AND_VIEWS) {
            kinds.union(RelationKinds::SEQUENCE)
        } else {
            kinds
        };
        self.first(|schema, namespace| schema.relation(namespace, name, stops_at))
    }

    /// The first value that `find` gives for a namespace of the scope.
    pub fn first<T>(&self, mut find: impl FnMut(&Schema, NamespaceRef) -> Option<T>) -> Option<T> {
        let mut found = None;
        (self.visit)(&mut |namespace, schema| {
            found = find(schema, namespace);
            found.is_some()
        });
        found
    }
}
