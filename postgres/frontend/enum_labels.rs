//! What the connections of an open database must know about enum labels beyond the rows of one
//! schema version: the order of the labels of all versions ([EnumLabelOrder]), and which rows
//! are of a transaction that has not committed ([UncommittedEnumRows]).

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::typing::Oid;

/// The order of the labels of each enum. All comparison functions of an open database read one
/// value, which is the [turso_core::schema::OpenDatabaseValue] of PostgreSQL.
///
/// Example: an index has keys of the enum `('sad', 'ok')`, and then
/// `ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'` runs. Each key in memory keeps the comparison
/// function that was made with it, and the [crate::type_catalog::PgCatalog] of that function has
/// no `meh`. The next INSERT of `meh` compares it with those keys. PostgreSQL has the same case:
/// `compare_values_of_enum` reads pg_enum again when its type cache does not have a label.
#[derive(Debug, Default)]
pub(crate) struct EnumLabelOrder {
    /// The place of each label among the labels of its enum. It is not `enumsortorder`: ALTER
    /// TYPE can give all labels a new `enumsortorder`, and a rollback takes them back.
    /// It keeps the labels of dropped types, because an index can still hold a deleted key.
    places: RwLock<HashMap<Oid, usize>>,
}

impl EnumLabelOrder {
    /// Gives each label its place. `labels` are all labels of one enum in one schema version, in
    /// their order. When a label is new, no other label of the enum is missing from `labels`,
    /// except a rolled-back one, which no key has.
    pub(crate) fn set_order(&self, labels: &[Oid]) {
        let mut places = self.places.write();
        // No statement changes the order of two labels. So when all labels are known in this
        // order, nothing is new. The schema version can then be an old one, without the newest
        // labels, and its places would be wrong next to theirs.
        // A known label in another order has the oid of a label that was rolled back.
        let known: Option<Vec<_>> = labels.iter().map(|label| places.get(label)).collect();
        if known.is_some_and(|known| known.is_sorted_by(|a, b| a < b)) {
            return;
        }
        places.extend(labels.iter().copied().zip(0..));
    }

    /// The order of two labels of one enum. None when a label is not known. It reads both places
    /// under one lock, because [Self::set_order] can change both.
    pub(crate) fn compare(&self, a: Oid, b: Oid) -> Option<Ordering> {
        let places = self.places.read();
        Some(places.get(&a)?.cmp(places.get(&b)?))
    }
}

/// `uncommitted_enum_types` and `uncommitted_enum_values` of `pg_enum.c`: the oids of the enums
/// that a transaction created and of the labels that it added. A type and a label never have the
/// same oid, because one counter gives both.
///
/// They are in the [crate::user_types::TypeCatalog] of the transaction, which no other
/// connection can read before the commit. So a rollback, also one to a savepoint, removes them.
#[derive(Debug, Clone, Default)]
pub(crate) struct UncommittedEnumRows {
    oids: HashSet<Oid>,
    /// Whether the transaction has committed. All catalogs of the transaction share it, because
    /// its last catalog becomes the catalog of every connection.
    committed: Arc<AtomicBool>,
}

impl UncommittedEnumRows {
    /// Adds a row of the running transaction.
    pub(crate) fn add(&mut self, oid: Oid) {
        // The first row of a transaction needs a new flag. An empty value shares its flag with the
        // catalogs of other connections, and a committed one keeps the rows of that transaction.
        if self.oids.is_empty() || self.committed.load(AtomicOrdering::Acquire) {
            *self = Self::default();
        }
        self.oids.insert(oid);
    }

    /// Whether the running transaction added the row with the oid `oid`.
    pub(crate) fn contains(&self, oid: Oid) -> bool {
        self.oids.contains(&oid) && !self.committed.load(AtomicOrdering::Acquire)
    }

    /// The transaction that added the rows has committed.
    pub(crate) fn mark_committed(&self) {
        self.committed.store(true, AtomicOrdering::Release);
    }
}
