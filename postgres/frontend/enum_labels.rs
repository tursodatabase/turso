//! The order of enum labels that all connections of an open database share.

use std::cmp::Ordering;
use std::collections::HashMap;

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
    /// The place of each label among the labels of its enum.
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
