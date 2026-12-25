//! The order of enum labels, which all connections of an open database share, and the enum rows
//! that a running transaction added.
//!
//! Example: an index has keys of the enum `('sad', 'ok')`, and then
//! `ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'` runs. Each key in memory has the
//! comparison function that was made with it, and its [crate::type_catalog::PgCatalog]
//! has no `meh`. The next INSERT of `meh` compares it with those keys. So all
//! comparison functions of a database read one [EnumLabels], which gets each new
//! label. PostgreSQL does the same: `compare_values_of_enum` reads pg_enum again
//! when its type cache does not have a label.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::typing::Oid;

/// [crate::PostgresDialect] owns it, because a database keeps its dialect value while it is
/// open. A schema is built again many times.
#[derive(Debug, Default)]
pub(crate) struct EnumLabels {
    /// The place of each label among the labels of its enum. It is not `enumsortorder`: ALTER
    /// TYPE can give all labels a new `enumsortorder`, and a rollback takes them back.
    /// It keeps the labels of dropped types, because an index can still hold a deleted key.
    places: RwLock<HashMap<Oid, usize>>,
}

impl EnumLabels {
    /// `labels` are all labels of one enum in a schema version, in their order.
    ///
    /// Two labels never change their order. So an old schema version has nothing new, and must
    /// not remove the place of a newer label. When a label is new, no other label of the enum is
    /// missing from `labels`, except a rolled-back one, which no key has.
    pub(crate) fn set_order(&self, labels: &[Oid]) {
        let mut places = self.places.write();
        let known: Vec<_> = labels.iter().map(|label| places.get(label)).collect();
        if known.iter().all(Option::is_some) && known.is_sorted_by(|a, b| a < b) {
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

/// Always equal, so that [crate::user_types::TypeCatalog] compares only its rows.
impl PartialEq for EnumLabels {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// `uncommitted_enum_types` and `uncommitted_enum_values` of `pg_enum.c`: the oids of the enums
/// that a transaction created and of the labels that it added.
///
/// They are in the [crate::user_types::TypeCatalog] of the transaction, which no other
/// connection can read before the commit. So a rollback, also one to a savepoint, removes them.
#[derive(Debug, Clone, Default)]
pub(crate) struct NewEnumRows {
    oids: HashSet<Oid>,
    /// Whether the transaction has committed. All catalogs of the transaction share it, because
    /// its last catalog becomes the catalog of every connection.
    committed: Arc<AtomicBool>,
}

impl NewEnumRows {
    /// Adds a row of the running transaction.
    pub(crate) fn add(&mut self, oid: Oid) {
        if self.oids.is_empty() || self.committed.load(AtomicOrdering::Acquire) {
            *self = Self::default();
        }
        self.oids.insert(oid);
    }

    /// Whether the running transaction added the row with the oid `oid`.
    pub(crate) fn contains(&self, oid: Oid) -> bool {
        self.oids.contains(&oid) && !self.committed.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn commit(&self) {
        self.committed.store(true, AtomicOrdering::Release);
    }
}

/// Always equal, so that [crate::user_types::TypeCatalog] compares only its rows.
impl PartialEq for NewEnumRows {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}
