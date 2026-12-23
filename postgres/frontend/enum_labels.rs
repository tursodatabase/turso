//! The sort order of enum labels, which all connections of an open database share, and the enum
//! rows that a running transaction added.
//!
//! Example: an index has keys of the enum `('sad', 'ok')`, and then
//! `ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'` runs. Each key in memory has the
//! comparison function that was made with it, and its [crate::type_catalog::PgCatalog]
//! has no `meh`. The next INSERT of `meh` compares it with those keys. So all
//! comparison functions of a database read one [EnumLabels], which gets each new
//! label. PostgreSQL does the same: `compare_values_of_enum` reads pg_enum again
//! when its type cache does not have a label.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::typing::Oid;

/// [crate::PostgresDialect] owns it, because a database keeps its dialect value while it is
/// open. A schema is built again many times.
#[derive(Debug, Default)]
pub(crate) struct EnumLabels {
    /// `enumsortorder` by label oid. It keeps the labels of dropped types, because an index can
    /// still hold a deleted key.
    sort_orders: RwLock<HashMap<Oid, f32>>,
}

impl EnumLabels {
    pub(crate) fn add_label(&self, label: Oid, sort_order: f32) {
        self.sort_orders.write().insert(label, sort_order);
    }

    pub(crate) fn sort_order(&self, label: Oid) -> Option<f32> {
        self.sort_orders.read().get(&label).copied()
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
