//! The sort order of every enum label of an open database, for `enum_cmp`.
//!
//! Example: an index has keys of the enum `('sad', 'ok')`, and then
//! `ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'` runs. Each key in memory has the
//! comparison function that was made with it, and its [crate::type_catalog::PgCatalog]
//! has no `meh`. The next INSERT of `meh` compares it with those keys. So all
//! comparison functions of a database read one [EnumLabels], which gets each new
//! label. PostgreSQL does the same: `compare_values_of_enum` reads pg_enum again
//! when its type cache does not have a label.

use std::collections::HashMap;

use parking_lot::RwLock;

use crate::typing::Oid;

/// `enumsortorder` by label oid. [crate::PostgresDialect] owns it, because a database keeps
/// its dialect value while it is open. A schema is built again many times.
///
/// It keeps the labels of dropped types, because an index can still hold a deleted key.
#[derive(Debug, Default)]
pub(crate) struct EnumLabels(RwLock<HashMap<Oid, f32>>);

impl EnumLabels {
    pub(crate) fn add_label(&self, label: Oid, sort_order: f32) {
        self.0.write().insert(label, sort_order);
    }

    pub(crate) fn sort_order(&self, label: Oid) -> Option<f32> {
        self.0.read().get(&label).copied()
    }
}

/// Always equal, so that [crate::user_types::TypeCatalog] compares only its rows.
impl PartialEq for EnumLabels {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}
