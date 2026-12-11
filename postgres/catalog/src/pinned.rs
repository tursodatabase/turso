//! Which objects of a new database are pinned.
//!
//! PostgreSQL refuses to drop a pinned object, with the message "cannot
//! drop ... because it is required by the database system", and records no
//! dependency on one in `pg_depend` and `pg_shdepend`. It stores no mark
//! for a pinned object. It decides from the catalog of the object and from
//! its oid.
//!
//! The generator of `turso_pg_catalog` compiles this file too, so the
//! generator and the generated tables decide with the same code.

/// The rule of `IsPinnedObject` in `src/backend/catalog/catalog.c` of
/// PostgreSQL, with the oids that the rule names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PinRule {
    /// `FirstUnpinnedObjectId` of `src/include/access/transam.h`. `initdb`
    /// moves the oid counter here when it has made the objects that the
    /// system needs, so an object that it makes later has this oid or a
    /// larger one.
    pub first_unpinned_object_id: u32,
    /// The oid of `pg_largeobject`, the catalog of a large object.
    pub large_object_catalog: u32,
    /// The oid of `pg_namespace`, the catalog of a schema.
    pub namespace_catalog: u32,
    /// `PG_PUBLIC_NAMESPACE`: the oid of the schema `public`.
    pub public_namespace: u32,
    /// The oid of `pg_database`, the catalog of a database.
    pub database_catalog: u32,
}

impl PinRule {
    /// Whether the object with the oid `oid` in the catalog with the oid
    /// `catalog` is pinned. The checks are those of `IsPinnedObject`, in
    /// the same order.
    pub const fn is_pinned(&self, catalog: u32, oid: u32) -> bool {
        // The oid counter skips the smaller oids when it wraps around, so
        // an object that a user creates is never pinned.
        if oid >= self.first_unpinned_object_id {
            return false;
        }
        // A user can choose the oid of a large object.
        if catalog == self.large_object_catalog {
            return false;
        }
        // PostgreSQL lets a user drop `public` as a matter of policy. A
        // `public` that is created again has the oid of a new object.
        if catalog == self.namespace_catalog && oid == self.public_namespace {
            return false;
        }
        // `template0` and `template1` can be rebuilt from each other.
        if catalog == self.database_catalog {
            return false;
        }
        true
    }
}
