use crate::catalog::{Catalog, TypeRow};
use std::collections::HashMap;
use std::sync::LazyLock;
use turso_pg_catalog::{PgType, PG_TYPE};

/// The `pg_type` rows of PostgreSQL 18 that the binary carries, as the bootstrap creates them.
pub struct BuiltinCatalog {
    types: HashMap<u32, &'static PgType>,
    type_oids_by_name: HashMap<&'static str, u32>,
}

static BUILTIN_CATALOG: LazyLock<BuiltinCatalog> = LazyLock::new(BuiltinCatalog::build);

impl BuiltinCatalog {
    pub fn get() -> &'static BuiltinCatalog {
        &BUILTIN_CATALOG
    }

    fn build() -> Self {
        BuiltinCatalog {
            types: PG_TYPE.iter().map(|row| (row.oid, row)).collect(),
            type_oids_by_name: PG_TYPE
                .iter()
                .filter(|row| row.typisdefined)
                .map(|row| (row.typname, row.oid))
                .collect(),
        }
    }
}

impl Catalog for BuiltinCatalog {
    fn pg_type(&self, oid: i64) -> Option<TypeRow> {
        let row = self.types.get(&u32::try_from(oid).ok()?)?;
        Some(TypeRow {
            array_type: i64::from(row.typarray),
            collation: i64::from(row.typcollation),
        })
    }

    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        self.type_oids_by_name.get(name).map(|&oid| i64::from(oid))
    }
}
