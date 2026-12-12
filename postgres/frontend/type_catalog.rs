//! Lookups in the built-in rows of pg_type.

use std::collections::HashMap;
use std::sync::LazyLock;
use turso_pg_catalog::{Oid, PgType, PG_TYPE};

pub(crate) struct TypeCatalog;

impl TypeCatalog {
    pub(crate) fn by_oid(oid: Oid) -> Option<&'static PgType> {
        PgType::by_oid(oid)
    }

    /// Look up an unqualified name for callers that only see built-in schemas.
    pub(crate) fn in_builtin_schemas(name: &str) -> Option<&'static PgType> {
        crate::catalog::builtin_schemas().find_map(|(namespace, _)| Self::by_name(namespace, name))
    }

    /// The catalog stores exact names. The caller chooses the schema and
    /// resolves SQL aliases before the lookup.
    pub(crate) fn by_name(namespace: Oid, name: &str) -> Option<&'static PgType> {
        static BY_NAME: LazyLock<HashMap<Oid, HashMap<&str, &PgType>>> = LazyLock::new(|| {
            let mut schemas = HashMap::new();
            for row in &PG_TYPE {
                let types = schemas.entry(row.typnamespace).or_insert_with(HashMap::new);
                types.insert(row.typname, row);
            }
            schemas
        });
        BY_NAME.get(&namespace)?.get(name).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_pg_catalog::{PG_CATALOG_NAMESPACE, PG_PUBLIC_NAMESPACE};

    #[test]
    fn both_keys_find_the_same_builtin_row() {
        for row in &PG_TYPE {
            let by_oid = TypeCatalog::by_oid(row.oid).unwrap();
            let by_name = TypeCatalog::by_name(row.typnamespace, row.typname).unwrap();
            assert_eq!(by_oid, row);
            assert_eq!(by_name, row);
        }
    }

    #[test]
    fn lookups_require_an_exact_key() {
        assert!(TypeCatalog::by_oid(0).is_none());
        assert!(TypeCatalog::by_name(PG_PUBLIC_NAMESPACE, "int4").is_none());
        assert!(TypeCatalog::by_name(PG_CATALOG_NAMESPACE, "INT4").is_none());
        assert!(TypeCatalog::by_name(PG_CATALOG_NAMESPACE, "missing_type").is_none());
    }
}
