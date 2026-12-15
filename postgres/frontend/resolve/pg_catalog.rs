//! The rows of `pg_type`, `pg_cast` and `pg_proc` that PostgreSQL 18 has, as
//! the resolver reads them, with the type names that `format_type` writes.

use super::Catalog;
use crate::functions::format_type;
use turso_pg_typing::Builtins;

pub(crate) struct PgCatalog;

#[turso_macros::delegate(to = Builtins)]
impl Catalog for PgCatalog {
    fn format_type_name(&self, oid: i64) -> String {
        format_type(oid, None)
    }
}
