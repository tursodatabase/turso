use turso_pg_catalog::{PgCast, PgProc, PgType, PG_CAST, PG_NAMESPACE, PG_OPERATOR, PG_TYPE};

use crate::catalog::{CastRow, Catalog, FunctionRow, OperatorRow};

/// The built-in rows of the PostgreSQL 18 catalogs.
pub struct Builtins;

impl Catalog for Builtins {
    fn type_oid(&self, name: &str) -> Option<u32> {
        PG_TYPE
            .iter()
            // Only pg_catalog is searched; types in other built-in schemas such
            // as information_schema are not found by an unqualified name.
            // FIXME(pg-search-path): search the schemas of search_path.
            .find(|row| row.typname == name && row.typnamespace == pg_catalog())
            .map(|row| row.oid)
    }

    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow> {
        PG_OPERATOR
            .iter()
            .find(|row| {
                row.oprname == name && row.oprleft == left.unwrap_or(0) && row.oprright == right
            })
            .map(|row| OperatorRow {
                function: row.oprcode,
                result: row.oprresult,
            })
    }

    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        PG_CAST
            .iter()
            .find(|row: &&PgCast| row.castsource == source && row.casttarget == target)
            .map(|row| CastRow {
                function: row.castfunc,
                method: row.castmethod,
                context: row.castcontext,
            })
    }

    fn type_category(&self, oid: u32) -> Option<(char, bool)> {
        PgType::by_oid(oid).map(|row| (row.typcategory, row.typispreferred))
    }

    fn function(&self, oid: u32) -> Option<FunctionRow> {
        let row = PgProc::by_oid(oid)?;
        Some(FunctionRow {
            arg_count: usize::try_from(row.pronargs).ok()?,
            strict: row.proisstrict,
        })
    }
}

/// The oid of schema pg_catalog.
fn pg_catalog() -> u32 {
    PG_NAMESPACE
        .iter()
        .find(|row| row.nspname == "pg_catalog")
        .map(|row| row.oid)
        .expect("pg_namespace has pg_catalog")
}
