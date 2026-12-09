use turso_ast as ast;
use turso_pg_catalog::{
    PgCast, PgProc, PgType, PG_AMOP, PG_CAST, PG_NAMESPACE, PG_OPERATOR, PG_OPFAMILY, PG_TYPE,
};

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
                oid: row.oid,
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
            result: row.prorettype,
        })
    }

    // FIXME(pg-opclass): only the btree family integer_ops gives a comparison,
    // because the engine orders integers as that family does. The engine has
    // no operator classes, so another family needs its order checked against
    // the engine's: the order of text_ops depends on the collation, and
    // float_ops orders NaN above every number. An index that records its
    // operator classes (pg_index.indclass) replaces this.
    fn comparison(&self, operator: u32) -> Option<ast::Operator> {
        let family = integer_ops();
        let row = PG_AMOP.iter().find(|row| {
            row.amopopr == operator && row.amopfamily == family && row.amoppurpose == 's'
        })?;
        // The btree strategy numbers (BTLessStrategyNumber and the others
        // in stratnum.h).
        Some(match row.amopstrategy {
            1 => ast::Operator::Less,
            2 => ast::Operator::LessEquals,
            3 => ast::Operator::Equals,
            4 => ast::Operator::GreaterEquals,
            5 => ast::Operator::Greater,
            other => unreachable!("a btree strategy is 1 to 5, not {other}"),
        })
    }
}

/// The oid of the btree operator family integer_ops.
fn integer_ops() -> u32 {
    PG_OPFAMILY
        .iter()
        .find(|row| row.opfname == "integer_ops" && row.opfmethod == btree())
        .map(|row| row.oid)
        .expect("pg_opfamily has integer_ops")
}

/// The oid of access method btree.
fn btree() -> u32 {
    turso_pg_catalog::PG_AM
        .iter()
        .find(|row| row.amname == "btree")
        .map(|row| row.oid)
        .expect("pg_am has btree")
}

/// The oid of schema pg_catalog.
fn pg_catalog() -> u32 {
    PG_NAMESPACE
        .iter()
        .find(|row| row.nspname == "pg_catalog")
        .map(|row| row.oid)
        .expect("pg_namespace has pg_catalog")
}
