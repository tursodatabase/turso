use turso_ast as ast;
use turso_pg_catalog::{
    PgCast, PgOperator, PgProc, PgType, PG_AMOP, PG_CAST, PG_NAMESPACE, PG_OPERATOR, PG_OPFAMILY,
    PG_TYPE,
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

    fn type_name(&self, oid: u32) -> Option<String> {
        PgType::by_oid(oid).map(|row| row.typname.to_string())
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

    // FIXME(pg-opclass): only the btree families integer_ops and money_ops
    // give a comparison, because the engine orders integers as the first does
    // and money, which it stores as the number of cents, as the second does.
    // The engine has no operator classes, so another family needs its order
    // checked against the engine's: the order of text_ops depends on the
    // collation, and float_ops orders NaN above every number. An index that
    // records its operator classes (pg_index.indclass) replaces this.
    fn comparison(&self, operator: u32) -> Option<ast::Operator> {
        // The btree strategy numbers (BTLessStrategyNumber and the others
        // in stratnum.h).
        match integer_ops_strategy(operator) {
            Some(1) => return Some(ast::Operator::Less),
            Some(2) => return Some(ast::Operator::LessEquals),
            Some(3) => return Some(ast::Operator::Equals),
            Some(4) => return Some(ast::Operator::GreaterEquals),
            Some(5) => return Some(ast::Operator::Greater),
            Some(other) => unreachable!("a btree strategy is 1 to 5, not {other}"),
            None => {}
        }
        // `<>` has no btree strategy. Its negator (pg_operator.oprnegate) is
        // `=`, and the engine's `!=` is the negation of its `=`.
        let negator = PgOperator::by_oid(operator)?.oprnegate;
        (integer_ops_strategy(negator)? == 3).then_some(ast::Operator::NotEquals)
    }
}

/// The btree strategy (pg_amop.amopstrategy) of pg_operator row `operator` in
/// a family that the engine orders as it does, or None when no such family
/// has it.
fn integer_ops_strategy(operator: u32) -> Option<i16> {
    ["integer_ops", "money_ops"].into_iter().find_map(|name| {
        let family = btree_family(name);
        PG_AMOP
            .iter()
            .find(|row| {
                row.amopopr == operator && row.amopfamily == family && row.amoppurpose == 's'
            })
            .map(|row| row.amopstrategy)
    })
}

/// The oid of the btree operator family `name`.
fn btree_family(name: &str) -> u32 {
    PG_OPFAMILY
        .iter()
        .find(|row| row.opfname == name && row.opfmethod == btree())
        .map(|row| row.oid)
        .unwrap_or_else(|| panic!("pg_opfamily has {name}"))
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
