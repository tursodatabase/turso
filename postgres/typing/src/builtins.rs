use std::collections::HashMap;
use std::sync::LazyLock;
use turso_ast as ast;
use turso_pg_catalog::{
    PgCast, PgOperator, PgProc, PgType, PG_AMOP, PG_CAST, PG_NAMESPACE, PG_OPERATOR, PG_OPFAMILY,
    PG_PROC, PG_TYPE,
};

use crate::catalog::{CastRow, Catalog, FunctionRow, OperatorRow};
use crate::resolve::{
    CastMethod, CastRow as ResolverCastRow, Catalog as ResolverCatalog, ProcRow, TypeKind, TypeRow,
};
use crate::Coercion;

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

struct Proc {
    row: &'static PgProc,
    arg_types: Vec<i64>,
}

struct Tables {
    type_oids: HashMap<&'static str, i64>,
    casts: HashMap<(i64, i64), ResolverCastRow>,
    procs: HashMap<&'static str, Vec<Proc>>,
}

static TABLES: LazyLock<Tables> = LazyLock::new(|| {
    let mut type_oids = HashMap::new();
    for ty in PG_TYPE.iter().filter(|ty| ty.typisdefined) {
        type_oids
            .entry(ty.typname)
            .or_insert_with(|| i64::from(ty.oid));
    }
    let casts = PG_CAST
        .iter()
        .map(|cast| {
            let context = match cast.castcontext {
                'i' => Coercion::Implicit,
                'a' => Coercion::Assignment,
                _ => Coercion::Explicit,
            };
            let method = match cast.castmethod {
                'f' => CastMethod::Function(i64::from(cast.castfunc)),
                'i' => CastMethod::InputOutput,
                _ => CastMethod::Binary,
            };
            (
                (i64::from(cast.castsource), i64::from(cast.casttarget)),
                ResolverCastRow { context, method },
            )
        })
        .collect();
    let mut procs: HashMap<&'static str, Vec<Proc>> = HashMap::new();
    for row in PG_PROC.iter() {
        procs.entry(row.proname).or_default().push(Proc {
            row,
            arg_types: row.proargtypes.iter().map(|oid| i64::from(*oid)).collect(),
        });
    }
    Tables {
        type_oids,
        casts,
        procs,
    }
});

/// Whether the subscript function of the type is `array_subscript_handler`,
/// which makes the type a true array (`IsTrueArrayType`).
fn is_true_array(ty: &PgType) -> bool {
    PgProc::by_oid(ty.typsubscript)
        .is_some_and(|handler| handler.proname == "array_subscript_handler")
}

impl ResolverCatalog for Builtins {
    fn pg_type(&self, oid: i64) -> Option<TypeRow> {
        let ty = PgType::by_oid(u32::try_from(oid).ok()?)?;
        Some(TypeRow {
            category: ty.typcategory,
            is_preferred: ty.typispreferred,
            kind: match ty.typtype {
                'c' => TypeKind::Composite,
                'd' => TypeKind::Domain,
                'e' => TypeKind::Enum,
                'p' => TypeKind::Pseudo,
                'r' => TypeKind::Range,
                'm' => TypeKind::Multirange,
                _ => TypeKind::Base,
            },
            array_element: if is_true_array(ty) {
                i64::from(ty.typelem)
            } else {
                0
            },
            array_type: i64::from(ty.typarray),
        })
    }

    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        TABLES.type_oids.get(name).copied()
    }

    fn pg_cast(&self, source: i64, target: i64) -> Option<ResolverCastRow> {
        TABLES.casts.get(&(source, target)).copied()
    }

    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
        TABLES
            .procs
            .get(name)
            .map(|procs| {
                procs
                    .iter()
                    .map(|proc| ProcRow {
                        oid: i64::from(proc.row.oid),
                        namespace: i64::from(proc.row.pronamespace),
                        kind: proc.row.prokind,
                        arg_types: &proc.arg_types,
                        result: i64::from(proc.row.prorettype),
                        variadic: i64::from(proc.row.provariadic),
                        default_count: usize::try_from(proc.row.pronargdefaults).unwrap_or(0),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn format_type_name(&self, oid: i64) -> String {
        u32::try_from(oid)
            .ok()
            .and_then(PgType::by_oid)
            .map_or_else(|| "???".to_string(), |ty| ty.typname.to_string())
    }
}
