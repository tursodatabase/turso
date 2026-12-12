//! The rows of `pg_type`, `pg_cast` and `pg_proc` that PostgreSQL 18 has, as
//! the resolver reads them.

use super::{CastMethod, CastRow, Catalog, ProcRow, TypeKind, TypeRow};
use crate::functions::format_type;
use std::collections::HashMap;
use std::sync::LazyLock;
use turso_pg_catalog::{PgProc, PgType, PG_CAST, PG_PROC, PG_TYPE};
use turso_pg_typing::Coercion as CastContext;

/// `pg_type`, `pg_cast` and `pg_proc` as `turso_pg_catalog` has them.
pub(crate) struct PgCatalog;

struct Proc {
    row: &'static PgProc,
    arg_types: Vec<i64>,
}

struct Tables {
    type_oids: HashMap<&'static str, i64>,
    casts: HashMap<(i64, i64), CastRow>,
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
                'i' => CastContext::Implicit,
                'a' => CastContext::Assignment,
                _ => CastContext::Explicit,
            };
            let method = match cast.castmethod {
                'f' => CastMethod::Function(i64::from(cast.castfunc)),
                'i' => CastMethod::InputOutput,
                _ => CastMethod::Binary,
            };
            (
                (i64::from(cast.castsource), i64::from(cast.casttarget)),
                CastRow { context, method },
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

impl Catalog for PgCatalog {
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

    fn pg_cast(&self, source: i64, target: i64) -> Option<CastRow> {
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
        format_type(oid, None)
    }
}
