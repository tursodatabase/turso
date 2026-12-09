// Translated from PostgreSQL 18.6, src/backend/catalog/namespace.c. See licenses/postgres-license.md.

use super::catalog::{Catalog, INVALID_OID};
use super::Reason;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FuncCandidate {
    /// 0 when several rows take these argument types.
    pub oid: i64,
    pub args: Vec<i64>,
}

pub(crate) fn funcname_get_candidates(
    catalog: &dyn Catalog,
    funcname: &str,
    nargs: usize,
) -> Result<Vec<FuncCandidate>, Reason> {
    let mut result_list: Vec<FuncCandidate> = Vec::new();

    for procform in catalog.pg_proc(funcname) {
        let proargtypes = procform.arg_types;
        let pronargs = proargtypes.len();

        if pronargs <= nargs && procform.variadic != INVALID_OID {
            return Err(Reason::Variadic);
        }

        if pronargs > nargs {
            if nargs + procform.default_count < pronargs {
                continue;
            }
            return Err(Reason::Defaults);
        }

        if pronargs != nargs {
            continue;
        }

        let prev_result = result_list
            .iter_mut()
            .find(|prev_result| prev_result.args == proargtypes);
        if let Some(prev_result) = prev_result {
            prev_result.oid = INVALID_OID;
            continue;
        }

        result_list.insert(
            0,
            FuncCandidate {
                oid: procform.oid,
                args: proargtypes.to_vec(),
            },
        );
    }

    Ok(result_list)
}
