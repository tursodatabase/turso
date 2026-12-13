// Translated from PostgreSQL 18.6, src/backend/catalog/namespace.c. See licenses/postgres-license.md.

use super::catalog::{Catalog, INVALID_OID};
use super::Reason;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuncCandidate {
    /// 0 when several rows take these argument types.
    pub oid: i64,
    /// The argument types of the call. A variadic parameter appears once for
    /// each argument that it takes, as its element type.
    pub args: Vec<i64>,
    /// How many of the arguments the variadic parameter takes, 0 for a row
    /// that is not variadic.
    pub nvargs: usize,
}

pub fn funcname_get_candidates(
    catalog: &dyn Catalog,
    funcname: &str,
    nargs: usize,
) -> Result<Vec<FuncCandidate>, Reason> {
    let mut result_list: Vec<FuncCandidate> = Vec::new();

    for procform in catalog.pg_proc(funcname) {
        let proargtypes = procform.arg_types;
        let pronargs = proargtypes.len();

        let variadic = pronargs <= nargs && procform.variadic != INVALID_OID;

        if pronargs > nargs {
            if nargs + procform.default_count < pronargs {
                continue;
            }
            return Err(Reason::Defaults);
        }

        if pronargs != nargs && !variadic {
            continue;
        }

        let mut args = proargtypes.to_vec();
        let nvargs = if variadic {
            args.truncate(pronargs - 1);
            args.resize(nargs, procform.variadic);
            nargs - pronargs + 1
        } else {
            0
        };

        let prev_result = result_list
            .iter_mut()
            .find(|prev_result| prev_result.args == args);
        if let Some(prev_result) = prev_result {
            // Both rows take these arguments. A row that is not variadic wins,
            // as in namespace.c: jsonb_delete(jsonb, text) and
            // jsonb_delete(jsonb, VARIADIC text[]) are both there.
            if nvargs > 0 && prev_result.nvargs == 0 {
                continue;
            }
            if nvargs == 0 && prev_result.nvargs > 0 {
                prev_result.oid = procform.oid;
                prev_result.nvargs = 0;
                continue;
            }
            prev_result.oid = INVALID_OID;
            continue;
        }

        result_list.insert(
            0,
            FuncCandidate {
                oid: procform.oid,
                args,
                nvargs,
            },
        );
    }

    Ok(result_list)
}
