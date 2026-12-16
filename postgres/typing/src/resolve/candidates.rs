// Translated from PostgreSQL 18.6, src/backend/catalog/namespace.c. See licenses/postgres-license.md.

use super::catalog::{Catalog, INVALID_OID, PG_CATALOG_NAMESPACE};
use super::Reason;

/// The name of the function of a call, and the namespaces that the name is
/// looked up in, first to last: the namespace of the schema that the call names, or the
/// namespaces of the search path of the session. PostgreSQL puts `pg_catalog`
/// in a search path that does not name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionName<'a> {
    pub name: &'a str,
    pub namespaces: &'a [i64],
}

impl<'a> FunctionName<'a> {
    /// The name of a function of `pg_catalog`.
    pub fn built_in(name: &'a str) -> Self {
        Self {
            name,
            namespaces: &[PG_CATALOG_NAMESPACE],
        }
    }
}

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
    /// The place of the namespace of the row in the namespaces of the name.
    pub pathpos: usize,
}

pub fn funcname_get_candidates(
    catalog: &dyn Catalog,
    funcname: FunctionName<'_>,
    nargs: usize,
    named: &[String],
    explicit_variadic: bool,
) -> Result<Vec<FuncCandidate>, Reason> {
    let mut result_list: Vec<FuncCandidate> = Vec::new();

    for procform in catalog.pg_proc(funcname.name) {
        let proargtypes = procform.arg_types;
        let pronargs = proargtypes.len();

        let Some(pathpos) = funcname
            .namespaces
            .iter()
            .position(|nsp| procform.namespace == *nsp)
        else {
            continue;
        };

        if explicit_variadic && procform.variadic == INVALID_OID {
            continue;
        }
        let variadic = !explicit_variadic && pronargs <= nargs && procform.variadic != INVALID_OID;

        if nargs + procform.default_count < pronargs {
            continue;
        }

        if pronargs < nargs && !variadic {
            continue;
        }

        let mut args = proargtypes[..nargs.min(pronargs)].to_vec();
        if !named.is_empty() {
            if variadic {
                continue;
            }
            let names = catalog.argument_names(procform.oid);
            let mut indices: Vec<_> = (0..nargs - named.len()).collect();
            for arg in named {
                let Some(i) = names.iter().position(|n| n == arg) else {
                    break;
                };
                if i >= pronargs || indices.contains(&i) {
                    break;
                }
                indices.push(i);
            }
            if indices.len() != nargs
                || (0..pronargs - procform.default_count).any(|i| !indices.contains(&i))
            {
                continue;
            }
            args = indices.into_iter().map(|i| proargtypes[i]).collect();
        }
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
            // The row of the namespace that is earlier in the namespaces of
            // the name wins.
            if pathpos > prev_result.pathpos {
                continue;
            }
            if pathpos < prev_result.pathpos {
                prev_result.oid = procform.oid;
                prev_result.nvargs = nvargs;
                prev_result.pathpos = pathpos;
                continue;
            }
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
                pathpos,
            },
        );
    }

    Ok(result_list)
}

#[cfg(test)]
mod tests {
    use super::super::catalog::{CastRow, ProcRow, TypeRow};
    use super::*;

    const PG_CATALOG: i64 = 11;
    const PUBLIC: i64 = 2200;
    const OTHER: i64 = 16384;
    const INT4: i64 = 23;
    const TEXT: i64 = 25;

    /// (oid, pronamespace, proargtypes) of the rows named `f`.
    struct Rows(Vec<(i64, i64, Vec<i64>)>);

    impl Catalog for Rows {
        fn pg_type(&self, _oid: i64) -> Option<TypeRow> {
            unreachable!("the candidates do not read pg_type")
        }

        fn pg_type_oid(&self, _name: &str) -> Option<i64> {
            unreachable!("the candidates do not read pg_type")
        }

        fn pg_cast(&self, _source: i64, _target: i64) -> Option<CastRow> {
            unreachable!("the candidates do not read pg_cast")
        }

        fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
            if name != "f" {
                return Vec::new();
            }
            self.0
                .iter()
                .map(|(oid, namespace, arg_types)| ProcRow {
                    oid: *oid,
                    namespace: *namespace,
                    kind: 'f',
                    arg_types,
                    result: INT4,
                    variadic: INVALID_OID,
                    default_count: 0,
                })
                .collect()
        }

        fn format_type_name(&self, _oid: i64) -> String {
            unreachable!("the candidates do not print a type")
        }
    }

    fn oids(rows: &Rows, namespaces: &[i64]) -> Vec<i64> {
        let name = FunctionName {
            name: "f",
            namespaces,
        };
        let mut oids: Vec<i64> = funcname_get_candidates(rows, name, 1, &[], false)
            .unwrap()
            .into_iter()
            .map(|candidate| candidate.oid)
            .collect();
        oids.sort_unstable();
        oids
    }

    #[test]
    fn a_name_finds_the_rows_of_its_namespaces() {
        let rows = Rows(vec![
            (1, PG_CATALOG, vec![TEXT]),
            (2, PUBLIC, vec![INT4]),
            (3, OTHER, vec![INT4]),
        ]);
        assert_eq!(oids(&rows, &[PG_CATALOG, PUBLIC]), vec![1, 2]);
        assert_eq!(oids(&rows, &[OTHER]), vec![3]);
        assert_eq!(oids(&rows, &[PG_CATALOG]), vec![1]);
    }

    #[test]
    fn rows_with_the_same_argument_types_give_the_one_of_the_earlier_namespace() {
        let rows = Rows(vec![(2, PUBLIC, vec![INT4]), (3, OTHER, vec![INT4])]);
        assert_eq!(oids(&rows, &[PUBLIC, OTHER]), vec![2]);
        assert_eq!(oids(&rows, &[OTHER, PUBLIC]), vec![3]);
    }

    #[test]
    fn two_rows_of_one_namespace_with_the_same_argument_types_are_ambiguous() {
        let rows = Rows(vec![(2, PUBLIC, vec![INT4]), (3, PUBLIC, vec![INT4])]);
        assert_eq!(oids(&rows, &[PUBLIC]), vec![INVALID_OID]);
    }
}
