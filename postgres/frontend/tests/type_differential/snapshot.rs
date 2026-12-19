//! Rows read by the current typer from the same transaction as PREPARE.
use super::live_pg::LivePg;
use std::collections::{HashMap, HashSet};
use turso_pg_typing::resolve::{self, CastMethod, ProcRow, TypeKind, TypeRow};
use turso_pg_typing::{CastRow, Catalog, Coercion, FunctionRow, OperatorRow};

#[derive(Debug, Default)]
pub(super) struct Snapshot {
    types: HashMap<i64, TypeRow>,
    visible: HashMap<String, i64>,
    aliases: HashMap<String, i64>,
    display: HashMap<i64, String>,
    casts: HashMap<(i64, i64), CastRow>,
    operators: HashMap<(String, u32, u32), OperatorRow>,
    procs: HashMap<String, Vec<Proc>>,
    functions: HashMap<u32, FunctionRow>,
    parents: HashSet<(i64, i64)>,
}

#[derive(Debug)]
struct Proc {
    oid: i64,
    ns: i64,
    kind: char,
    args: Vec<i64>,
    result: i64,
    variadic: i64,
    defaults: usize,
}

impl Snapshot {
    pub(super) fn read(pg: &LivePg) -> Self {
        let rows = |sql: &str| {
            pg.query(sql)
                .unwrap()
                .into_iter()
                .map(|row| row.into_iter().map(Option::unwrap).collect::<Vec<_>>())
        };
        let mut s = Self::default();
        for r in rows(
            "SELECT oid, typname, pg_type_is_visible(oid), typtype, typcategory, typispreferred,
                    CASE WHEN typsubscript = 'array_subscript_handler'::regproc THEN typelem ELSE 0 END,
                    typarray, typbasetype, format_type(oid, NULL)
             FROM pg_type WHERE typisdefined",
        ) {
            let oid = num(&r[0]);
            let kind = match r[3].as_str() {
                "b" => TypeKind::Base,
                "d" => TypeKind::Domain,
                "c" => TypeKind::Composite,
                "e" => TypeKind::Enum,
                "p" => TypeKind::Pseudo,
                "r" => TypeKind::Range,
                "m" => TypeKind::Multirange,
                other => panic!("unknown type kind {other}"),
            };
            s.types.insert(
                oid,
                TypeRow {
                    base: num(&r[8]),
                    category: num(&r[4]),
                    is_preferred: r[5] == "t",
                    kind,
                    array_element: num(&r[6]),
                    array_type: num(&r[7]),
                },
            );
            if r[2] == "t" {
                s.visible.insert(r[1].clone(), oid);
                s.aliases.insert(r[9].clone(), oid);
            }
            s.display.insert(oid, r[9].clone());
        }
        for r in rows(
            "SELECT castsource, casttarget, castfunc::oid, castcontext, castmethod FROM pg_cast",
        ) {
            s.casts.insert(
                (num(&r[0]), num(&r[1])),
                CastRow {
                    function: num(&r[2]),
                    context: num(&r[3]),
                    method: num(&r[4]),
                },
            );
        }
        for r in rows(
            "SELECT oid, oprname, oprleft, oprright, oprresult, oprcode::oid
                       FROM pg_operator WHERE pg_operator_is_visible(oid)",
        ) {
            s.operators.insert(
                (r[1].clone(), num(&r[2]), num(&r[3])),
                OperatorRow {
                    oid: num(&r[0]),
                    result: num(&r[4]),
                    function: num(&r[5]),
                },
            );
        }
        for r in rows(
            "SELECT oid, proname, pronamespace, prokind, proargtypes, prorettype,
             provariadic, pronargdefaults FROM pg_proc ORDER BY oid",
        ) {
            let p = Proc {
                oid: num(&r[0]),
                ns: num(&r[2]),
                kind: num(&r[3]),
                args: r[4].split_whitespace().map(num).collect(),
                result: num(&r[5]),
                variadic: num(&r[6]),
                defaults: num(&r[7]),
            };
            s.functions.insert(
                p.oid as u32,
                FunctionRow {
                    arg_count: p.args.len(),
                    result: p.result as u32,
                },
            );
            s.procs.entry(r[1].clone()).or_default().push(p);
        }
        for r in rows(
            "WITH RECURSIVE ancestors(c, p) AS (SELECT inhrelid, inhparent FROM pg_inherits
             UNION SELECT c, inhparent FROM ancestors JOIN pg_inherits ON inhrelid = p)
             SELECT l.reltype, r.reltype FROM ancestors JOIN pg_class l ON l.oid = c JOIN
             pg_class r ON r.oid = p",
        ) {
            s.parents.insert((num(&r[0]), num(&r[1])));
        }
        s
    }
}

fn num<T: std::str::FromStr>(value: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    value.parse().unwrap()
}

impl resolve::Catalog for Snapshot {
    fn pg_type(&self, oid: i64) -> Option<TypeRow> {
        self.types.get(&oid).copied()
    }
    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        self.visible.get(name).copied()
    }
    fn pg_cast(&self, source: i64, target: i64) -> Option<resolve::CastRow> {
        let row = self.casts.get(&(source, target))?;
        Some(resolve::CastRow {
            context: match row.context {
                'i' => Coercion::Implicit,
                'a' => Coercion::Assignment,
                'e' => Coercion::Explicit,
                _ => unreachable!(),
            },
            method: match row.method {
                'b' => CastMethod::Binary,
                'f' => CastMethod::Function(i64::from(row.function)),
                'i' => CastMethod::InputOutput,
                _ => unreachable!(),
            },
        })
    }
    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
        self.procs
            .get(name)
            .into_iter()
            .flatten()
            .map(|p| ProcRow {
                oid: p.oid,
                namespace: p.ns,
                kind: p.kind,
                arg_types: &p.args,
                result: p.result,
                variadic: p.variadic,
                default_count: p.defaults,
            })
            .collect()
    }
    fn format_type_name(&self, oid: i64) -> String {
        self.display[&oid].clone()
    }
    fn inherits(&self, child: i64, parent: i64) -> bool {
        self.parents.contains(&(child, parent))
    }
}

impl Catalog for Snapshot {
    fn type_oid(&self, name: &str) -> Option<u32> {
        let name = name.to_lowercase();
        self.visible
            .get(&name)
            .or_else(|| self.aliases.get(&name))
            .map(|&n| n as u32)
    }

    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow> {
        self.operators
            .get(&(name.to_owned(), left.unwrap_or(0), right))
            .copied()
    }

    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        self.casts.get(&(source.into(), target.into())).copied()
    }

    fn type_category(&self, oid: u32) -> Option<(char, bool)> {
        self.types
            .get(&i64::from(oid))
            .map(|ty| (ty.category, ty.is_preferred))
    }

    fn function(&self, oid: u32) -> Option<FunctionRow> {
        self.functions.get(&oid).copied()
    }

    fn comparison(&self, _: u32) -> Option<turso_core::ast::Operator> {
        // Only the optimizer needs the engine's comparison operator.
        None
    }
}

#[test]
fn binding_uses_the_selected_catalog() {
    // Give int4 a different OID to detect an accidental lookup in Builtins.
    let mut snapshot = Snapshot::default();
    snapshot.visible.insert("int4".into(), 20);
    let conn = super::open_with_snapshot(snapshot);
    assert_eq!(super::analyze(&conn, "SELECT 1"), Ok((vec![20], vec![])));
    assert_eq!(
        super::analyze(&super::open(), "SELECT 1"),
        Ok((vec![23], vec![]))
    );
}
