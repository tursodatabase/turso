use std::collections::BTreeMap;
use turso_pg_typing::{Analysis, Kind, TypedExpr};
pub(super) type Edge = (&'static str, &'static str);

#[derive(Default)]
pub(super) struct Coverage {
    pub(super) nodes: BTreeMap<&'static str, usize>,
    pub(super) edges: BTreeMap<Edge, usize>,
}

pub(super) fn count(tree: &Analysis, coverage: &mut Coverage) {
    for (context, items) in [
        ("target", &tree.query.targets),
        ("clause", &tree.query.clauses),
        ("group", &tree.query.group_keys),
    ] {
        for e in items {
            visit(context, e, coverage)
        }
    }
}

fn visit(parent: &'static str, e: &TypedExpr, counts: &mut Coverage) {
    let key = match e.kind {
        Kind::Constant(_) => "constant",
        Kind::Parameter(_) => "parameter",
        Kind::Column { .. } => "column",
        Kind::BoundColumn(..) => "bound column",
        Kind::Function {
            window: Some(_), ..
        } => "window",
        Kind::Function {
            aggregate: true, ..
        } => "aggregate",
        Kind::Function { .. } => "function",
        Kind::Operator { .. } => "operator",
        Kind::Coerce(_) => "coercion",
        Kind::Collate => "collation",
        Kind::Row => "row",
        Kind::Field(_) => "field",
        Kind::QueryOutput(_) => "query output",
        Kind::CaseTest => "case test",
        Kind::BooleanTest { .. } => "boolean test",
        Kind::Array => "array",
        Kind::Subscript => "subscript",
        Kind::Subquery { .. } => "subquery",
        Kind::Construct(name) => name,
    };
    *counts.nodes.entry(key).or_default() += 1;
    *counts.edges.entry((parent, key)).or_default() += 1;
    for child in &e.children {
        visit(key, child, counts)
    }
}
