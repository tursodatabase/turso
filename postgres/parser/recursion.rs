//! Port of the `WITH RECURSIVE` checks of `parse_cte.c`: `makeDependencyGraph` and
//! `checkWellFormedRecursion`. The walkers read the parse tree as JSON, because pg_query
//! cannot list the children of an arbitrary node. A test checks that the fields they read by
//! name are in pg_query's structs.

use std::collections::BTreeSet;

use crate::pg_query;
use pg_query::protobuf::{CommonTableExpr, JoinType, SetOperation};
use serde_json::Value;

use crate::errcodes::{ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_RECURSION};
use crate::ParseError;

/// Checks the queries of a `WITH RECURSIVE`, as PostgreSQL does before it analyzes them.
/// Returns the index of each query in the order in which PostgreSQL analyzes them, each query
/// after the queries that it reads, and whether the query reads itself.
pub(crate) fn check_recursive_with(
    ctes: &[&CommonTableExpr],
) -> Result<Vec<(usize, bool)>, ParseError> {
    let names: Vec<&str> = ctes.iter().map(|cte| cte.ctename.as_str()).collect();
    let queries: Vec<Value> = ctes
        .iter()
        .map(|cte| serde_json::to_value(&cte.ctequery))
        .collect::<Result<_, _>>()
        .map_err(|error| ParseError::internal_error(error.to_string()))?;

    // Port of makeDependencyGraph.
    let mut depends_on = Vec::with_capacity(ctes.len());
    let mut recursive = Vec::with_capacity(ctes.len());
    for (current, query) in queries.iter().enumerate() {
        let mut walker = DependencyWalker {
            names: &names,
            current,
            inner_withs: Vec::new(),
            depends_on: BTreeSet::new(),
            recursive: false,
        };
        walk_children(query, &mut |tag, node| walker.node(tag, node))?;
        depends_on.push(walker.depends_on);
        recursive.push(walker.recursive);
    }
    // PostgreSQL checks each query after the queries that it reads.
    let mut order: Vec<usize> = (0..ctes.len()).collect();
    for position in 0..order.len() {
        let Some(free) = (position..order.len()).find(|&item| depends_on[order[item]].is_empty())
        else {
            return Err(ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "mutual recursion between WITH items is not implemented",
            ));
        };
        order.swap(position, free);
        for later in position + 1..order.len() {
            depends_on[order[later]].remove(&order[position]);
        }
    }

    for &item in &order {
        if recursive[item] {
            check_well_formed_recursion(names[item], &queries[item])?;
        } else if inner_recursive_with_names(&queries[item], names[item]) {
            // FIXME(pg-with-scope): PostgreSQL lets a query of WITH RECURSIVE see later queries.
            // Core sees only earlier ones. A scope that the dialect gives replaces this.
            return Err(ParseError::not_supported(format!(
                "a WITH RECURSIVE in query \"{0}\" that has a query with the name \"{0}\"",
                names[item]
            )));
        }
    }
    Ok(order
        .into_iter()
        .map(|item| (item, recursive[item]))
        .collect())
}

/// Whether a WITH RECURSIVE in `value` gives the name `name` to a query.
fn inner_recursive_with_names(value: &Value, name: &str) -> bool {
    match value {
        Value::Array(items) => items
            .iter()
            .any(|item| inner_recursive_with_names(item, name)),
        Value::Object(fields) => fields.iter().any(|(field, value)| {
            field == "with_clause"
                && value["recursive"] == true
                && inner_ctes(value).iter().any(|(inner, _)| *inner == name)
                || inner_recursive_with_names(value, name)
        }),
        _ => false,
    }
}

/// Port of the `makeDependencyGraph` walker: finds the queries that one query reads.
struct DependencyWalker<'a> {
    names: &'a [&'a str],
    /// The index of the query that the walker reads.
    current: usize,
    /// The names that each enclosing WITH clause gives to its queries.
    inner_withs: Vec<Vec<&'a str>>,
    depends_on: BTreeSet<usize>,
    recursive: bool,
}

impl<'a> DependencyWalker<'a> {
    /// Port of `makeDependencyGraphWalker`.
    fn node(&mut self, tag: &'a str, node: &'a Value) -> Result<(), ParseError> {
        match tag {
            "RangeVar" => {
                let Some(name) = cte_reference(node, &self.inner_withs) else {
                    return Ok(());
                };
                match self.names.iter().position(|cte| *cte == name) {
                    Some(item) if item == self.current => self.recursive = true,
                    Some(item) => {
                        self.depends_on.insert(item);
                    }
                    None => {}
                }
                Ok(())
            }
            "SelectStmt" | "InsertStmt" | "UpdateStmt" | "DeleteStmt" | "MergeStmt"
                if !node["with_clause"].is_null() =>
            {
                self.walk_inner_with(tag, node)
            }
            _ => walk_node_children(tag, node, &mut |tag, node| self.node(tag, node)),
        }
    }

    /// Port of `WalkInnerWith`.
    fn walk_inner_with(&mut self, tag: &'a str, statement: &'a Value) -> Result<(), ParseError> {
        let with = &statement["with_clause"];
        let ctes = inner_ctes(with);
        let level = self.inner_withs.len();
        if with["recursive"] == true {
            self.inner_withs
                .push(ctes.iter().map(|(name, _)| *name).collect());
            for &(_, query) in &ctes {
                walk_children(query, &mut |tag, node| self.node(tag, node))?;
            }
        } else {
            self.inner_withs.push(Vec::new());
            for &(name, query) in &ctes {
                walk_children(query, &mut |tag, node| self.node(tag, node))?;
                self.inner_withs[level].push(name);
            }
        }
        walk_node_children(tag, statement, &mut |tag, node| self.node(tag, node))?;
        self.inner_withs.pop();
        Ok(())
    }
}

/// Where a `checkWellFormedRecursion` walker is in the query.
#[derive(Clone, Copy, PartialEq)]
enum RecursionContext {
    Ok,
    NonRecursiveTerm,
    Sublink,
    OuterJoin,
    Intersect,
    Except,
}

/// Port of `checkWellFormedRecursion` for a query `name` that reads itself.
fn check_well_formed_recursion(name: &str, query: &Value) -> Result<(), ParseError> {
    let invalid = |message: String| ParseError::sqlstate(ERRCODE_INVALID_RECURSION, message);
    let Some(("SelectStmt", statement)) = tagged_node(&query["node"]) else {
        return Err(invalid(format!(
            "recursive query \"{name}\" must not contain data-modifying statements"
        )));
    };
    if statement["op"] != SetOperation::SetopUnion as i32 {
        return Err(invalid(format!(
            "recursive query \"{name}\" does not have the form non-recursive-term UNION [ALL] recursive-term"
        )));
    }
    let walker = |context| WellFormedWalker {
        name,
        inner_withs: Vec::new(),
        context,
        self_references: 0,
    };
    // PostgreSQL checks the WITH clause before the UNION terms, so a reference in it gets
    // this error.
    let with = &statement["with_clause"];
    if !with.is_null() {
        let mut walker = walker(RecursionContext::Sublink);
        walk_children(&with["ctes"], &mut |tag, node| walker.node(tag, node))?;
    }
    // LIMIT ALL, LIMIT NULL and OFFSET NULL count too: the parse tree has a NULL constant.
    let clause = if !is_empty(&statement["sort_clause"]) {
        Some("ORDER BY")
    } else if !statement["limit_offset"].is_null() {
        Some("OFFSET")
    } else if !statement["limit_count"].is_null() {
        Some("LIMIT")
    } else if !is_empty(&statement["locking_clause"]) {
        Some("FOR UPDATE/SHARE")
    } else {
        None
    };
    if let Some(clause) = clause {
        return Err(ParseError::sqlstate(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("{clause} in a recursive query is not implemented"),
        ));
    }
    walker(RecursionContext::NonRecursiveTerm).select_arm(&statement["larg"])?;
    let mut recursive_term = walker(RecursionContext::Ok);
    recursive_term.select_arm(&statement["rarg"])?;
    if recursive_term.self_references != 1 {
        // PostgreSQL raises this error for a reference in the WITH clause of a data-modifying
        // statement.
        return Err(ParseError::internal_error("missing recursive reference"));
    }
    Ok(())
}

/// The `checkWellFormedRecursion` walker for one part of a query that reads itself.
struct WellFormedWalker<'a> {
    name: &'a str,
    /// The names that each enclosing WITH clause gives to its queries.
    inner_withs: Vec<Vec<&'a str>>,
    context: RecursionContext,
    self_references: usize,
}

impl<'a> WellFormedWalker<'a> {
    /// Port of `checkWellFormedRecursionWalker`.
    fn node(&mut self, tag: &'a str, node: &'a Value) -> Result<(), ParseError> {
        let save_context = self.context;
        match tag {
            "RangeVar" => self.range_var(node),
            "SelectStmt" => self.select(node),
            "JoinExpr" => {
                let outer = |walker: &mut Self| {
                    if save_context == RecursionContext::Ok {
                        walker.context = RecursionContext::OuterJoin;
                    }
                };
                let join_type = node["jointype"].as_i64();
                let is = |join: JoinType| join_type == Some(join as i64);
                if is(JoinType::JoinInner) {
                    self.walk(&node["larg"])?;
                    self.walk(&node["rarg"])?;
                } else if is(JoinType::JoinLeft) {
                    self.walk(&node["larg"])?;
                    outer(self);
                    self.walk(&node["rarg"])?;
                } else if is(JoinType::JoinFull) {
                    outer(self);
                    self.walk(&node["larg"])?;
                    self.walk(&node["rarg"])?;
                } else if is(JoinType::JoinRight) {
                    outer(self);
                    self.walk(&node["larg"])?;
                    self.context = save_context;
                    self.walk(&node["rarg"])?;
                } else {
                    return Err(ParseError::internal_error(format!(
                        "unrecognized join type: {join_type:?}"
                    )));
                }
                self.context = save_context;
                self.walk(&node["quals"])
            }
            "SubLink" => {
                self.context = RecursionContext::Sublink;
                self.walk(&node["subselect"])?;
                self.context = save_context;
                self.walk(&node["testexpr"])
            }
            _ => walk_node_children(tag, node, &mut |tag, node| self.node(tag, node)),
        }
    }

    fn walk(&mut self, value: &'a Value) -> Result<(), ParseError> {
        walk_children(value, &mut |tag, node| self.node(tag, node))
    }

    fn range_var(&mut self, table: &'a Value) -> Result<(), ParseError> {
        if cte_reference(table, &self.inner_withs) != Some(self.name) {
            return Ok(());
        }
        let name = self.name;
        let place = match self.context {
            RecursionContext::Ok => {
                self.self_references += 1;
                if self.self_references == 1 {
                    return Ok(());
                }
                return Err(ParseError::sqlstate(
                    ERRCODE_INVALID_RECURSION,
                    format!(
                        "recursive reference to query \"{name}\" must not appear more than once"
                    ),
                ));
            }
            RecursionContext::NonRecursiveTerm => "its non-recursive term",
            RecursionContext::Sublink => "a subquery",
            RecursionContext::OuterJoin => "an outer join",
            RecursionContext::Intersect => "INTERSECT",
            RecursionContext::Except => "EXCEPT",
        };
        Err(ParseError::sqlstate(
            ERRCODE_INVALID_RECURSION,
            format!("recursive reference to query \"{name}\" must not appear within {place}"),
        ))
    }

    /// A SelectStmt that is the `larg` or `rarg` of a set operation, or nothing.
    fn select_arm(&mut self, statement: &'a Value) -> Result<(), ParseError> {
        if statement.is_null() {
            return Ok(());
        }
        self.select(statement)
    }

    /// The SelectStmt case of `checkWellFormedRecursionWalker`.
    fn select(&mut self, statement: &'a Value) -> Result<(), ParseError> {
        let with = &statement["with_clause"];
        if with.is_null() {
            return self.select_statement(statement);
        }
        let ctes = inner_ctes(with);
        let level = self.inner_withs.len();
        if with["recursive"] == true {
            self.inner_withs
                .push(ctes.iter().map(|(name, _)| *name).collect());
            for &(_, query) in &ctes {
                self.walk(query)?;
            }
        } else {
            self.inner_withs.push(Vec::new());
            for &(name, query) in &ctes {
                self.walk(query)?;
                self.inner_withs[level].push(name);
            }
        }
        self.select_statement(statement)?;
        self.inner_withs.pop();
        Ok(())
    }

    /// Port of `checkWellFormedSelectStmt`.
    fn select_statement(&mut self, statement: &'a Value) -> Result<(), ParseError> {
        let save_context = self.context;
        let operation = statement["op"].as_i64();
        let is = |candidate: SetOperation| operation == Some(candidate as i64);
        let is_intersect = is(SetOperation::SetopIntersect);
        if save_context != RecursionContext::Ok || !(is_intersect || is(SetOperation::SetopExcept))
        {
            return walk_node_children("SelectStmt", statement, &mut |tag, node| {
                self.node(tag, node)
            });
        }
        let all = statement["all"] == true;
        if all {
            self.context = if is_intersect {
                RecursionContext::Intersect
            } else {
                RecursionContext::Except
            };
        }
        self.select_arm(&statement["larg"])?;
        if !is_intersect {
            self.context = RecursionContext::Except;
        }
        self.select_arm(&statement["rarg"])?;
        self.context = save_context;
        for clause in [
            "sort_clause",
            "limit_offset",
            "limit_count",
            "locking_clause",
        ] {
            self.walk(&statement[clause])?;
        }
        Ok(())
    }
}

/// The table name when it can name a CTE being checked: unqualified, and no WITH of
/// `inner_withs` reuses it.
fn cte_reference<'a>(table: &'a Value, inner_withs: &[Vec<&'a str>]) -> Option<&'a str> {
    if table["schemaname"] != "" {
        return None;
    }
    let name = table["relname"].as_str()?;
    let captured = inner_withs.iter().flatten().any(|inner| *inner == name);
    (!captured).then_some(name)
}

/// The name and query of each CTE of `with`.
fn inner_ctes(with: &Value) -> Vec<(&str, &Value)> {
    with["ctes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|cte| {
            let cte = &cte["node"]["CommonTableExpr"];
            Some((cte["ctename"].as_str()?, &cte["ctequery"]))
        })
        .collect()
}

/// Calls `visit` with the type and fields of each top-level node in `value`, a node, a
/// list of nodes, or the fields of a non-node struct.
fn walk_children<'a>(
    value: &'a Value,
    visit: &mut impl FnMut(&'a str, &'a Value) -> Result<(), ParseError>,
) -> Result<(), ParseError> {
    match value {
        Value::Array(items) => items.iter().try_for_each(|item| walk_children(item, visit)),
        Value::Object(_) => match tagged_node(value) {
            Some((tag, node)) => visit(tag, node),
            None => walk_node_children("", value, visit),
        },
        _ => Ok(()),
    }
}

/// The fields of a serialized `SelectStmt` that hold expressions and clauses, in PostgreSQL's
/// walk order, which decides the error of a query with two faults. The other fields are
/// `with_clause`, the set operation (`op`, `all`) and its terms (`larg`, `rarg`), and the
/// flags `group_distinct` and `limit_option`.
const SELECT_STMT_CHILDREN: [&str; 13] = [
    "distinct_clause",
    "into_clause",
    "target_list",
    "from_clause",
    "where_clause",
    "group_clause",
    "having_clause",
    "window_clause",
    "values_lists",
    "sort_clause",
    "limit_offset",
    "limit_count",
    "locking_clause",
];

/// Port of `raw_expression_tree_walker`, except that it skips WITH clauses: the walkers
/// read them themselves.
fn walk_node_children<'a>(
    tag: &str,
    node: &'a Value,
    visit: &mut impl FnMut(&'a str, &'a Value) -> Result<(), ParseError>,
) -> Result<(), ParseError> {
    let Some(fields) = node.as_object() else {
        return Ok(());
    };
    if tag == "SelectStmt" {
        for field in SELECT_STMT_CHILDREN {
            walk_children(&node[field], visit)?;
        }
        // The terms of a set operation are SelectStmt structs, not nodes.
        for term in [&node["larg"], &node["rarg"]] {
            if !term.is_null() {
                visit("SelectStmt", term)?;
            }
        }
        return Ok(());
    }
    for (name, field) in fields {
        match name.as_str() {
            "with_clause" => {}
            // The target table of a data-modifying statement and of an INTO
            // clause is a RangeVar struct, not a node.
            "relation" | "rel" if field.get("relname").is_some() => visit("RangeVar", field)?,
            _ => walk_children(field, visit)?,
        }
    }
    Ok(())
}

/// The type and fields of the node `value`. None when it is not a node.
fn tagged_node(value: &Value) -> Option<(&str, &Value)> {
    let mut fields = value.as_object()?.iter();
    let (tag, node) = fields.next()?;
    let is_node = fields.next().is_none() && tag.starts_with(|c: char| c.is_ascii_uppercase());
    is_node.then_some((tag.as_str(), node))
}

fn is_empty(list: &Value) -> bool {
    list.as_array().is_none_or(|list| list.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg_query::protobuf::{
        node, DeleteStmt, InsertStmt, IntoClause, JoinExpr, MergeStmt, Node, RangeVar, SelectStmt,
        SubLink, UpdateStmt, WithClause,
    };

    fn field_names(value: Result<Value, serde_json::Error>) -> BTreeSet<String> {
        value
            .expect("a parse tree serializes")
            .as_object()
            .expect("a struct serializes as an object")
            .keys()
            .cloned()
            .collect()
    }

    fn assert_fields(value: Result<Value, serde_json::Error>, fields: &[&str]) {
        let names = field_names(value);
        for field in fields {
            assert!(names.contains(*field), "no field {field} in {names:?}");
        }
    }

    /// The walkers read the parse tree by the names that serde gives to the fields of
    /// pg_query's structs. A name that a new pg_query changes fails here.
    #[test]
    fn walkers_read_fields_that_the_parse_tree_has() {
        let mut select_children = field_names(serde_json::to_value(SelectStmt::default()));
        for field in [
            "with_clause",
            "op",
            "all",
            "larg",
            "rarg",
            "group_distinct",
            "limit_option",
        ] {
            assert!(select_children.remove(field), "no field {field}");
        }
        // A new field of SelectStmt must get a place in the walk order.
        assert_eq!(
            select_children,
            SELECT_STMT_CHILDREN.map(String::from).into()
        );
        assert_fields(
            serde_json::to_value(WithClause::default()),
            &["ctes", "recursive"],
        );
        assert_fields(
            serde_json::to_value(CommonTableExpr::default()),
            &["ctename", "ctequery"],
        );
        assert_fields(
            serde_json::to_value(InsertStmt::default()),
            &["with_clause", "relation"],
        );
        assert_fields(
            serde_json::to_value(UpdateStmt::default()),
            &["with_clause", "relation"],
        );
        assert_fields(
            serde_json::to_value(DeleteStmt::default()),
            &["with_clause", "relation"],
        );
        assert_fields(
            serde_json::to_value(MergeStmt::default()),
            &["with_clause", "relation"],
        );
        assert_fields(serde_json::to_value(IntoClause::default()), &["rel"]);
        assert_fields(
            serde_json::to_value(RangeVar::default()),
            &["schemaname", "relname"],
        );
        assert_fields(
            serde_json::to_value(JoinExpr::default()),
            &["jointype", "larg", "rarg", "quals"],
        );
        assert_fields(
            serde_json::to_value(SubLink::default()),
            &["subselect", "testexpr"],
        );

        // A node serializes as {"node": {"<type>": {..}}}.
        let tag = |node: node::Node| {
            let value = serde_json::to_value(Node { node: Some(node) }).expect("a node serializes");
            let (tag, _) = tagged_node(&value["node"]).expect("a node has one tag");
            tag.to_string()
        };
        assert_eq!(tag(node::Node::RangeVar(RangeVar::default())), "RangeVar");
        assert_eq!(tag(node::Node::SelectStmt(Box::default())), "SelectStmt");
        assert_eq!(tag(node::Node::InsertStmt(Box::default())), "InsertStmt");
        assert_eq!(tag(node::Node::UpdateStmt(Box::default())), "UpdateStmt");
        assert_eq!(tag(node::Node::DeleteStmt(Box::default())), "DeleteStmt");
        assert_eq!(tag(node::Node::MergeStmt(Box::default())), "MergeStmt");
        assert_eq!(tag(node::Node::JoinExpr(Box::default())), "JoinExpr");
        assert_eq!(tag(node::Node::SubLink(Box::default())), "SubLink");
        assert_eq!(
            tag(node::Node::CommonTableExpr(Box::default())),
            "CommonTableExpr"
        );
    }
}
