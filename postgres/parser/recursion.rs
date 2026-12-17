//! The checks of PostgreSQL on the queries of a `WITH RECURSIVE`: a port of
//! `makeDependencyGraph` and `checkWellFormedRecursion` of `parse_cte.c`.
//!
//! The walkers read the parse tree as JSON, because pg_query has no function
//! that gives the children of any node, and these checks must see every node
//! (PostgreSQL's `raw_expression_tree_walker`). pg_query writes a node as an
//! object with one field, whose name is the type of the node.

use std::collections::BTreeSet;

use pg_query::protobuf::{CommonTableExpr, JoinType, SetOperation};
use serde_json::Value;

use crate::ParseError;
use turso_pg_catalog::errcodes::{ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_RECURSION};

/// Checks the queries `ctes` of a `WITH RECURSIVE` as PostgreSQL's
/// `transformWithClause` does before it analyzes them: no two queries read
/// each other, and a query that reads itself has the form
/// `non-recursive-term UNION [ALL] recursive-term`, with one reference to
/// itself, in a place of the recursive term that PostgreSQL accepts. Returns
/// for each query whether it reads itself. One refusal here is not
/// PostgreSQL's: it has a FIXME.
pub(crate) fn check_recursive_with(ctes: &[&CommonTableExpr]) -> Result<Vec<bool>, ParseError> {
    let names: Vec<&str> = ctes.iter().map(|cte| cte.ctename.as_str()).collect();
    let queries: Vec<Value> = ctes
        .iter()
        .map(|cte| serde_json::to_value(&cte.ctequery))
        .collect::<Result<_, _>>()
        .map_err(|error| ParseError::internal_error(error.to_string()))?;

    // makeDependencyGraph.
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
    // TopologicalSort: PostgreSQL checks, and then analyzes, each query after
    // the queries that it reads.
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
            // FIXME(pg-with-scope): in PostgreSQL each query of a WITH
            // RECURSIVE sees the queries after it (transformWithClause), so
            // a query of an inner WITH RECURSIVE reads the later query of
            // that WITH with this name. The engine decides from the text
            // whether a query reads itself, and there a query of an inner
            // WITH sees only the queries before it. The engine can then find
            // a recursion that PostgreSQL does not have. A count of the
            // references in the engine that asks the dialect for the scope
            // replaces this.
            return Err(ParseError::not_supported(format!(
                "a WITH RECURSIVE in query \"{0}\" that has a query with the name \"{0}\"",
                names[item]
            )));
        }
    }
    Ok(recursive)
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

/// The walker of `makeDependencyGraph` for one query of the `WITH RECURSIVE`:
/// it finds the queries of the list that the query reads.
struct DependencyWalker<'a> {
    /// The names of the queries of the `WITH RECURSIVE`.
    names: &'a [&'a str],
    /// The index of the query that the walker reads.
    current: usize,
    /// The names that each WITH clause around the node gives to its queries.
    inner_withs: Vec<Vec<&'a str>>,
    /// The indexes of the other queries that the query reads.
    depends_on: BTreeSet<usize>,
    /// Whether the query reads itself.
    recursive: bool,
}

impl<'a> DependencyWalker<'a> {
    /// makeDependencyGraphWalker.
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

    /// WalkInnerWith: a WITH RECURSIVE gives its names to all of its queries
    /// and to the statement, and a WITH gives each name to the queries after
    /// that query and to the statement.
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

/// Where a walker of `checkWellFormedRecursion` is in the query
/// (RecursionContext in PostgreSQL).
#[derive(Clone, Copy, PartialEq)]
enum RecursionContext {
    Ok,
    NonRecursiveTerm,
    Sublink,
    OuterJoin,
    Intersect,
    Except,
}

/// checkWellFormedRecursion for the query `query` with the name `name`,
/// which reads itself.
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
    // PostgreSQL checks the WITH clause of the query before the terms of the
    // UNION, so that a reference in it gets this error and no other.
    let with = &statement["with_clause"];
    if !with.is_null() {
        let mut walker = walker(RecursionContext::Sublink);
        walk_children(&with["ctes"], &mut |tag, node| walker.node(tag, node))?;
    }
    // LIMIT ALL, LIMIT NULL and OFFSET NULL count too: the parse tree has
    // them as a NULL constant.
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
        // PostgreSQL has this error for a reference that only
        // makeDependencyGraph sees, in the WITH clause of a data-modifying
        // statement.
        return Err(ParseError::internal_error("missing recursive reference"));
    }
    Ok(())
}

/// The walker of `checkWellFormedRecursion` for one part of a query that
/// reads itself.
struct WellFormedWalker<'a> {
    /// The name of the query.
    name: &'a str,
    /// The names that each WITH clause around the node gives to its queries.
    inner_withs: Vec<Vec<&'a str>>,
    context: RecursionContext,
    /// The references to the query that the walker found.
    self_references: usize,
}

impl<'a> WellFormedWalker<'a> {
    /// checkWellFormedRecursionWalker.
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
                // The subquery does not depend on the context around it.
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

    /// A SelectStmt that is the `larg` or `rarg` of a set operation, or
    /// nothing.
    fn select_arm(&mut self, statement: &'a Value) -> Result<(), ParseError> {
        if statement.is_null() {
            return Ok(());
        }
        self.select(statement)
    }

    /// The SelectStmt case of checkWellFormedRecursionWalker: the queries of
    /// the WITH clause of the statement with the names that they see, then
    /// the statement.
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

    /// checkWellFormedSelectStmt: a reference is not valid in an INTERSECT
    /// ALL, in the left term of an EXCEPT ALL or in the right term of an
    /// EXCEPT.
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

/// The name of the table `table`, a RangeVar, when the name can be the name
/// of a query of the WITH clause that a walker checks: the name has no
/// schema, and no WITH clause of `inner_withs` gives it to a query.
fn cte_reference<'a>(table: &'a Value, inner_withs: &[Vec<&'a str>]) -> Option<&'a str> {
    if table["schemaname"] != "" {
        return None;
    }
    let name = table["relname"].as_str()?;
    let captured = inner_withs.iter().flatten().any(|inner| *inner == name);
    (!captured).then_some(name)
}

/// The name and the query of each query of the WITH clause `with`.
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

/// Calls `visit` with the type and the fields of each node in `value` that is
/// not in another node. `value` is a node, a list of nodes, or the fields of
/// a struct that is not a node.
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

/// Calls `visit` with each node in the fields `node` of a node of type `tag`,
/// as PostgreSQL's raw_expression_tree_walker does. That function gives a
/// WITH clause to the walker, and the walkers of this file skip it there:
/// they read the WITH clause of a statement themselves.
fn walk_node_children<'a>(
    tag: &str,
    node: &'a Value,
    visit: &mut impl FnMut(&'a str, &'a Value) -> Result<(), ParseError>,
) -> Result<(), ParseError> {
    let Some(fields) = node.as_object() else {
        return Ok(());
    };
    if tag == "SelectStmt" {
        // The order of raw_expression_tree_walker, which decides the error
        // of a query with two faults.
        for field in [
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
        ] {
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

/// The type and the fields of the node `value`. None for a value that is not
/// a node.
fn tagged_node(value: &Value) -> Option<(&str, &Value)> {
    let mut fields = value.as_object()?.iter();
    let (tag, node) = fields.next()?;
    let is_node = fields.next().is_none() && tag.starts_with(|c: char| c.is_ascii_uppercase());
    is_node.then_some((tag.as_str(), node))
}

fn is_empty(list: &Value) -> bool {
    list.as_array().is_none_or(|list| list.is_empty())
}
