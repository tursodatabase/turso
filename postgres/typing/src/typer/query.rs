// PostgreSQL 18.6 analyze.c, parse_clause.c, parse_expr.c and parse_target.c.
// See licenses/postgres-license.md.
use super::*;
use std::collections::BTreeSet;

/// Column indexes of simple GROUP BY keys, by relation.
type CommonGroupColumns = BTreeSet<(usize, usize)>;

impl TypedExpr {
    fn check_scalar(&self, context: &'static str) -> Result<()> {
        if self.has_aggregate() {
            return Err(reject("42803", context));
        }
        if self.has_window() {
            return Err(reject("42P20", context));
        }
        if self.has_set() {
            return Err(reject("0A000", context));
        }
        Ok(())
    }

    pub(super) fn references_level(&self, level: usize) -> bool {
        if let Kind::Column { depth, .. } = self.kind {
            return depth == level;
        }
        let inner = level + usize::from(matches!(self.kind, Kind::Subquery { .. }));
        self.children.iter().any(|c| c.references_level(inner))
    }
}

impl Typer<'_> {
    pub(super) fn subquery(&self, id: ast::TableInternalId) -> Result<TypedQuery> {
        self.bound
            .borrow()
            .subqueries
            .get(&usize::from(id))
            .cloned()
            .ok_or_else(|| Unsupported::Node("unbound subquery").into())
    }

    pub(super) fn scalar_query(&self, sub: TypedQuery, array: bool) -> Result<TypedExpr> {
        let [target] = sub.targets.as_slice() else {
            return Err(reject("42601", "scalar subquery width"));
        };
        // get_promoted_array_type adds a dimension when the element
        // is itself an array. A vector can have its own array type.
        let oid = if array {
            let row = self.type_row(target.oid())?;
            if row.array_type == 0 && row.array_element != 0 {
                target.oid()
            } else {
                self.array_type(target.oid())?
            }
        } else {
            target.oid()
        };
        let collation = target.collation;
        let modifier = target.ty.modifier;
        let mut node = sub.into_node(self, oid)?;
        node.collation = collation;
        node.ty.modifier = modifier;
        Ok(node)
    }

    pub(super) fn compare_query(
        &self,
        names: &[String],
        lhs: &mut Expr,
        sub: TypedQuery,
        quantifier: Option<Quantifier>,
    ) -> Result<TypedExpr> {
        let left = self.typed(lhs)?;
        let args = if left.kind == Kind::Row {
            Arc::unwrap_or_clone(left.0).children
        } else {
            vec![left]
        };
        let outputs = sub
            .targets
            .iter()
            .enumerate()
            .map(|(i, target)| {
                let mut e = self.node(Kind::QueryOutput(i), target.oid(), vec![])?;
                e.ty = target.ty;
                e.collation = target.collation;
                Ok(e)
            })
            .collect::<Result<_>>()?;
        let comparison = self.row_compare(names, args, outputs)?;
        self.construct(
            match quantifier {
                Some(Quantifier::All) => "all subquery",
                Some(Quantifier::Any) => "any subquery",
                None => "subquery comparison",
            },
            16,
            vec![comparison, sub.into_node(self, RECORDOID)?],
        )
    }

    pub fn check_constraint(&self, expr: &mut Expr) -> Result<()> {
        self.boolean_argument(expr, "CHECK")?.check_scalar("CHECK")
    }

    pub fn predicate(&self, e: &mut Expr) -> Result<TypedExpr> {
        let mut level = self.clone();
        level.expr_context = ExprContext::Scalar;
        let e = level.typed(e)?;
        e.check_scalar("predicate")?;
        self.boolean(e)
    }

    pub(super) fn merge(&self, values: Vec<TypedExpr>, kind: &'static str) -> Result<TypedExpr> {
        let common = self.common(&values, kind)?;
        let mut items = Vec::with_capacity(values.len());
        for value in values {
            // transformSetOperationTree leaves unknown expressions alone
            // unless they are constants or parameters. Only the set output
            // acquires the common type in that case.
            if matches!(kind, "UNION" | "INTERSECT" | "EXCEPT")
                && value.oid() == UNKNOWNOID
                && !matches!(value.kind, Kind::Constant(_) | Kind::Parameter(_))
            {
                items.push(value);
            } else {
                items.push(self.convert_common(value, common, kind)?);
            }
        }
        let node = match kind {
            "UNION" | "INTERSECT" | "EXCEPT" => "set operation",
            _ => kind,
        };
        self.construct(node, common, items)
    }

    pub(super) fn join_column(
        &self,
        left: TypedExpr,
        right: TypedExpr,
        kind: ast::JoinType,
    ) -> Result<TypedExpr> {
        let mut merged = self.merge(vec![left, right], "join")?;
        // buildMergedJoinVar preserves the identity of an uncoerced input.
        if kind.contains(ast::JoinType::LEFT | ast::JoinType::RIGHT) {
            return Ok(merged);
        }
        let right = kind.contains(ast::JoinType::RIGHT)
            || (!kind.contains(ast::JoinType::LEFT)
                && !matches!(merged.children[0].kind, Kind::Column { .. })
                && matches!(merged.children[1].kind, Kind::Column { .. }));
        let mut column = merged.children.swap_remove(usize::from(right));
        column.ty.modifier = merged.ty.modifier;
        Ok(column)
    }

    pub(super) fn whole_row(
        &self,
        r: &Relation,
        depth: usize,
        relation: usize,
    ) -> Result<TypedExpr> {
        self.node(
            Kind::Column {
                depth,
                relation,
                column: usize::MAX,
            },
            if r.row_type == 0 {
                RECORDOID
            } else {
                i64::from(r.row_type)
            },
            vec![],
        )
    }

    pub(super) fn bound_column(
        &self,
        c: &Column,
        depth: usize,
        relation: usize,
        column: usize,
    ) -> Result<TypedExpr> {
        let mut e = self.node(
            Kind::Column {
                depth,
                relation,
                column,
            },
            i64::from(c.ty.id.0),
            vec![],
        )?;
        e.ty = c.ty;
        e.collation = c.collation;
        Ok(e)
    }

    pub(super) fn sort(&self, expr: &mut Expr) -> Result<TypedExpr> {
        let value = self.output(self.typed(expr)?)?;
        self.require_comparison(&value, true)?;
        Ok(value)
    }

    fn binary_compatible(&self, source: i64, target: i64) -> Result<bool> {
        let base = self.base(source)?;
        Ok(base == target
            || target == RECORDOID && is_complex(self.catalog, base)?
            || self.catalog.pg_cast(base, target).is_some_and(|row| {
                row.context == Coercion::Implicit && row.method == CastMethod::Binary
            }))
    }
    pub(super) fn require_comparison(&self, value: &TypedExpr, ordering: bool) -> Result<()> {
        self.comparison_type(value.oid(), ordering)?;
        self.note_sort_collation(value);
        Ok(())
    }
    fn note_sort_collation(&self, value: &TypedExpr) {
        if value.collation_conflict {
            self.sort_conflict.set(true);
        }
    }
    // get_sort_group_operators uses the default btree family for sorting.
    // Grouping can also use equality from a default hash family.
    fn comparison_type(&self, oid: i64, ordering: bool) -> Result<()> {
        let oid = self.base(oid)?;
        let row = self.type_row(oid)?;
        if row.array_element != 0 {
            return self.comparison_type(row.array_element, ordering);
        }
        if matches!(
            row.kind,
            TypeKind::Range | TypeKind::Multirange | TypeKind::Composite | TypeKind::Enum
        ) {
            return Ok(());
        }
        let methods: &[&str] = if ordering {
            &["btree"]
        } else {
            &["btree", "hash"]
        };
        for method in methods {
            for input in self.catalog.default_opclass_types(method) {
                if self.binary_compatible(oid, input)? {
                    return Ok(());
                }
            }
        }
        Err(reject(
            "42883",
            if ordering {
                "ordering operator"
            } else {
                "grouping operator"
            },
        ))
    }

    fn finish_select(&self, q: &mut TypedQuery, grouped: bool, distinct: bool) -> Result<()> {
        if distinct {
            for value in &q.targets {
                self.require_comparison(value, false)?;
            }
        }
        q.check_collations()?;
        self.check_sort_collations()?;
        let mut checked = q.targets.iter().chain(&q.clauses[q.grouped_from..]);
        if grouped || checked.clone().any(|e| aggregate_at(e, 0)) {
            if let Some(offender) = checked.find_map(|e| ungrouped(e, 0, q)) {
                if let Kind::Column {
                    relation, column, ..
                } = offender.kind
                {
                    let table = &self.bound.borrow().tables[&relation].1;
                    if let Some(col) = table.columns.get(column) {
                        return Err(reject("42803", format!("column \"{}.{}\" must appear in the GROUP BY clause or be used in an aggregate function", table.name, col.name)));
                    }
                }
                return Err(reject("42803", "ungrouped column"));
            }
        }
        Ok(())
    }

    pub(super) fn check_sort_collations(&self) -> Result<()> {
        if self.sort_conflict.get() {
            return Err(reject("42P21", "sort or group collation"));
        }
        Ok(())
    }

    pub fn window(&self, w: &mut ast::Window) -> Result<Vec<TypedExpr>> {
        let mut level = self.clone();
        level.expr_context = ExprContext::WindowDefinition;
        let mut items = vec![];
        for key in &mut w.order_by {
            items.push(level.sort(&mut key.expr)?)
        }
        for key in &mut w.partition_by {
            let value = level.output(level.typed(key)?)?;
            level.require_comparison(&value, false)?;
            items.push(value)
        }
        if let Some(frame) = &mut w.frame_clause {
            // Frame offsets must be scalar even when a sort key can
            // contain an aggregate or a set-returning function.
            level.expr_context = ExprContext::Scalar;
            if w.order_by.is_empty() && frame.mode == ast::FrameMode::Groups {
                return Err(reject("42P20", "GROUPS without order"));
            }
            for bound in std::iter::once(&mut frame.start).chain(&mut frame.end) {
                if let ast::FrameBound::Following(e) | ast::FrameBound::Preceding(e) = bound {
                    let range = frame.mode == ast::FrameMode::Range;
                    if range && w.order_by.len() != 1 {
                        return Err(reject("42P20", "RANGE requires one order key"));
                    }
                    let value = level.typed(e)?;
                    let offset = if range {
                        self.range_offset(self.base(items[0].oid())?, value.oid())?
                    } else {
                        20
                    };
                    let value = self.convert(value, ty(offset), Coercion::Assignment)?;
                    if value.contains(|k| matches!(k, Kind::Column { depth: 0, .. })) {
                        return Err(reject("42P10", "window frame variable"));
                    }
                    items.push(value)
                }
            }
        }
        self.check_sort_collations()?;
        Ok(items)
    }

    // transformFrameOffset prefers an exact match, or the sort key type
    // when the offset is unknown.
    fn range_offset(&self, sort: i64, actual: i64) -> Result<i64> {
        let preferred = if actual == UNKNOWNOID { sort } else { actual };
        let mut result = None;
        let mut count = 0;
        for offset in self.catalog.range_offsets(sort) {
            if resolve::can_coerce_type(self.catalog, &[actual], &[offset], Coercion::Implicit)? {
                if offset == preferred {
                    return Ok(offset);
                }
                result = Some(offset);
                count += 1;
            }
        }
        result
            .filter(|_| count == 1)
            .ok_or_else(|| {
                reject(
                    "0A000",
                    format!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {} and offset type {}",
                        self.catalog.format_type_name(sort),
                        self.catalog.format_type_name(actual)
                    ),
                )
            })
    }
}
impl TypedQuery {
    pub(super) fn check_collations(&self) -> Result<()> {
        if self
            .targets
            .iter()
            .chain(&self.clauses)
            .chain(&self.group_keys)
            .any(|e| e.invalid_collation)
        {
            return Err(reject("42P21", "conflicting collations"));
        }
        Ok(())
    }

    /// Keep the source expressions for parameter checks even when the
    /// outer query reads only a subset of the result columns.
    pub fn add_source(&mut self, typer: &Typer<'_>, source: TypedQuery) -> Result<()> {
        self.clauses.push(source.into_node(typer, RECORDOID)?);
        // A lateral FROM item can read a column of this query before
        // grouping. Only the targets, HAVING and sort keys need group keys.
        self.grouped_from = self.clauses.len();
        Ok(())
    }

    pub fn set_sources(&mut self, tables: &[(ast::TableInternalId, &str, &str)]) {
        for &(id, name, alias) in tables {
            self.source_ids.push(id.into());
            self.shape.sources.push((name.to_owned(), alias.to_owned()));
        }
    }

    pub(super) fn into_node(mut self, typer: &Typer<'_>, oid: i64) -> Result<TypedExpr> {
        self.targets.append(&mut self.clauses);
        self.targets.append(&mut self.group_keys);
        typer.node(
            Kind::Subquery {
                shape: self.shape,
                columns: self.names,
                sources: self.source_ids,
            },
            oid,
            self.targets,
        )
    }
}

impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        self.equal_in(other, &mut Vec::new())
    }
}

impl Node {
    // Core assigns fresh table ids to copies of the same subquery.
    // Compare local columns by FROM position like PostgreSQL Var. Keep
    // core's ids intact for the planner and for correlated references.
    fn equal_in<'a>(
        &'a self,
        other: &'a Self,
        scopes: &mut Vec<(&'a [usize], &'a [usize])>,
    ) -> bool {
        if self.ty != other.ty
            || self.collation != other.collation
            || self.input_collation != other.input_collation
            || self.argument_types != other.argument_types
            || self.explicit != other.explicit
            || self.collation_conflict != other.collation_conflict
            || self.invalid_collation != other.invalid_collation
            || self.arity != other.arity
            || self.children.len() != other.children.len()
        {
            return false;
        }
        match (&self.kind, &other.kind) {
            (
                Kind::Column {
                    depth,
                    relation,
                    column,
                },
                Kind::Column {
                    depth: d,
                    relation: r,
                    column: c,
                },
            ) => {
                if depth != d || column != c {
                    return false;
                }
                if let Some((left, right)) = scopes.iter().rev().nth(*depth) {
                    let l = left.iter().position(|id| id == relation);
                    let r = right.iter().position(|id| id == r);
                    if l.is_some() || r.is_some() {
                        return l == r;
                    }
                }
                return relation == r;
            }
            (
                Kind::Subquery {
                    shape,
                    columns,
                    sources,
                },
                Kind::Subquery {
                    shape: s,
                    columns: c,
                    sources: ids,
                },
            ) => {
                if shape != s || columns != c {
                    return false;
                }
                scopes.push((sources, ids));
            }
            (a, b) if a != b => return false,
            _ => {}
        }
        let equal = self
            .children
            .iter()
            .zip(&other.children)
            .all(|(a, b)| a.equal_in(b, scopes));
        if matches!(self.kind, Kind::Subquery { .. }) {
            scopes.pop();
        }
        equal
    }
}

pub(super) fn aggregate_at(e: &TypedExpr, level: usize) -> bool {
    if matches!(e.kind, Kind::Function { aggregate: true, window: None, aggregate_level, .. } if aggregate_level == level)
    {
        return true;
    }
    let inner = level + usize::from(matches!(e.kind, Kind::Subquery { .. }));
    e.children.iter().any(|c| aggregate_at(c, inner))
}
fn ungrouped<'a>(e: &'a TypedExpr, level: usize, q: &TypedQuery) -> Option<&'a TypedExpr> {
    if level == 0 && q.group_keys.contains(e) {
        return None;
    }
    match e.kind {
        Kind::Column {
            depth, relation, ..
        } if depth == level && q.grouped_relations.contains(&relation) => None,
        Kind::Column {
            depth,
            relation,
            column,
        } if depth == level => (!q.group_keys.iter().any(|key| {
            matches!(key.kind,
                Kind::Column {depth:0, relation:r, column:c} if r==relation && c==column)
        }))
        .then_some(e),
        Kind::Function {
            aggregate: true,
            window: None,
            direct,
            aggregate_level,
            ..
        } if aggregate_level == level => e.children[..direct]
            .iter()
            .find_map(|c| ungrouped(c, level, q)),
        _ => {
            let inner = level + usize::from(matches!(e.kind, Kind::Subquery { .. }));
            e.children.iter().find_map(|c| ungrouped(c, inner, q))
        }
    }
}

/// One arm's typing context. Core decides which columns and aliases each
/// expression references before passing the expression to this context.
#[derive(Default)]
pub struct Arm {
    pub query: TypedQuery,
    pub values: Option<usize>,
    pub grouped: bool,
    pub distinct: bool,
    pub output: bool,
    pub insert: bool,
    pub common: CommonGroupColumns,
    pub row_start: usize,
    pub sort_conflict: bool,
    /// ORDER BY and DISTINCT ON terms in the order core bound them.
    pub sort_keys: Vec<usize>,
}

impl Arm {
    pub fn new(select: &ast::OneSelect, order_by: &[ast::SortedColumn]) -> Self {
        let mut arm = Self::default();
        let shape = &mut arm.query.shape;
        match select {
            ast::OneSelect::Select {
                group_by,
                distinctness,
                from,
                ..
            } => {
                arm.grouped = group_by.is_some();
                arm.distinct = matches!(distinctness, Some(ast::SelectDistinctness::Distinct));
                shape.distinct = arm.distinct;
                shape.grouped = arm.grouped;
                shape.having = group_by.as_ref().is_some_and(|g| g.having.is_some());
                shape.distinct_on = distinctness.as_ref().map_or(0, |d| d.exprs().len());
                if let Some(from) = from {
                    shape.joins.extend(from.joins.iter().map(|j| j.operator));
                }
            }
            ast::OneSelect::Values(rows) => arm.values = Some(rows.first().map_or(0, Vec::len)),
        }
        for term in order_by {
            let direction = term.order.unwrap_or(ast::SortOrder::Asc);
            let nulls = term.nulls.unwrap_or_else(|| {
                turso_pg_parser::translator::PostgreSQLTranslator::postgres_default_nulls_order(
                    direction,
                )
            });
            shape.order.push((direction, nulls));
        }
        arm
    }
}

pub enum Place {
    Target,
    Insert,
    Predicate,
    Order,
    Group,
    Having,
    Limit,
    Returning,
    Assignment,
}

impl Typer<'_> {
    pub fn analyze_bound(&mut self, arm: &mut Arm, place: Place, expr: &mut Expr) -> Result<()> {
        // transformWindowDefinitions runs after the targets and LIMIT.
        self.defer_windows = matches!(place, Place::Target | Place::Order);
        let q = &mut arm.query;
        match place {
            Place::Target | Place::Returning => {
                if arm.values.is_some() {
                    self.expr_context = ExprContext::Values;
                } else if matches!(place, Place::Returning) {
                    self.expr_context = ExprContext::Scalar;
                }
                let mut value = self.typed(expr)?;
                if matches!(place, Place::Returning) {
                    value.check_scalar("RETURNING")?;
                }
                // A bare literal can be lowered here. A later target can
                // still constrain a parameter, so leave it to finish_arm.
                if (matches!(place, Place::Returning)
                    || arm.output
                        && arm.values.is_none()
                        && matches!(value.kind, Kind::Constant(_)))
                    && value.oid() == UNKNOWNOID
                {
                    value = self.output(value)?;
                    value.attach(expr);
                }
                self.check_sort_collations()?;
                q.targets.push(value);
            }
            Place::Predicate => {
                q.clauses.push(self.predicate(expr)?);
                q.grouped_from = q.clauses.len();
            }
            Place::Group => {
                self.expr_context = ExprContext::Group;
                let value = self.output(self.typed(expr)?)?;
                self.add_group_key(arm, value)?;
            }
            Place::Having => {
                self.expr_context = ExprContext::Having;
                let e = self.typed(expr)?;
                if e.has_window() {
                    return Err(reject("42P20", "window in HAVING"));
                }
                if e.has_set() {
                    return Err(reject("0A000", "set in HAVING"));
                }
                q.clauses.push(self.boolean(e)?);
            }
            Place::Order => {
                let e = self.sort(expr)?;
                arm.sort_conflict |= self.sort_conflict.replace(false);
                if arm.distinct {
                    let mut found = false;
                    for target in &q.targets {
                        if self.output(target.clone())? == e {
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        return Err(reject("42P10", "ORDER BY of SELECT DISTINCT"));
                    }
                }
                arm.sort_keys.push(q.clauses.len());
                q.clauses.push(e);
            }
            Place::Limit => {
                self.expr_context = ExprContext::Scalar;
                let input = self.typed(expr)?;
                input.check_scalar("LIMIT")?;
                let e = self.convert(input, ty(20), Coercion::Assignment)?;
                if e.references_level(0) {
                    return Err(reject("42P10", "LIMIT variable"));
                }
                q.clauses.push(e);
            }
            Place::Insert => {
                self.expr_context = ExprContext::SingleRowInsert;
                q.clauses.push(self.typed(expr)?);
            }
            Place::Assignment => {
                self.expr_context = ExprContext::Scalar;
                // Core splits a row assignment into one SET per column after
                // binding its subquery. Keep the targets in that same order.
                if matches!(expr, Expr::Subquery(_)) {
                    if let Some(bind) = self.bind_operand {
                        bind(expr)?;
                    }
                }
                if let Expr::SubqueryResult {
                    subquery_id,
                    query_type: ast::SubqueryType::RowValue { num_regs, .. },
                    ..
                } = expr
                {
                    if *num_regs > 1 {
                        q.clauses.extend(self.subquery(*subquery_id)?.targets);
                        return Ok(());
                    }
                }
                let value = self.typed(expr)?;
                value.check_scalar("assignment")?;
                q.clauses.push(value);
            }
        }
        Ok(())
    }

    /// Resolve a table function against the types of the arguments that
    /// core bound before adding the function to the join.
    pub fn project_call(&self, rel: &mut Relation, args: Vec<TypedExpr>) -> Result<TypedExpr> {
        let call = self.function_call(std::slice::from_ref(&rel.name), args, Default::default())?;
        let label = rel.name.clone();
        self.project_function(rel, &call, label)?;
        Ok(call)
    }

    fn project_function(&self, rel: &mut Relation, call: &TypedExpr, label: String) -> Result<()> {
        if let Kind::Function { oid, .. } = call.kind {
            if call.oid() == RECORDOID {
                let outputs = self.catalog.output_parameters(oid);
                if outputs.is_empty() {
                    return Err(reject("42601", "record column definition list"));
                }
                for (i, (name, field_oid)) in outputs.into_iter().enumerate() {
                    let field = i64::from(field_oid);
                    rel.columns.push(Column {
                        name: if name.is_empty() {
                            format!("column{}", i + 1)
                        } else {
                            name
                        },
                        ty: ty(field),
                        collation: self.type_row(field)?.collation,
                    });
                }
                return Ok(());
            }
        }
        if let Some(composite) = self.relations.iter().find(|r| r.row_type == call.ty.id.0) {
            rel.columns.extend(composite.columns.clone());
        } else {
            rel.columns.push(Column {
                name: label,
                ty: call.ty,
                collation: call.collation,
            });
        }
        Ok(())
    }

    pub fn assigned(&self, e: &mut Expr, col: &Column, default: bool) -> Result<TypedExpr> {
        if matches!(e, Expr::Default) {
            return Ok(self
                .construct("default", i64::from(col.ty.id.0), vec![])?
                .with_modifier(col.ty.modifier.0));
        }
        let input = self.typed(e)?;
        input.check_scalar("assignment")?;
        if default && input.contains(|k| matches!(k, Kind::Column { .. })) {
            return Err(reject("0A000", "default column reference"));
        }
        self.assign_to(
            input,
            col,
            if default {
                "default expression"
            } else {
                "expression"
            },
        )
    }

    pub fn order_target(&self, arm: &mut Arm, index: usize) -> Result<()> {
        let value = self.output(arm.query.targets[index].clone())?;
        self.require_comparison(&value, true)?;
        arm.sort_conflict |= self.sort_conflict.replace(false);
        arm.sort_keys.push(arm.query.clauses.len());
        arm.query.clauses.push(value);
        Ok(())
    }

    pub fn assign(&self, input: TypedExpr, column: &Column) -> Result<TypedExpr> {
        self.assign_to(input, column, "expression")
    }

    fn assign_to(&self, input: TypedExpr, column: &Column, what: &str) -> Result<TypedExpr> {
        let source = input.oid();
        self.convert(input, column.ty, Coercion::Assignment)
            .map_err(|e| match e {
                Error::Rejected(ref reason) if reason.sqlstate() == "42804" => reject(
                    "42804",
                    format!(
                        "column \"{}\" is of type {} but {what} is of type {}",
                        column.name,
                        self.catalog.format_type_name(i64::from(column.ty.id.0)),
                        self.catalog.format_type_name(source)
                    ),
                ),
                _ => e,
            })
    }

    pub fn group_target(&self, arm: &mut Arm, index: usize) -> Result<()> {
        let value = self.output(arm.query.targets[index].clone())?;
        self.add_group_key(arm, value)?;
        self.check_sort_collations()
    }

    fn add_group_key(&self, arm: &mut Arm, value: TypedExpr) -> Result<()> {
        if value.has_aggregate() {
            return Err(reject("42803", "aggregate in GROUP BY"));
        }
        if value.has_window() {
            return Err(reject("42P20", "window in GROUP BY"));
        }
        self.require_comparison(&value, false)?;
        if let Kind::Column {
            depth: 0,
            relation,
            column,
        } = value.kind
        {
            arm.common.insert((relation, column));
        }
        if !arm.query.group_keys.contains(&value) {
            arm.query.group_keys.push(value);
        }
        Ok(())
    }
    pub fn finish_arm(&self, arm: Arm, names: Vec<String>) -> Result<TypedQuery> {
        if arm.sort_conflict {
            return Err(reject("42P21", "sort or group collation"));
        }
        let mut q = arm.query;
        q.names = names;
        if let Some(width) = arm.values.filter(|_| !arm.insert) {
            if width == 0 || q.targets.len() % width != 0 {
                return Err(reject("42601", "VALUES width"));
            }
            let mut cols = vec![vec![]; width];
            for (i, target) in q.targets.drain(..).enumerate() {
                cols[i % width].push(target);
            }
            for col in cols {
                q.targets.push(self.merge(col, "values")?);
            }
            q.names = (1..=width).map(|i| format!("column{i}")).collect();
        }
        for (&relation, (_, table)) in &self.bound.borrow().tables {
            if !table.primary_key.is_empty()
                && table
                    .primary_key
                    .iter()
                    .all(|&i| arm.common.contains(&(relation, i)))
            {
                q.grouped_relations.push(relation);
            }
        }

        if arm.output {
            q.targets = q
                .targets
                .into_iter()
                .map(|e| self.output(e))
                .collect::<Result<_>>()?;
        }
        self.finish_select(&mut q, arm.grouped, arm.distinct)?;
        for (index, target) in q.targets.iter().enumerate() {
            if target.oid() == RECORDOID {
                if let Some(fields) = self.row_columns(target) {
                    q.record_fields.insert(index, fields);
                }
            }
        }
        Ok(q)
    }

    /// PostgreSQL's analyzeCTETargetList exposes unknown columns as text
    /// to the recursive term. The UNION still needs the original literal or
    /// parameter to check it against the type of the other term.
    pub fn recursive_column(&self, column: &mut Column) -> Result<()> {
        if column.ty == ty(UNKNOWNOID) {
            column.ty = ty(25);
            if column.collation == 0 {
                column.collation = self.type_row(25)?.collation;
            }
        }
        Ok(())
    }

    pub fn combine(
        &self,
        q: &mut TypedQuery,
        right: TypedQuery,
        op: ast::CompoundOperator,
    ) -> Result<()> {
        if q.targets.len() != right.targets.len() {
            return Err(reject("42601", "set operation width"));
        }
        q.clauses.extend(right.clauses);
        q.clauses.extend(right.group_keys);
        let kind = match op {
            ast::CompoundOperator::Union | ast::CompoundOperator::UnionAll => "UNION",
            ast::CompoundOperator::Intersect => "INTERSECT",
            ast::CompoundOperator::Except => "EXCEPT",
        };
        let mut targets = vec![];
        for (l, r) in std::mem::take(&mut q.targets)
            .into_iter()
            .zip(right.targets)
        {
            let value = self.merge(vec![l, r], kind)?;
            if op != ast::CompoundOperator::UnionAll {
                if value.collation_conflict {
                    return Err(reject("42P21", "set operation collation"));
                }
                self.comparison_type(value.oid(), false)?;
            }
            targets.push(value);
        }
        q.targets = targets;
        Ok(())
    }
}
