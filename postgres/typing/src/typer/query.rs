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
    pub fn predicate(&self, e: &mut Expr) -> Result<TypedExpr> {
        let mut level = self.clone();
        level.expr_context = ExprContext::Scalar;
        let e = level.typed(e)?;
        e.check_scalar("predicate")?;
        self.boolean(e)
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
pub(super) fn aggregate_at(e: &TypedExpr, level: usize) -> bool {
    if matches!(e.kind, Kind::Function { aggregate: true, window: None, aggregate_level, .. } if aggregate_level == level)
    {
        return true;
    }
    let inner = level + usize::from(matches!(e.kind, Kind::Subquery { .. }));
    e.children.iter().any(|c| aggregate_at(c, inner))
}
