// PostgreSQL 18.6 parse_expr.c and parse_node.c. See licenses/postgres-license.md.
use super::*;

impl Typer<'_> {
    pub fn typed(&self, expr: &mut Expr) -> Result<TypedExpr> {
        match expr {
            Expr::Literal(value) => self.constant(value),
            Expr::TypedConst { value, ty } => Ok(self
                .node(Kind::Constant(value.clone()), i64::from(ty.id.0), vec![])?
                .with_modifier(ty.modifier.0)),
            Expr::TypedCall {
                operator: Some((oid, _)),
                function,
                args,
                result,
                ..
            } => self.node(
                Kind::Operator {
                    oid: *oid,
                    function: function.0,
                    quantifier: None,
                },
                i64::from(result.0),
                self.list(args)?,
            ),
            Expr::TypedCall {
                function,
                args,
                result,
                ..
            } => self.node(
                Kind::Function {
                    oid: function.0,
                    variadic: 0,
                    direct: 0,
                    aggregate: false,
                    distinct: false,
                    order: Box::default(),
                    aggregate_level: 0,
                    window: None,
                    set: self.catalog.returns_set(function.0),
                },
                i64::from(result.0),
                self.list(args)?,
            ),
            Expr::Column { table, column, .. } => self.column_reference(*table, *column),
            Expr::RowId { table, .. } => {
                let id = usize::from(*table);
                let bound = self.bound.borrow();
                let (depth, relation) = bound.tables.get(&id).ok_or(Unsupported::ColumnType)?;
                // Keep the hidden key distinct from every declared column and the whole row.
                self.bound_column(&Column::rowid(), *depth, id, relation.columns.len())
            }
            Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => {
                Err(Unsupported::Node("unbound name").into())
            }
            Expr::Parameter(p) => {
                let index = p.index.get();
                let initial = match &p.kind {
                    ast::ParameterKind::Declared(t) => self.named_type(t)?.id.0,
                    _ => UNKNOWNOID as u32,
                };
                let oid = *self.params.borrow_mut().entry(index).or_insert(initial);
                self.node(Kind::Parameter(index), i64::from(oid), vec![])
            }
            Expr::Parenthesized(items) if items.len() == 1 => self.typed(&mut items[0]),
            Expr::Parenthesized(items) => self.node(Kind::Row, RECORDOID, self.list(items)?),
            Expr::Default => Err(reject("42601", "DEFAULT outside assignment")),
            _ => Err(Unsupported::Node((&*expr).into()).into()),
        }
    }

    fn column_reference(&self, table: ast::TableInternalId, column: usize) -> Result<TypedExpr> {
        let id = usize::from(table);
        if let Some((depth, relation)) = self.bound.borrow().tables.get(&id) {
            if column == usize::MAX {
                return self.whole_row(relation, *depth, id);
            }
            let col = relation
                .columns
                .get(column)
                .ok_or(Unsupported::ColumnType)?;
            return self.bound_column(col, *depth, id, column);
        }
        let t = self
            .context
            .and_then(|c| c.column_type(table, column))
            .ok_or(Unsupported::ColumnType)?;
        Ok(self
            .node(Kind::BoundColumn(table, column), i64::from(t.id.0), vec![])?
            .with_modifier(t.modifier.0))
    }

    fn constant(&self, value: &Literal) -> Result<TypedExpr> {
        let oid = match value {
            Literal::Null | Literal::String(_) => UNKNOWNOID,
            Literal::True | Literal::False => 16,
            Literal::Numeric(n) => match n.replace('_', "").parse::<i64>() {
                Ok(v) if i32::try_from(v).is_ok() => 23,
                Ok(_) => 20,
                Err(_) => 1700,
            },
            Literal::CurrentDate => 1082,
            Literal::CurrentTime => 1266,
            Literal::CurrentTimestamp => 1184,
            _ => return Err(Unsupported::Node(value.into()).into()),
        };
        self.node(Kind::Constant(value.clone()), oid, vec![])
    }
    fn list(&self, items: &mut [Box<Expr>]) -> Result<Vec<TypedExpr>> {
        items.iter_mut().map(|e| self.typed(e)).collect()
    }
}
