// PostgreSQL 18.6 parse_expr.c and parse_node.c. See licenses/postgres-license.md.
use super::*;
use ast::Operator as Op;

impl Typer<'_> {
    pub fn typed(&self, expr: &mut Expr) -> Result<TypedExpr> {
        let value = self.expression(expr)?;
        match (&value.kind, &mut *expr) {
            (
                Kind::Operator {
                    oid,
                    function,
                    quantifier: None,
                },
                Expr::Binary(..) | Expr::Unary(..),
            ) => {
                let (syntax, mut args) = match std::mem::take(expr) {
                    Expr::Binary(left, op, right) => {
                        (ast::OperatorSyntax::Binary(op), vec![left, right])
                    }
                    Expr::Unary(op, arg) => (ast::OperatorSyntax::Prefix(op), vec![arg]),
                    _ => unreachable!(),
                };
                value.bind_arguments(&mut args);
                *expr = Expr::TypedCall {
                    operator: Some((*oid, syntax)),
                    function: ast::FunctionId(*function),
                    argument_types: args.iter().map(|a| a.dialect_type()).collect(),
                    args,
                    result: value.ty.id,
                    comparison: self.catalog.comparison(*oid),
                };
            }
            (
                Kind::Array,
                Expr::FunctionCall {
                    args, schema_expr, ..
                },
            ) => {
                value.bind_arguments(args);
                schema_expr.result = Some(value.ty);
            }
            (Kind::Constant(_), Expr::Literal(lit @ Literal::Numeric(_))) => {
                *expr = Expr::TypedConst {
                    value: lit.clone(),
                    ty: value.ty,
                };
            }
            (
                _,
                Expr::Cast {
                    binding: Some(_), ..
                }
                | Expr::TypedCall { .. }
                | Expr::TypedConst { .. },
            ) => {}
            _ => value.attach(expr),
        }
        Ok(value)
    }

    // Debug builds reserve space for the locals of every match arm at
    // each level of recursion. Keep large arms in separate functions.
    fn expression(&self, expr: &mut Expr) -> Result<TypedExpr> {
        match expr {
            Expr::Resolved { ty, .. } => Ok(self
                .construct("bound expression", i64::from(ty.id.0), vec![])?
                .with_modifier(ty.modifier.0)),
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
            Expr::Cast {
                binding: Some(binding),
                type_name: None,
                expr,
            } => {
                let input = self.typed(expr)?;
                self.node(
                    Kind::Construct("bound cast"),
                    i64::from(binding.result.id.0),
                    vec![input],
                )
                .map(|e| e.with_modifier(binding.result.modifier.0))
            }
            Expr::Cast {
                binding,
                expr,
                type_name: Some(t),
            } => {
                let (value, source) = if matches!(**expr, Expr::Register { .. }) {
                    // The sequence scan declares each register at the projection.
                    let ty = self.named_type(t)?;
                    (self.construct("register", i64::from(ty.id.0), vec![])?, ty)
                } else {
                    self.cast(expr, t)?
                };
                *binding = Some(value.cast_binding(source));
                Ok(value)
            }
            Expr::Collate(e, n) => self.collate(e, n.as_str()),
            Expr::Unary(op, e) => self.operator(
                &[crate::execution::prefix_operator_name(op).unwrap().into()],
                vec![self.typed(e)?],
                None,
            ),
            Expr::Binary(l, op, r) => self.binary(l, op, r),
            Expr::FunctionCall {
                schema_expr, args, ..
            } => self.call(schema_expr.syntax.as_deref(), args),
            Expr::Array { elements } => self.array(elements, None),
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

    fn collate(&self, e: &mut Expr, n: &str) -> Result<TypedExpr> {
        let input = self.typed(e)?;
        if input.oid() != UNKNOWNOID && self.type_row(input.oid())?.collation == 0 {
            return Err(reject(
                "42804",
                format!(
                    "collations are not supported by type {}",
                    self.catalog.format_type_name(input.oid())
                ),
            ));
        }
        let (ns, name) = if let Some((ns, name)) = n.split_once('\0') {
            (Some(self.namespace(ns)?), name)
        } else {
            (None, n)
        };
        let coll = self
            .catalog
            .collation(ns, name)
            .ok_or_else(|| reject("42704", "collation lookup"))?;
        let modifier = input.ty.modifier;
        let mut result = self.node(Kind::Collate, input.oid(), vec![input])?;
        result.ty.modifier = modifier;
        result.explicit = true;
        result.collation = coll;
        Ok(result)
    }

    fn binary(&self, l: &mut Expr, op: &Op, r: &mut Expr) -> Result<TypedExpr> {
        let symbol = match op {
            Op::Concat => "||",
            Op::ArrowRight => "->",
            Op::ArrowRightShift => "->>",
            Op::ArrayContains => "@>",
            Op::ArrayOverlap => "&&",
            _ => crate::execution::binary_operator_name(op)
                .ok_or_else(|| Unsupported::Node(op.into()))?,
        };
        self.op(symbol, self.typed(l)?, self.typed(r)?)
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

    fn call(&self, syntax: Option<&Syntax>, args: &mut [Box<Expr>]) -> Result<TypedExpr> {
        match syntax {
            Some(Syntax::ScalarArray(name, quantifier)) => {
                self.operator(name, self.list(args)?, Some(*quantifier))
            }
            _ => Err(Unsupported::Call.into()),
        }
    }
    pub(super) fn array_input(
        &self,
        expr: &mut Expr,
        target: Option<(i64, i32)>,
    ) -> Result<Option<TypedExpr>> {
        match expr {
            Expr::Array { elements } => self.array(elements, target).map(Some),
            Expr::FunctionCall {
                name,
                args,
                schema_expr,
                ..
            } => {
                if name.as_str() != "array" {
                    return Ok(None);
                };
                let a = self.array(args, target)?;
                a.bind_arguments(args);
                schema_expr.result = Some(a.ty);
                Ok(Some(a))
            }
            _ => Ok(None),
        }
    }

    pub(super) fn array(
        &self,
        elements: &mut [Box<Expr>],
        target: Option<(i64, i32)>,
    ) -> Result<TypedExpr> {
        let mut multidim = false;
        let mut values = vec![];
        for e in elements {
            let value = if let Some(nested) = self.array_input(e, target)? {
                multidim = true;
                nested
            } else {
                self.typed(e)?
            };
            multidim |= !matches!(value.oid(), INT2VECTOROID | OIDVECTOROID)
                && get_element_type(self.catalog, value.oid()) != 0;
            values.push(value);
        }
        let (array, elem, context) = if let Some((a, m)) = target {
            let elem = if multidim {
                a
            } else {
                get_element_type(self.catalog, a)
            };
            let mut t = ty(elem);
            t.modifier = TypeMod(m);
            (a, t, Coercion::Explicit)
        } else {
            if values.is_empty() {
                return Err(reject("42P18", "empty array"));
            }
            let common = self.common(&values, "ARRAY")?;
            (
                if multidim {
                    common
                } else {
                    self.array_type(common)?
                },
                ty(common),
                Coercion::Implicit,
            )
        };
        if multidim && get_element_type(self.catalog, array) == 0 {
            return Err(reject("42704", "array element"));
        }
        let children = self.convert_list(values, elem, context)?;
        let modifier = TypedExpr::common_modifier(&children);
        Ok(self
            .node(Kind::Array, array, children)?
            .with_modifier(modifier.0))
    }

    pub(super) fn convert_list(
        &self,
        items: Vec<TypedExpr>,
        target: DialectType,
        context: Coercion,
    ) -> Result<Vec<TypedExpr>> {
        items
            .into_iter()
            .map(|e| self.convert(e, target, context))
            .collect()
    }
}

impl TypedExpr {
    fn bind_arguments(&self, args: &mut [Box<Expr>]) {
        assert!(args.len() <= self.children.len());
        for (arg, input) in args.iter_mut().zip(&self.children) {
            input.bind_argument(arg);
        }
    }

    fn bind_argument(&self, arg: &mut Expr) {
        let source = arg.dialect_type().expect("typed call argument");
        if source == self.ty {
            return;
        }
        *arg = Expr::Cast {
            binding: Some(self.cast_binding(source)),
            expr: Box::new(std::mem::take(arg)),
            type_name: None,
        };
    }

    fn cast_binding(&self, source: DialectType) -> ast::CastBinding {
        let function = match self.kind {
            Kind::Coerce(resolve::ArgCoercion::Function(oid)) => Some(ast::FunctionId(oid as u32)),
            _ => None,
        };
        ast::CastBinding {
            source,
            result: self.ty,
            function,
        }
    }
}
