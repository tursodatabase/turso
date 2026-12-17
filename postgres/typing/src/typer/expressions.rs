// PostgreSQL 18.6 parse_expr.c and parse_node.c. See licenses/postgres-license.md.
use super::calls::Modifiers;
use super::*;
use ast::Operator as Op;

impl Typer<'_> {
    pub fn typed(&self, expr: &mut Expr) -> Result<TypedExpr> {
        if let Some(bind) = self.bind_operand {
            bind(expr)?;
        }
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
                Kind::Function { oid, .. },
                Expr::FunctionCall {
                    name,
                    args,
                    schema_expr,
                    ..
                },
            ) => {
                value.bind_arguments(args);
                let function = ast::FunctionId(*oid);
                if let [arg] = args.as_slice() {
                    let source = arg.dialect_type().expect("typed call argument");
                    if self.cast_function(name.as_str(), *oid, source, value.ty) {
                        *expr = value.function_cast(name, args.pop().unwrap(), Some(function));
                        return Ok(value);
                    }
                }
                schema_expr.function = Some(function);
                schema_expr.result = Some(value.ty);
            }
            // ParseFuncOrColumn can resolve a type name as a coercion.
            // Converting an unknown constant or parameter folds the cast.
            (
                Kind::Coerce(_) | Kind::Constant(_) | Kind::Parameter(_),
                Expr::FunctionCall { name, args, .. },
            ) => {
                let [input]: [_; 1] = std::mem::take(args).try_into().unwrap();
                *expr = value.function_cast(name, input, None);
            }
            (Kind::Function { oid, .. }, Expr::FunctionCallStar { schema_expr, .. }) => {
                schema_expr.function = Some(ast::FunctionId(*oid));
                schema_expr.result = Some(value.ty);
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
            (
                Kind::Operator {
                    oid,
                    function,
                    quantifier,
                },
                Expr::FunctionCall {
                    args, schema_expr, ..
                },
            ) => {
                if quantifier.is_none() {
                    value.bind_arguments(args);
                }
                schema_expr.operator_id = Some(*oid);
                schema_expr.function = Some(ast::FunctionId(*function));
                schema_expr.result = Some(value.ty);
            }
            (Kind::Field(_), Expr::FunctionCall { schema_expr, .. }) => {
                schema_expr.field_notation = true;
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

    // A function can have the name of a type without being its cast
    // function. Check the selected procedure in the same catalog.
    fn cast_function(
        &self,
        name: &str,
        oid: u32,
        source: DialectType,
        result: DialectType,
    ) -> bool {
        let target = i64::from(result.id.0);
        self.catalog.pg_type_oid(name) == Some(target)
            && self
                .catalog
                .pg_cast(i64::from(source.id.0), target)
                .is_some_and(|row| row.method == resolve::CastMethod::Function(i64::from(oid)))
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
                    ast::ParameterKind::Declared(t) => t.id.0,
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
            Expr::Unary(ast::UnaryOperator::TruthTest { value, negated }, e) => self.node(
                Kind::BooleanTest {
                    value: *value,
                    negated: *negated,
                },
                16,
                vec![self.boolean(self.typed(e)?)?],
            ),
            Expr::Unary(ast::UnaryOperator::Not, e) => {
                self.construct("not", 16, vec![self.boolean_argument(e, "NOT")?])
            }
            Expr::Unary(op, e) => self.operator(
                &[crate::execution::prefix_operator_name(op).unwrap().into()],
                vec![self.typed(e)?],
                None,
            ),
            Expr::Binary(l, op @ (Op::And | Op::Or), r) => self.logical(l, *op, r),
            Expr::Binary(l, op @ (Op::Is | Op::IsNot), r) => {
                let negated = matches!(op, Op::Is);
                // transformAExprDistinct turns a bare NULL into a null test.
                // IS NOT DISTINCT FROM otherwise negates the equality test.
                let value = match (&mut **l, &mut **r) {
                    (Expr::Literal(Literal::Null), e) | (e, Expr::Literal(Literal::Null)) => {
                        return self.null_test(e, !negated);
                    }
                    _ => self.distinct(l, r)?,
                };
                if negated {
                    self.construct("not", 16, vec![value])
                } else {
                    Ok(value)
                }
            }
            Expr::Binary(l, op, r) => self.binary(l, op, r),
            Expr::MergedColumn(items) => self.merged_column(items),
            Expr::NotNull(e) if matches!(**e, Expr::RowId { .. }) => {
                self.construct("row present", 16, vec![])
            }
            Expr::IsNull(e) => self.null_test(e, false),
            Expr::NotNull(e) => self.null_test(e, true),
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => self.case(
                base.as_deref_mut(),
                when_then_pairs,
                else_expr.as_deref_mut(),
            ),
            Expr::FunctionCall {
                name,
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
                schema_expr,
            } => self.call_expr(
                name.as_str(),
                args,
                schema_expr,
                Modifiers {
                    tail: Some(filter_over),
                    distinct: distinctness.is_some(),
                    order: order_by,
                    within: within_group,
                    ..Default::default()
                },
            ),
            Expr::FunctionCallStar {
                name,
                filter_over,
                schema_expr,
            } => self.call_expr(
                name.as_str(),
                &mut [],
                schema_expr,
                Modifiers {
                    tail: Some(filter_over),
                    star: true,
                    ..Default::default()
                },
            ),
            Expr::Array { elements } => self.array(elements, None),
            Expr::Subscript { base, index } => {
                self.subscript(self.typed(base)?, std::iter::once(index.as_mut()), false, 1)
            }
            Expr::Between {
                lhs,
                not,
                start,
                end,
            } => self.between(lhs, start, end, *not),
            Expr::InList { lhs, not, rhs } => self.in_list(self.typed(lhs)?, self.list(rhs)?, *not),
            Expr::SubqueryResult {
                subquery_id,
                lhs,
                not_in,
                query_type,
            } => self.subquery_result(*subquery_id, lhs.as_deref_mut(), *not_in, query_type),
            Expr::Like {
                lhs,
                rhs,
                not,
                op,
                escape,
            } => self.like(lhs, rhs, *not, *op, escape.as_deref_mut()),
            // RAISE has no result. Its enclosing CASE determines the
            // result type, just as for an untyped NULL arm.
            Expr::Raise(_, _) => self.constant(&Literal::Null),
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

    fn logical(&self, l: &mut Expr, op: Op, r: &mut Expr) -> Result<TypedExpr> {
        let (kind, name) = if op == Op::And {
            ("and", "AND")
        } else {
            ("or", "OR")
        };
        self.construct(
            kind,
            16,
            vec![
                self.boolean_argument(l, name)?,
                self.boolean_argument(r, name)?,
            ],
        )
    }

    fn null_test(&self, e: &mut Expr, negated: bool) -> Result<TypedExpr> {
        let test = if negated { "is not null" } else { "is null" };
        self.construct(test, 16, vec![self.typed(e)?])
    }

    fn distinct(&self, l: &mut Expr, r: &mut Expr) -> Result<TypedExpr> {
        let l = self.typed(l)?;
        let r = self.typed(r)?;
        if l.kind == Kind::Row && r.kind == Kind::Row {
            if l.children.len() != r.children.len() {
                return Err(reject("42601", "distinct row width"));
            }
            let mut comparisons = vec![];
            for (a, b) in Arc::unwrap_or_clone(l.0)
                .children
                .into_iter()
                .zip(Arc::unwrap_or_clone(r.0).children)
            {
                let cmp = self.op("=", a, b)?;
                if cmp.oid() != 16 {
                    return Err(reject("42804", "distinct comparison"));
                }
                comparisons.push(cmp)
            }
            return self.construct("distinct", 16, comparisons);
        }
        let op = self.op("=", l, r)?;
        if op.oid() != 16 {
            return Err(reject("42804", "distinct comparison"));
        }
        self.construct("distinct", 16, vec![op])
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
        self.binary_operands(&[symbol.into()], l, r)
    }

    fn binary_operands(&self, names: &[String], l: &mut Expr, r: &mut Expr) -> Result<TypedExpr> {
        // A row comparison checks the width and types of the query
        // before resolving the expressions of the row.
        if matches!(l, Expr::Parenthesized(items) if items.len() > 1)
            && matches!(r, Expr::Subquery(_) | Expr::SubqueryResult { .. })
        {
            if let Some(bind) = self.bind_operand {
                bind(r)?;
            }
            let Expr::SubqueryResult { subquery_id, .. } = r else {
                return Err(Unsupported::Node("unbound subquery").into());
            };
            return self.compare_query(names, l, self.subquery(*subquery_id)?, None);
        }
        self.operator(names, vec![self.typed(l)?, self.typed(r)?], None)
    }

    fn merged_column(&self, items: &mut [Box<Expr>]) -> Result<TypedExpr> {
        let mut columns = self.list(items)?.into_iter();
        let mut merged = columns.next().expect("merged column has sources");
        for next in columns {
            self.op("=", merged.clone(), next.clone())?;
            let join = match next.kind {
                Kind::Column { relation, .. } => self
                    .bound
                    .borrow()
                    .joins
                    .get(&relation)
                    .copied()
                    .unwrap_or(ast::JoinType::INNER),
                _ => ast::JoinType::INNER,
            };
            merged = self.join_column(merged, next, join)?;
        }
        Ok(merged)
    }

    fn call_expr(
        &self,
        name: &str,
        args: &mut [Box<Expr>],
        schema_expr: &ast::CallBinding,
        mods: Modifiers<'_>,
    ) -> Result<TypedExpr> {
        if let Some(result) = schema_expr.result {
            return Ok(self
                .construct("bound call", i64::from(result.id.0), self.list(args)?)?
                .with_modifier(result.modifier.0));
        }
        if schema_expr.field_notation {
            return self.field_access(&mut args[0], name);
        }
        if let Some(op) = &schema_expr.operator {
            return self.operator(&[op.to_string()], self.list(args)?, None);
        }
        if schema_expr.catalog_qualified && schema_expr.syntax.is_none() {
            return self.function_call(&["pg_catalog".into(), name.into()], self.list(args)?, mods);
        }
        self.call(name, args, schema_expr.syntax.as_deref(), mods)
    }

    fn subquery_result(
        &self,
        subquery_id: ast::TableInternalId,
        lhs: Option<&mut Expr>,
        not_in: bool,
        query_type: &ast::SubqueryType,
    ) -> Result<TypedExpr> {
        let query = self.subquery(subquery_id)?;
        if let Some(lhs) = lhs {
            let value = self.compare_query(&["=".into()], lhs, query, Some(Quantifier::Any))?;
            if not_in {
                self.construct("not", 16, vec![value])
            } else {
                Ok(value)
            }
        } else if matches!(query_type, ast::SubqueryType::Exists { .. }) {
            self.construct("exists", 16, vec![query.into_node(self, RECORDOID)?])
        } else {
            self.scalar_query(query, false)
        }
    }

    fn like(
        &self,
        lhs: &mut Expr,
        rhs: &mut Expr,
        not: bool,
        op: ast::LikeOperator,
        escape: Option<&mut Expr>,
    ) -> Result<TypedExpr> {
        let left = self.typed(lhs)?;
        let mut right = self.typed(rhs)?;
        let escaped = escape.is_some();
        if let Some(e) = escape {
            right = self.function_call(
                &["pg_catalog".into(), "like_escape".into()],
                vec![right, self.typed(e)?],
                Modifiers::default(),
            )?
        }
        let name = match (op, not) {
            (ast::LikeOperator::Like, true) => "!~~",
            (ast::LikeOperator::Like, false) => "~~",
            (ast::LikeOperator::Regexp, true) => "!~",
            (ast::LikeOperator::Regexp, false) => "~",
            _ => return Err(Unsupported::Node("like").into()),
        };
        let operator = self.op(name, left, right)?;
        let [value, pattern] = operator.children.as_slice() else {
            unreachable!("a pattern operator has two arguments")
        };
        value.bind_argument(lhs);
        // With ESCAPE, the second operand is the result of like_escape.
        // A cast of that result does not apply to the written pattern.
        if !escaped {
            pattern.bind_argument(rhs);
        }
        Ok(operator)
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
            Literal::Keyword(word)
                if turso_pg_parser::role_keyword::RoleKeyword::from_word(word).is_some() =>
            {
                19
            }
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

    fn field_access(&self, value: &mut Expr, name: &str) -> Result<TypedExpr> {
        let row = self.typed(value)?;
        if let Some(field) = self.project(&row, name)? {
            return Ok(field);
        }
        let code =
            if row.oid() == RECORDOID || self.type_row(row.oid())?.kind == TypeKind::Composite {
                "42703"
            } else {
                "42809"
            };
        self.function_call(&[name.to_owned()], vec![row], Modifiers::default())
            .map_err(|err| match err {
                Error::Rejected(e) if matches!(e.sqlstate(), "42883" | "42725") => {
                    reject(code, "field selection")
                }
                other => other,
            })
    }

    fn call(
        &self,
        name: &str,
        args: &mut [Box<Expr>],
        syntax: Option<&Syntax>,
        mut mods: Modifiers<'_>,
    ) -> Result<TypedExpr> {
        match syntax {
            Some(Syntax::Function { name, variadic }) => {
                mods.variadic = *variadic;
                self.function_call(name, self.list(args)?, mods)
            }
            Some(Syntax::ScalarArray(name, quantifier)) => {
                self.operator(name, self.list(args)?, Some(*quantifier))
            }
            Some(Syntax::Subscripts { slice, dimensions }) => self.subscript(
                self.typed(&mut args[0])?,
                args[1..].iter_mut().map(Box::as_mut),
                *slice,
                *dimensions,
            ),
            None => match name {
                "record" => self.node(
                    Kind::Row,
                    RECORDOID,
                    args.chunks_exact_mut(2)
                        .map(|pair| self.typed(&mut pair[1]))
                        .collect::<Result<_>>()?,
                ),
                "array" => self.array(args, None),
                "coalesce"
                    if matches!(args, [_, fallback] if matches!(
                        &**fallback, Expr::FunctionCall { name, args, schema_expr, .. }
                            if schema_expr.lowered && name.as_str() == "array" && args.is_empty()
                    )) =>
                {
                    // ARRAY(SELECT ...) uses an empty array when array_agg
                    // returns NULL. Its element type is the aggregate's.
                    let value = self.typed(&mut args[0])?;
                    // ARRAY_SUBLINK inherits the target's modifier, which
                    // the generated array_agg call does not return.
                    let [element] = value.children.as_slice() else {
                        unreachable!("ARRAY subquery has one target")
                    };
                    let modifier = element.ty.modifier.0;
                    let empty = self
                        .array_input(&mut args[1], Some((value.oid(), modifier)))?
                        .unwrap();
                    Ok(self
                        .construct("coalesce", value.oid(), vec![value, empty])?
                        .with_modifier(modifier))
                }
                "COALESCE" | "coalesce" | "__pg_least" | "__pg_greatest" => {
                    let items = self.list(args)?;
                    let (context, kind) = match name {
                        "__pg_least" => ("LEAST", "least"),
                        "__pg_greatest" => ("GREATEST", "greatest"),
                        _ => ("COALESCE", "coalesce"),
                    };
                    let common = self.common(&items, context)?;
                    let items = items
                        .into_iter()
                        .map(|v| self.convert_common(v, common, context))
                        .collect::<Result<Vec<_>>>()?;
                    if name == "COALESCE" && items.iter().any(TypedExpr::has_set) {
                        return Err(reject("0A000", "set in coalesce"));
                    }
                    self.construct(kind, common, items)
                }
                "NULLIF" => {
                    let op = self.operator(&["=".into()], self.list(args)?, None)?;
                    if op.oid() != 16 {
                        return Err(reject("42804", "NULLIF comparison"));
                    }
                    let first = op.children[0].ty;
                    let coll = op.input_collation;
                    let mut result = self.construct("nullif", i64::from(first.id.0), vec![op])?;
                    result.ty = first;
                    if result.collation != 0 {
                        result.collation = coll;
                    }
                    Ok(result)
                }
                _ => self.function_call(
                    &name.split('.').map(String::from).collect::<Vec<_>>(),
                    self.list(args)?,
                    mods,
                ),
            },
        }
    }
    fn case(
        &self,
        base: Option<&mut Expr>,
        pairs: &mut [(Box<Expr>, Box<Expr>)],
        otherwise: Option<&mut Expr>,
    ) -> Result<TypedExpr> {
        let base = base.map(|e| self.output(self.typed(e)?)).transpose()?;
        let mut conditions = vec![];
        let mut results = vec![];
        for (when, then) in pairs {
            let mut w = self.typed(when)?;
            if let Some(x) = &base {
                let mut test = self.node(Kind::CaseTest, x.oid(), vec![])?;
                test.ty = x.ty;
                test.collation = x.collation;
                w = self.op("=", test, w)?
            }
            conditions.push(self.boolean(w)?);
            results.push(self.typed(then)?);
        }
        // ELSE is the first input for select_common_type.
        results.insert(
            0,
            match otherwise {
                Some(e) => self.typed(e)?,
                None => self.constant(&Literal::Null)?,
            },
        );
        let oid = self.common(&results, "CASE")?;
        let values = self.convert_list(results, ty(oid), Coercion::Implicit)?;
        conditions.extend(base);
        let mut e = self.construct("case", oid, values)?;
        if e.has_set() || conditions.iter().any(TypedExpr::has_set) {
            return Err(reject("0A000", "set in CASE"));
        }
        e.argument_types
            .extend(conditions.iter().map(|c| c.ty.id.0));
        e.invalid_collation |= conditions.iter().any(|e| e.invalid_collation);
        e.children.append(&mut conditions);
        e.arity = e.children.len();
        Ok(e)
    }
    fn between(
        &self,
        lhs: &mut Expr,
        start: &mut Expr,
        end: &mut Expr,
        not: bool,
    ) -> Result<TypedExpr> {
        let (a, b) = if not { ("<", ">") } else { (">=", "<=") };
        let mut other = lhs.clone();
        let left = self.binary_operands(&[a.into()], lhs, start)?;
        let left = self.boolean(left)?;
        let right = self.binary_operands(&[b.into()], &mut other, end)?;
        self.construct("between", 16, vec![left, self.boolean(right)?])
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

    fn subscript<'a>(
        &self,
        base: TypedExpr,
        indices: impl IntoIterator<Item = &'a mut Expr>,
        slice: bool,
        dimensions: usize,
    ) -> Result<TypedExpr> {
        let oid = self.base(base.oid())?;
        let row = self.type_row(oid)?;
        let result = match row.subscript {
            Subscript::None => return Err(reject("42804", "subscript handler")),
            Subscript::Jsonb if slice => return Err(reject("42804", "jsonb slice")),
            Subscript::Jsonb => oid,
            Subscript::Raw(elem) => {
                if slice {
                    oid
                } else {
                    elem
                }
            }
            Subscript::Array if slice => {
                if matches!(oid, INT2VECTOROID | OIDVECTOROID) {
                    self.array_type(row.array_element)?
                } else {
                    oid
                }
            }
            Subscript::Array => row.array_element,
        };
        let modifier = base.ty.modifier;
        let mut children = vec![base];
        for idx in indices {
            let e = self.typed(idx)?;
            let target = if row.subscript == Subscript::Jsonb {
                if e.oid() == UNKNOWNOID {
                    25
                } else {
                    let int = resolve::can_coerce_type(
                        self.catalog,
                        &[e.oid()],
                        &[23],
                        Coercion::Implicit,
                    )?;
                    let text = resolve::can_coerce_type(
                        self.catalog,
                        &[e.oid()],
                        &[25],
                        Coercion::Implicit,
                    )?;
                    if int == text {
                        return Err(reject("42804", "jsonb subscript"));
                    }
                    if int {
                        23
                    } else {
                        25
                    }
                }
            } else {
                23
            };
            children.push(self.convert(e, ty(target), Coercion::Assignment)?);
        }
        if dimensions > 6 && row.subscript != Subscript::Jsonb {
            return Err(reject("54000", "array dimensions"));
        }
        Ok(self
            .node(Kind::Subscript, result, children)?
            .with_modifier(modifier.0))
    }
    fn in_list(
        &self,
        mut left: TypedExpr,
        mut right: Vec<TypedExpr>,
        not: bool,
    ) -> Result<TypedExpr> {
        let op = if not { "<>" } else { "=" };
        let ids = std::iter::once(left.oid())
            .chain(
                right
                    .iter()
                    .filter(|e| !e.references_level(0))
                    .map(TypedExpr::oid),
            )
            .collect::<Vec<_>>();
        let mut children = vec![];
        if ids.len() > 2 {
            if let Some(common) = resolve::generic::common_oid(self.catalog, &ids)? {
                let array = self.type_row(common)?.array_type;
                if array != 0
                    && common != RECORDOID
                    && resolve::can_coerce_type(
                        self.catalog,
                        &ids,
                        &vec![common; ids.len()],
                        Coercion::Implicit,
                    )?
                {
                    // Only an array comparison changes the order of the list.
                    let (vars, others) = right.into_iter().partition(|e| e.references_level(0));
                    right = vars;
                    let items = self.convert_list(others, ty(common), Coercion::Implicit)?;
                    let comparison = self.operator(
                        &[op.into()],
                        vec![left.clone(), self.node(Kind::Array, array, items)?],
                        Some(if not {
                            Quantifier::All
                        } else {
                            Quantifier::Any
                        }),
                    )?;
                    // transformAExprIn copies the left operand after make_scalar_array_op
                    // has assigned the type of an unknown parameter in place.
                    if left.oid() == UNKNOWNOID && matches!(left.kind, Kind::Parameter(_)) {
                        left = comparison.children[0].clone();
                    }
                    children.push(comparison);
                }
            }
        }
        for r in right {
            children.push(self.boolean(self.op(op, left.clone(), r)?)?)
        }
        // transformAExprIn returns a single comparison directly. It builds
        // a boolean expression only when more comparisons remain.
        if children.len() == 1 {
            return Ok(children.pop().unwrap());
        }
        self.construct(if not { "and" } else { "or" }, 16, children)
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
    fn function_cast(
        &self,
        name: &ast::Name,
        input: Box<Expr>,
        function: Option<ast::FunctionId>,
    ) -> Expr {
        let source = input.dialect_type().expect("typed cast operand");
        let mut binding = self.cast_binding(source);
        if function.is_some() {
            binding.function = function;
        }
        Expr::Cast {
            binding: Some(binding),
            expr: input,
            type_name: Some(ast::Type {
                name: name.as_str().to_owned(),
                size: None,
                array_dimensions: 0,
            }),
        }
    }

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
        if let Expr::Resolved { expr, .. } = arg {
            if let (Kind::Parameter(_), Expr::Parameter(p)) = (&self.kind, &**expr) {
                *arg = Expr::Parameter(ast::Parameter::declared(p.index, self.ty));
                return;
            }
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
