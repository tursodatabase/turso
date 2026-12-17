// PostgreSQL 18.6 parse_func.c and parse_oper.c. See licenses/postgres-license.md.
use super::*;
use resolve::{
    candidates::FuncCandidate,
    function::{self, FuncDetailCode},
    FunctionName,
};

#[derive(Default)]
pub(super) struct Modifiers<'a> {
    pub tail: Option<&'a mut ast::FunctionTail>,
    pub star: bool,
    pub distinct: bool,
    pub order: &'a mut [ast::SortedColumn],
    pub within: &'a mut [ast::SortedColumn],
    pub variadic: bool,
}

impl Typer<'_> {
    pub(super) fn function_call(
        &self,
        names: &[String],
        args: Vec<TypedExpr>,
        mut mods: Modifiers<'_>,
    ) -> Result<TypedExpr> {
        let tail = mods.tail.take();
        let (over, filter) = match tail {
            Some(t) => (t.over_clause.as_deref_mut(), t.filter_clause.as_deref_mut()),
            None => (None, None),
        };
        let mut args = args;
        let direct = args.len();
        // transformFuncCall analyzes WITHIN GROUP in ORDER BY context.
        // Placement checks for the outer call follow overload resolution.
        if !mods.within.is_empty() {
            let mut order = self.clone();
            order.expr_context = ExprContext::Ordinary;
            for item in mods.within.iter_mut() {
                args.push(order.typed(&mut item.expr)?)
            }
        }
        // ParseFuncOrColumn sees the filter after the ordered arguments.
        // An ordinary aggregate's ORDER BY is not an argument.
        let filter = filter.map(|f| self.predicate(f)).transpose()?;
        if args.len() > 100 {
            return Err(reject("54023", "argument count"));
        }
        let (name, namespaces) = self.lookup(names)?;
        let actual = args.iter().map(TypedExpr::oid).collect::<Vec<_>>();
        let function = FunctionName {
            name,
            namespaces: &namespaces,
        };
        let candidates = resolve::candidates::funcname_get_candidates(
            self.catalog,
            function,
            actual.len(),
            &[],
            mods.variadic,
        )?;
        let cast_type = if actual.len() == 1 {
            let target = if names.len() == 1 {
                self.catalog.pg_type_oid(name)
            } else {
                self.catalog
                    .qualified_type(namespaces[0], name)
                    .map(i64::from)
            };
            target.filter(|&oid| {
                self.catalog
                    .pg_type(oid)
                    .is_some_and(|t| t.kind != TypeKind::Composite)
            })
        } else {
            None
        };
        let literal = matches!(args.first().map(|a| &a.kind), Some(Kind::Constant(_)));
        let detail = function::choose_candidate(
            self.catalog,
            function,
            &actual,
            candidates,
            cast_type,
            literal,
        )?;
        let aggregate = detail.code == FuncDetailCode::Aggregate;
        let window = over.is_some();
        let oid = detail.funcid as u32;
        let mut hypothetical = false;
        match detail.code {
            FuncDetailCode::NotFound => {
                if names.len() == 1
                    && args.len() == 1
                    && (args[0].oid() == RECORDOID
                        || self.type_row(args[0].oid())?.kind == TypeKind::Composite)
                {
                    if let Some(field) = self.project(&args[0], name)? {
                        return Ok(field);
                    }
                }
                return Err(Error::Rejected(resolve::error::function_does_not_exist(
                    &function::func_signature_string(self.catalog, &names.join("."), &actual),
                )));
            }
            FuncDetailCode::Multiple => {
                return Err(Error::Rejected(resolve::error::function_is_not_unique(
                    &function::func_signature_string(self.catalog, &names.join("."), &actual),
                )))
            }
            FuncDetailCode::Procedure => return Err(reject("42809", "procedure in expression")),
            FuncDetailCode::Coercion | FuncDetailCode::Normal => {
                if mods.distinct
                    || !mods.order.is_empty()
                    || !mods.within.is_empty()
                    || filter.is_some()
                    || window
                    || mods.star
                {
                    let modifier = if !mods.within.is_empty() {
                        "WITHIN GROUP"
                    } else if mods.distinct {
                        "DISTINCT"
                    } else if filter.is_some() {
                        "FILTER"
                    } else if window {
                        return Err(reject(
                            "42809",
                            format!("{name}() may not be used as a window function"),
                        ));
                    } else if mods.star {
                        "*"
                    } else {
                        "ORDER BY"
                    };
                    return Err(reject(
                        "42809",
                        format!("{modifier} may not be used with non-aggregate {name}()"),
                    ));
                }
                if detail.code == FuncDetailCode::Coercion {
                    let input = args.remove(0);
                    // The outer call has no function of its own. Preserve
                    // the coercion even when convert would return the inner
                    // call with its pg_proc OID unchanged.
                    if input.oid() == detail.rettype {
                        let modifier = input.ty.modifier.0;
                        return Ok(self
                            .node(
                                Kind::Coerce(resolve::ArgCoercion::Relabel),
                                detail.rettype,
                                vec![input],
                            )?
                            .with_modifier(modifier));
                    }
                    return self.convert(input, ty(detail.rettype), Coercion::Explicit);
                }
            }
            FuncDetailCode::WindowFunc => {
                if !window {
                    return Err(reject(
                        "42809",
                        format!("window function {name} requires an OVER clause"),
                    ));
                }
                if !mods.within.is_empty() {
                    return Err(reject("42809", "window call"));
                }
                if filter.is_some() {
                    return Err(reject("0A000", "window filter"));
                }
            }
            FuncDetailCode::Aggregate => {
                if let Some((kind, count)) = self.catalog.aggregate(oid) {
                    if (kind == 'n') != mods.within.is_empty() {
                        return Err(reject("42809", "ordered aggregate"));
                    }
                    if kind != 'n' && window {
                        return Err(reject("0A000", "ordered aggregate as window"));
                    }
                    hypothetical = kind == 'h';
                    if kind != 'n' {
                        // parse_func.c counts a shared variadic argument once
                        // in pg_aggregate, but once per input in the call.
                        let declared = args.len() - detail.nvargs.saturating_sub(1);
                        let matches = if detail.nvargs == 0 || count < declared {
                            count == direct
                        } else if kind == 'h' {
                            detail.nvargs == 2 * mods.within.len()
                        } else {
                            detail.nvargs > mods.within.len()
                        };
                        if !matches {
                            return Err(reject("42883", "direct arguments"));
                        }
                    }
                }
                if args.is_empty() && !mods.star {
                    return Err(reject("42809", "aggregate star"));
                }
            }
        }
        let (targets, result) = self.signature(&actual, &detail.true_typeids, detail.rettype)?;
        let mut children = self.arguments(args, &targets)?;
        if hypothetical {
            self.hypothetical_arguments(&mut children, &detail.true_typeids, direct)?;
        }
        if mods.variadic
            && children
                .last()
                .is_none_or(|arg| get_element_type(self.catalog, arg.oid()) == 0)
        {
            return Err(reject("42804", "VARIADIC argument"));
        }
        if window && (mods.distinct || !mods.order.is_empty()) {
            return Err(reject("0A000", "window decoration"));
        }
        let mut order = Vec::new();
        for (index, item) in (direct..).zip(mods.within.iter()) {
            order.push(self.aggregate_key(index, item, &children[index])?);
        }
        if mods.distinct || !mods.order.is_empty() {
            self.aggregate_order(&mut children, &actual, &mut mods, &mut order)?;
        }
        if let Some(f) = filter {
            children.push(f)
        }
        if aggregate || window {
            if children.iter().any(TypedExpr::has_set) {
                return Err(reject("0A000", "set in aggregate or window"));
            }
            if children.iter().any(TypedExpr::has_window) {
                return Err(reject(
                    if window { "42P20" } else { "42803" },
                    "nested window",
                ));
            }
        }
        let direct = if mods.within.is_empty() { 0 } else { direct };
        let aggregate_level = if aggregate && !window {
            Self::aggregate_level(&children, direct)?
        } else {
            0
        };
        let set = self.catalog.returns_set(oid);
        // Check placement at the call. An enclosing operator can fail
        // resolution and hide the error that PostgreSQL reports first.
        if window && self.expr_context != ExprContext::Ordinary {
            return Err(reject(
                "42P20",
                "window function is not allowed in this clause",
            ));
        }
        if aggregate
            && !window
            && aggregate_level == 0
            && !matches!(
                self.expr_context,
                ExprContext::Ordinary | ExprContext::WindowDefinition | ExprContext::Having
            )
        {
            return Err(reject(
                "42803",
                format!("misuse of aggregate function {name}()"),
            ));
        }
        if set
            && matches!(
                self.expr_context,
                ExprContext::Scalar | ExprContext::Having | ExprContext::Values
            )
        {
            return Err(reject(
                "0A000",
                "set-returning function is not allowed in this clause",
            ));
        }
        let window = if let Some(spec) = over {
            let ast::Over::Window(w) = spec else {
                return Err(reject("42704", "window lookup"));
            };
            if w.base.is_some() {
                return Err(reject("42704", "window lookup"));
            }
            if !self.defer_windows {
                children.extend(self.window(w)?);
            }
            // transformWindowFuncCall compares the definitions as written.
            // ORDER BY can refer to this target before we type the keys.
            let bound = self.bound.borrow();
            let mut windows = bound.windows.borrow_mut();
            Some(
                windows
                    .iter()
                    .position(|seen| seen == w)
                    .unwrap_or_else(|| {
                        windows.push(w.clone());
                        windows.len() - 1
                    }),
            )
        } else {
            None
        };
        let kind = Kind::Function {
            oid,
            aggregate,
            distinct: mods.distinct,
            order: order.into_boxed_slice(),
            aggregate_level,
            window,
            set,
            variadic: detail.nvargs,
            direct,
        };
        // A sort key can have resolved an unknown argument to text.
        let argument_types = children[..targets.len()]
            .iter()
            .map(|c| c.ty.id.0)
            .collect();
        self.node_with_signature(kind, result, children, argument_types)
    }

    fn hypothetical_arguments(
        &self,
        args: &mut [TypedExpr],
        declared: &[i64],
        direct: usize,
    ) -> Result<()> {
        // unify_hypothetical_args prefers the ordering column. Coerce
        // both arguments of each pair before checking the next pair.
        let (values, keys) = args.split_at_mut(direct);
        let extra = direct - keys.len();
        for (i, (arg, key)) in values[extra..].iter_mut().zip(keys).enumerate() {
            if declared[extra + i] != ANYOID {
                continue;
            }
            let common = self.common_types(&[key.oid(), arg.oid()], "WITHIN GROUP")?;
            for input in [arg, key] {
                if input.oid() == common {
                    continue;
                }
                // PostgreSQL calls coerce_type directly. If the types share
                // a category but lack a cast, it reports an internal error.
                *input = self
                    .convert(input.clone(), ty(common), Coercion::Implicit)
                    .map_err(|e| match e {
                        Error::Rejected(ref r) if r.sqlstate() == "42846" => {
                            reject("XX000", "no conversion for hypothetical argument")
                        }
                        _ => e,
                    })?;
            }
        }
        Ok(())
    }

    fn aggregate_order(
        &self,
        children: &mut Vec<TypedExpr>,
        actual: &[i64],
        mods: &mut Modifiers<'_>,
        order: &mut Vec<AggregateSortKey>,
    ) -> Result<()> {
        // findTargetlistEntrySQL99 compares the entire sort expression with
        // each argument before the call's implicit cast. A written cast stays.
        for key in mods.order.iter_mut() {
            let expr = self.typed(&mut key.expr)?;
            let index = children.iter().zip(actual).position(|(arg, &source)| {
                if arg.oid() != source && matches!(arg.kind, Kind::Coerce(_)) {
                    arg.children[0] == expr
                } else {
                    *arg == expr
                }
            });
            let index = index.unwrap_or_else(|| {
                children.push(expr);
                children.len() - 1
            });
            let value = &mut children[index];
            // addTargetToSortList resolves unknowns on the matched entry.
            if value.oid() == UNKNOWNOID {
                *value = self.output(value.clone())?;
            }
            let key = self.aggregate_key(index, key, value)?;
            if !order.iter().any(|k| k.child == index) {
                order.push(key);
            }
        }
        if mods.distinct {
            // transformDistinctClause runs after every ORDER BY key has
            // a sort operator. Extra keys are not aggregate arguments.
            if children.len() > actual.len() {
                return Err(reject("42P10", "distinct aggregate order"));
            }
            for value in children {
                if value.oid() == UNKNOWNOID {
                    *value = self.output(value.clone())?;
                }
                self.require_comparison(value, true)?;
            }
        }
        Ok(())
    }

    fn aggregate_key(
        &self,
        child: usize,
        key: &ast::SortedColumn,
        value: &TypedExpr,
    ) -> Result<AggregateSortKey> {
        self.require_comparison(value, true)?;
        let direction = key.order.unwrap_or(ast::SortOrder::Asc);
        let nulls = key.nulls.unwrap_or_else(|| {
            turso_pg_parser::translator::PostgreSQLTranslator::postgres_default_nulls_order(
                direction,
            )
        });
        Ok(AggregateSortKey {
            child,
            direction,
            nulls,
        })
    }

    // parse_agg.c check_agg_arguments. Local references in a subquery
    // do not contribute to the level of the enclosing aggregate.
    pub(super) fn aggregate_level(children: &[TypedExpr], direct: usize) -> Result<usize> {
        let (direct, inputs) = children.split_at(direct);
        let mut vars = usize::MAX;
        let mut aggs = usize::MAX;
        Self::input_levels(inputs, 0, &mut vars, &mut aggs);
        let level = match vars.min(aggs) {
            usize::MAX => 0,
            n => n,
        };
        if aggs == level {
            return Err(reject("42803", "nested aggregate"));
        }
        // Direct arguments are evaluated once per group. They cannot
        // refer to a lower query level or depend on a peer aggregate.
        if !direct.is_empty() {
            vars = usize::MAX;
            aggs = usize::MAX;
            Self::input_levels(direct, 0, &mut vars, &mut aggs);
            if vars < level || aggs <= level {
                return Err(reject("42803", "direct aggregate arguments"));
            }
        }
        Ok(level)
    }

    fn input_levels(items: &[TypedExpr], sublevels: usize, vars: &mut usize, aggs: &mut usize) {
        for e in items {
            match e.kind {
                Kind::Column { depth, .. } if depth >= sublevels => {
                    *vars = (*vars).min(depth - sublevels);
                }
                Kind::Function {
                    aggregate: true,
                    window: None,
                    aggregate_level,
                    ..
                } if aggregate_level >= sublevels => {
                    *aggs = (*aggs).min(aggregate_level - sublevels);
                }
                _ => {}
            }
            let inner = sublevels + usize::from(matches!(e.kind, Kind::Subquery { .. }));
            Self::input_levels(&e.children, inner, vars, aggs);
        }
    }

    pub(super) fn project(&self, row: &TypedExpr, name: &str) -> Result<Option<TypedExpr>> {
        let Some(columns) = self.row_columns(row) else {
            return Ok(None);
        };
        columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name == name)
            .map(|(index, column)| self.field(row, index, column))
            .transpose()
    }

    pub(super) fn row_columns(&self, row: &TypedExpr) -> Option<Vec<Column>> {
        if row.kind == Kind::Row && row.oid() == RECORDOID {
            return Some(
                row.children
                    .iter()
                    .enumerate()
                    .map(|(i, e)| Column {
                        name: format!("f{}", i + 1),
                        ty: e.ty,
                        collation: e.collation,
                    })
                    .collect(),
            );
        }
        if let Kind::Column {
            depth: _,
            relation,
            column,
        } = row.kind
        {
            let table = &self.bound.borrow().tables[&relation].1;
            if column == usize::MAX {
                return Some(table.columns.clone());
            }
            if row.oid() == RECORDOID {
                return table.record_fields.get(&column).cloned();
            }
        }
        self.relations
            .iter()
            .find(|r| r.row_type == row.ty.id.0)
            .map(|r| r.columns.clone())
    }

    pub(super) fn field(
        &self,
        row: &TypedExpr,
        index: usize,
        column: &Column,
    ) -> Result<TypedExpr> {
        let mut e = self.node(
            Kind::Field(index),
            i64::from(column.ty.id.0),
            vec![row.clone()],
        )?;
        e.ty = column.ty;
        e.collation = column.collation;
        Ok(e)
    }

    pub(super) fn op(&self, name: &str, left: TypedExpr, right: TypedExpr) -> Result<TypedExpr> {
        self.operator(&[name.into()], vec![left, right], None)
    }
    /// binary_oper_exact, oper_select_candidate, make_op and make_scalar_array_op.
    pub(super) fn operator(
        &self,
        names: &[String],
        args: Vec<TypedExpr>,
        quantifier: Option<Quantifier>,
    ) -> Result<TypedExpr> {
        if let [l, r] = args.as_slice() {
            if matches!(l.kind, Kind::Row) && matches!(r.kind, Kind::Row) && quantifier.is_none() {
                return self.row_compare(names, l.children.clone(), r.children.clone());
            }
        }
        let mut actual = args.iter().map(TypedExpr::oid).collect::<Vec<_>>();
        if quantifier.is_some() && actual[1] != UNKNOWNOID {
            actual[1] = get_element_type(self.catalog, self.base(actual[1])?);
            if actual[1] == 0 {
                return Err(reject("42809", "ANY or ALL array"));
            }
        }
        let (row, declared) = self.operator_candidate(names, &actual)?;
        let (mut targets, result) = self.signature(&actual, &declared, i64::from(row.result))?;
        if quantifier.is_some() {
            if result != 16 {
                return Err(reject("42809", "non-boolean ANY or ALL"));
            }
            targets[1] = if is_polymorphic_type(declared[1]) && args[1].oid() != UNKNOWNOID {
                args[1].oid()
            } else {
                self.array_type(targets[1])?
            };
        }
        let args = self.arguments(args, &targets)?;
        self.node_with_signature(
            Kind::Operator {
                quantifier,
                oid: row.oid,
                function: row.function,
            },
            result,
            args,
            targets.into_iter().map(|t| t as u32).collect(),
        )
    }

    pub(super) fn operator_candidate(
        &self,
        names: &[String],
        actual: &[i64],
    ) -> Result<(crate::catalog::OperatorRow, Vec<i64>)> {
        let (name, path) = self.lookup(names)?;
        let rows = self.catalog.operators(name);
        let mut candidates: Vec<FuncCandidate> = vec![];
        for (pathpos, &ns) in path.iter().enumerate() {
            for row in &rows {
                if row.namespace != ns || row.left.is_some() != (actual.len() == 2) {
                    continue;
                }
                let types = row
                    .left
                    .into_iter()
                    .chain([row.right])
                    .map(i64::from)
                    .collect::<Vec<_>>();
                if !candidates.iter().any(|c| c.args == types) {
                    candidates.push(FuncCandidate {
                        oid: i64::from(row.row.oid),
                        args: types,
                        pathpos,
                        nvargs: 0,
                    });
                }
            }
        }
        let mut exact = actual.to_vec();
        if actual.len() == 2 {
            if exact[0] == UNKNOWNOID {
                exact[0] = exact[1]
            }
            if exact[1] == UNKNOWNOID {
                exact[1] = exact[0]
            }
        }
        let mut best = candidates.iter().find(|c| c.args == exact).cloned();
        if best.is_none() && exact != actual {
            let base = self.base(exact[0])?;
            best = candidates.iter().find(|c| c.args == [base, base]).cloned();
        }
        let chosen = if let Some(c) = best {
            c
        } else {
            let mut matched = function::func_match_argtypes(self.catalog, actual, candidates)?;
            let signature = || {
                let format_type = |&oid: &i64| self.catalog.format_type_name(oid);
                match actual {
                    [arg] => format!("{name} {}", format_type(arg)),
                    [left, right] => {
                        format!("{} {name} {}", format_type(left), format_type(right))
                    }
                    _ => unreachable!("an operator takes one or two operands"),
                }
            };
            match matched.len() {
                0 => {
                    return Err(reject(
                        "42883",
                        format!("operator does not exist: {}", signature()),
                    ));
                }
                1 => matched.pop().unwrap(),
                _ => function::func_select_candidate(self.catalog, actual, matched)?.ok_or_else(
                    || reject("42725", format!("operator is not unique: {}", signature())),
                )?,
            }
        };
        let row = rows
            .iter()
            .find(|r| i64::from(r.row.oid) == chosen.oid)
            .unwrap()
            .row;
        if row.function == 0 {
            return Err(reject("42883", "operator shell"));
        }
        Ok((row, chosen.args))
    }

    pub(super) fn row_compare(
        &self,
        names: &[String],
        left: Vec<TypedExpr>,
        right: Vec<TypedExpr>,
    ) -> Result<TypedExpr> {
        if left.len() != right.len() {
            return Err(reject("42601", "row width"));
        }
        if left.is_empty() {
            return Err(reject("0A000", "empty row comparison"));
        }
        let mut ops = vec![];
        let mut strategies = u8::MAX;
        for (l, r) in left.into_iter().zip(right) {
            let op = self.operator(names, vec![l, r], None)?;
            if op.oid() != 16 || op.has_set() {
                return Err(reject("42804", "row comparison result"));
            }
            if let Kind::Operator { oid, .. } = op.kind {
                let mut bits = self.catalog.strategies(oid);
                if bits == 0 && self.catalog.strategies(self.catalog.negator(oid)) & (1 << 3) != 0 {
                    bits = 1
                }
                strategies &= bits
            }
            ops.push(op);
        }
        if ops.len() > 1 && strategies == 0 {
            return Err(reject("0A000", "row comparison strategy"));
        }
        self.construct("row comparison", 16, ops)
    }

    pub(super) fn signature(
        &self,
        actual: &[i64],
        declared: &[i64],
        result: i64,
    ) -> Result<(Vec<i64>, i64)> {
        let sig = resolve::generic::signature(self.catalog, actual, declared, Some(result))?
            .ok_or_else(|| reject("42804", "polymorphic arguments"))?;
        if declared.contains(&INTERNALOID) || result == INTERNALOID {
            return Err(reject("0A000", "internal type"));
        }
        Ok(sig)
    }
    fn arguments(&self, args: Vec<TypedExpr>, targets: &[i64]) -> Result<Vec<TypedExpr>> {
        assert_eq!(args.len(), targets.len());
        args.into_iter()
            .zip(targets)
            .map(|(arg, &oid)| self.convert(arg, ty(oid), Coercion::Implicit))
            .collect()
    }
    pub(super) fn lookup<'a>(&self, names: &'a [String]) -> Result<(&'a str, Vec<i64>)> {
        let (name, qualifiers) = names.split_last().expect("nonempty name");
        let path = match qualifiers {
            [] => self.catalog.search_path().to_vec(),
            [schema] => vec![self.namespace(schema)?],
            [database, schema] => {
                if self.catalog.database() != Some(database) {
                    return Err(reject("0A000", "cross-database reference"));
                }
                vec![self.namespace(schema)?]
            }
            _ => return Err(reject("42601", "improper qualified name")),
        };
        Ok((name, path))
    }
    pub(super) fn namespace(&self, name: &str) -> Result<i64> {
        self.catalog
            .namespace(name)
            .ok_or_else(|| reject("3F000", format!("schema \"{name}\" does not exist")))
    }
}
