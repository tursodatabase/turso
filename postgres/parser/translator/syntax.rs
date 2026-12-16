//! Written SQL forms that use the ordinary call argument walker.
use super::{
    ast, exact_name, extract_key_columns, function_call, type_name_integer_typmods,
    type_size_of_modifiers, ParseError, PostgreSQLTranslator,
};
use pg_query::protobuf::{self as pg, node::Node};

use ast::CallSyntax as Syntax;
impl PostgreSQLTranslator {
    pub(super) fn translate_indirection(
        &self,
        ind: &pg::AIndirection,
    ) -> Result<ast::Expr, ParseError> {
        let arg = ind
            .arg
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("AIndirection missing arg"))?;
        let mut base = self.translate_expr(arg)?;
        if matches!(arg.node, Some(Node::AIndirection(_))) {
            base = ast::Expr::Parenthesized(vec![Box::new(base)]);
        }
        super::check_array_subscripts(&ind.indirection)?;
        let mut parts = ind.indirection.iter().peekable();
        while let Some(step) = parts.peek() {
            if matches!(step.node, Some(Node::AStar(_))) {
                return Err(ParseError::not_supported("row expansion"));
            }
            if let Some(Node::String(field)) = &step.node {
                base = super::field_access(&field.sval, base);
                parts.next();
                continue;
            }
            let mut args = vec![base];
            let mut dimensions = 0;
            let slice = parts
                .clone()
                .map_while(|step| match &step.node {
                    Some(Node::AIndices(i)) => Some(i.is_slice),
                    _ => None,
                })
                .any(|s| s);
            while let Some(Some(Node::AIndices(i))) = parts.peek().map(|p| p.node.as_ref()) {
                dimensions += 1;
                if slice {
                    if !i.is_slice {
                        args.push(ast::Expr::Literal(ast::Literal::Numeric("1".into())));
                    } else if i.lidx.is_none() {
                        return Err(ParseError::sqlstate(
                            super::SQLSTATE_FEATURE_NOT_SUPPORTED,
                            "Array slice missing lower index",
                        ));
                    } else if i.uidx.is_none() {
                        return Err(ParseError::sqlstate(
                            super::SQLSTATE_FEATURE_NOT_SUPPORTED,
                            "Array slice missing upper index",
                        ));
                    }
                }
                for idx in i.lidx.iter().chain(&i.uidx) {
                    args.push(self.translate_expr(idx)?);
                }
                parts.next();
            }
            if dimensions == 0 {
                return Err(ParseError::not_supported("indirection step"));
            }
            base = if self.translating_index.get() || self.translating_table_definition.get() {
                let mut args = args.into_iter();
                if slice {
                    function_call("array_slice", args.collect())
                } else {
                    let base = args.next().unwrap();
                    args.fold(base, |array, index| {
                        function_call("array_element", vec![array, index])
                    })
                }
            } else {
                self.syntax_expr(Syntax::Subscripts { slice, dimensions }, args)
            };
        }
        Ok(base)
    }

    pub(super) fn syntax_expr(&self, syntax: Syntax, args: Vec<ast::Expr>) -> ast::Expr {
        let label = match &syntax {
            Syntax::Function { name, .. } | Syntax::ScalarArray(name, _) => {
                name.last().expect("call name").as_str()
            }
            Syntax::Subscripts { slice: true, .. } => "array_slice",
            Syntax::Subscripts { slice: false, .. } => "array_element",
        };
        let mut call = function_call(label, args);
        let ast::Expr::FunctionCall { schema_expr, .. } = &mut call else {
            unreachable!()
        };
        schema_expr.syntax = Some(Box::new(syntax));
        call
    }

    pub(super) fn translate_range_function(
        &self,
        range: &pg::RangeFunction,
    ) -> Result<ast::SelectTable, ParseError> {
        if range.functions.len() > 1 {
            return Err(ParseError::not_supported(
                "ROWS FROM with several functions",
            ).with_hint("Call each function WITH ORDINALITY, FULL JOIN them on the ordinality columns, and ORDER BY the ordinality to keep the row order."));
        }
        if range.ordinality && !range.coldeflist.is_empty() {
            return Err(ParseError::sqlstate(
                super::SQLSTATE_SYNTAX_ERROR,
                "WITH ORDINALITY cannot be used with a column definition list",
            ));
        }
        let item = range
            .functions
            .first()
            .ok_or_else(|| ParseError::internal_error("empty FROM functions"))?;
        let call = match &item.node {
            Some(Node::List(l)) => l
                .items
                .first()
                .ok_or_else(|| ParseError::internal_error("empty FROM function"))?,
            _ => item,
        };
        let Some(Node::FuncCall(f)) = &call.node else {
            return Err(ParseError::not_supported("FROM expression"));
        };
        super::check_xml_function(&f.funcname)?;
        super::object_name(&f.funcname, super::is_pg_catalog, "function").map(|_| ())?;
        let func_name = self.call_name(f)?;
        Self::check_from_call(f)?;
        let mut fields = range.coldeflist.as_slice();
        if let Some(Node::List(l)) = &item.node {
            if let Some(Node::List(inner)) = l.items.get(1).and_then(|n| n.node.as_ref()) {
                if !fields.is_empty() {
                    return Err(ParseError::not_supported(
                        "a column definition list both inside and after ROWS FROM",
                    ));
                }
                fields = &inner.items;
            }
        }
        let fields = fields
            .iter()
            .map(|field| {
                let Some(Node::ColumnDef(col)) = &field.node else {
                    return Err(ParseError::internal_error("invalid record column"));
                };
                let ty = col
                    .type_name
                    .as_ref()
                    .ok_or_else(|| ParseError::internal_error("missing record column type"))?;
                let mut declared = written_type(ty)?;
                match self.read_type_name(ty) {
                    Ok(written) if crate::names::is_mangled_name(written.base()) => {
                        written.base().clone_into(&mut declared.name)
                    }
                    Err(error) => return Err(error),
                    _ => {}
                }
                Ok((col.colname.clone(), declared))
            })
            .collect::<Result<Vec<_>, ParseError>>()?;
        let alias = range
            .alias
            .as_ref()
            .map(|a| {
                let name = exact_name(&a.aliasname);
                if a.colnames.is_empty() {
                    Ok(ast::As::Elided(name))
                } else {
                    Ok(ast::As::TableColumns {
                        name: Box::new(name),
                        columns: super::alias_column_names(a)?
                            .into_iter()
                            .map(exact_name)
                            .collect(),
                    })
                }
            })
            .transpose()?;
        let args = f
            .args
            .iter()
            .map(|arg| self.translate_expr(arg).map(Box::new))
            .collect::<Result<_, _>>()?;
        let source = super::RangeFunction {
            alias: alias.as_ref(),
            ordinality: range.ordinality,
        };
        self.translate_table_function(&source, &func_name, args, f.funcname.len() == 2, &fields)
    }

    pub(super) fn check_from_call(f: &pg::FuncCall) -> Result<(), ParseError> {
        if f.func_variadic
            || f.agg_star
            || f.agg_distinct
            || f.agg_filter.is_some()
            || !f.agg_order.is_empty()
            || f.agg_within_group
            || f.over.is_some()
        {
            return Err(ParseError::not_supported(
                "VARIADIC, *, DISTINCT, ORDER BY, FILTER or OVER on a function in FROM",
            ));
        }
        Ok(())
    }
}

// CURRENT_TIMESTAMP and the local time keywords use the start of the
// transaction. The frontend session time zone is UTC.
pub(super) fn sql_value(svf: &pg::SqlValueFunction) -> Result<ast::Expr, ParseError> {
    use ast::Expr;
    let precision = svf.typmod;
    let op = svf.op();
    use super::function_call;
    use crate::role_keyword::RoleKeyword;
    use pg::SqlValueFunctionOp::*;
    if precision >= 0 {
        let error=ParseError::not_supported("a fractional-second precision on CURRENT_TIME/CURRENT_TIMESTAMP/LOCALTIME/LOCALTIMESTAMP");
        return Err(if op == SvfopCurrentTimestampN && precision == 0 {
            error.with_hint(
                "Use date_trunc('second', CURRENT_TIMESTAMP + interval '500 milliseconds').",
            )
        } else {
            error
        });
    }
    let now_as = |name: &str| Expr::Cast {
        binding: None,
        expr: Box::new(function_call("now", vec![])),
        type_name: Some(ast::Type {
            name: name.into(),
            size: None,
            array_dimensions: 0,
        }),
    };
    Ok(match op {
        SvfopCurrentDate => now_as("date"),
        SvfopCurrentTime | SvfopCurrentTimeN => {
            super::check_type_is_supported("timetz", 0)?;
            Expr::Literal(ast::Literal::CurrentTime)
        }
        SvfopLocaltime | SvfopLocaltimeN => now_as("time"),
        SvfopCurrentTimestamp | SvfopCurrentTimestampN => function_call("now", vec![]),
        SvfopLocaltimestamp | SvfopLocaltimestampN => now_as("timestamp"),
        SvfopCurrentRole => RoleKeyword::CurrentRole.literal(),
        SvfopCurrentUser => RoleKeyword::CurrentUser.literal(),
        SvfopUser => RoleKeyword::User.literal(),
        SvfopSessionUser => RoleKeyword::SessionUser.literal(),
        SvfopCurrentSchema => function_call("current_schema", vec![]),
        SqlvalueFunctionOpUndefined => unreachable!("invalid SQL value"),
        SvfopCurrentCatalog => function_call("current_database", vec![]),
    })
}

pub(super) fn written_type(t: &pg::TypeName) -> Result<ast::Type, ParseError> {
    super::check_xml_type(t)?;
    let modifiers = type_name_integer_typmods(t)?;
    if modifiers.len() > 2 {
        return Err(ParseError::not_supported("more than two type modifiers"));
    }
    Ok(ast::Type {
        name: extract_key_columns(&t.names)?.join("\0"),
        size: type_size_of_modifiers(&modifiers),
        array_dimensions: t.array_bounds.len() as u32,
    })
}

#[test]
fn prepare_keeps_names_and_exact_operands() {
    let sql = "SELECT app.f(1.5, false, ARRAY[]::varchar(4)[]) OPERATOR(pg_catalog.||) 'x'";
    let tree = PostgreSQLTranslator::new()
        .prepare(&crate::parse(sql).unwrap())
        .unwrap();
    let ast::Stmt::Select(q) = tree else { panic!() };
    let ast::OneSelect::Select { columns, .. } = q.body.select else {
        panic!()
    };
    let ast::ResultColumn::Expr(expr, _) = &columns[0] else {
        panic!()
    };
    let ast::Expr::Binary(left, ast::Operator::Concat, _) = expr.as_ref() else {
        panic!()
    };
    let ast::Expr::FunctionCall {
        schema_expr, args, ..
    } = left.as_ref()
    else {
        panic!()
    };
    assert!(
        matches!(schema_expr.syntax.as_deref(),Some(Syntax::Function{name,..}) if name==&["app","f"])
    );
    assert_eq!(
        *args[0],
        super::literal_cast(ast::Literal::String("'1.5'".into()), "numeric")
    );
    assert_eq!(
        *args[1],
        super::literal_cast(ast::Literal::Numeric("0".into()), "boolean")
    );
    let ast::Expr::Cast {
        type_name: Some(t),
        expr,
        ..
    } = &*args[2]
    else {
        panic!()
    };
    assert!(t.is_array() && t.size.is_some());
    assert!(
        matches!(&**expr, ast::Expr::FunctionCall { name, args, .. } if name.as_str()=="array" && args.is_empty())
    );
}

#[test]
fn consecutive_indices_belong_to_one_subscript() {
    let stmt = PostgreSQLTranslator::new()
        .prepare(&crate::parse("SELECT a[1][2] FROM t").unwrap())
        .unwrap();
    let ast::Stmt::Select(query) = stmt else {
        panic!()
    };
    let ast::OneSelect::Select { columns, .. } = query.body.select else {
        panic!()
    };
    let ast::ResultColumn::Expr(expr, _) = &columns[0] else {
        panic!()
    };
    let ast::Expr::FunctionCall {
        schema_expr, args, ..
    } = &**expr
    else {
        panic!()
    };
    assert!(matches!(
        schema_expr.syntax.as_deref(),
        Some(Syntax::Subscripts {
            slice: false,
            dimensions: 2
        })
    ));
    assert!(matches!(&*args[0], ast::Expr::Id(_)));
    assert_eq!(args.len(), 3);
}

#[test]
fn preparation_checks_cannot_change_the_next_translation() {
    let translator = PostgreSQLTranslator::new();
    for sql in [
        "SELECT 1 > ALL (SELECT 2)",
        "SELECT current_timestamp(2)",
        "SELECT ROW(1)",
        "SELECT 1 AS n FROM pg_class AS c(x)",
        "SELECT 1 BETWEEN SYMMETRIC 0 AND 2",
        "SELECT ARRAY[1,2] OPERATOR(app.||) ARRAY[3]",
        "SELECT * FROM ROWS FROM (generate_series(1,2), generate_series(3,4))",
    ] {
        let raw = crate::parse(sql).unwrap();
        assert!(
            matches!(
                translator.prepare(&raw),
                Err(ParseError::Sqlstate {
                    sqlstate: "0A000",
                    ..
                })
            ),
            "{sql}"
        );
        translator
            .prepare(&crate::parse("SELECT 1").unwrap())
            .unwrap();
    }
}

#[test]
fn a_set_returning_target_retains_its_alias_in_a_lateral_projection() {
    let translator = PostgreSQLTranslator::new();
    let raw = crate::parse("SELECT pg_partition_ancestors('t') AS parent").unwrap();
    let ast::Stmt::Select(query) = translator.prepare(&raw).unwrap() else {
        panic!()
    };
    let ast::OneSelect::Select { columns, from, .. } = query.body.select else {
        panic!()
    };
    assert!(from.is_some());
    assert!(
        matches!(&columns[0],ast::ResultColumn::Expr(e,Some(alias)) if matches!(**e,ast::Expr::Qualified(..)) && alias.name().as_str()=="parent")
    );
}
