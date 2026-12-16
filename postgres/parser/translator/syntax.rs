//! Written SQL forms that use the ordinary call argument walker.
use super::{ast, function_call, ParseError, PostgreSQLTranslator};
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
