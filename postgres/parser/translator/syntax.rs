//! Written SQL forms that use the ordinary call argument walker.
use super::{ast, function_call, ParseError, PostgreSQLTranslator};
use pg_query::protobuf as pg;

use ast::CallSyntax as Syntax;
impl PostgreSQLTranslator {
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
