//! Written SQL forms that use the ordinary call argument walker.
use super::{ast, function_call, PostgreSQLTranslator};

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
