//! Lets a scalar function of a dialect evaluate an expression. The engine has no expression
//! evaluator: it executes only whole statements. So the expression is compiled as the statement
//! `VALUES (expression)`.

use std::num::NonZero;

use super::StatementTimes;
use crate::statement::StatementOrigin;
use crate::sync::Arc;
use crate::{ast, Connection, LimboError, Result, Statement, StepResult, Value};

/// A prepared statement that evaluates a typed expression with one parameter, `$1`.
/// Example: for `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`, the input function of `posint`
/// evaluates the CHECK for each element of `'{1,2}'::posint[]`.
pub struct PreparedExpression {
    statement: Statement,
    /// The timestamps of the calling statement, so that `now()` is the same in both.
    times: StatementTimes,
}

impl PreparedExpression {
    /// Evaluates the expression with `value` bound to `$1`.
    pub fn run(&mut self, value: Value) -> Result<Value> {
        let first = NonZero::new(1).expect("1 is not zero");
        self.statement.bind_at(first, value)?;
        self.statement.set_statement_times(self.times);
        let result = match self.statement.step_with_structured_errors()? {
            StepResult::Row => {
                let row = self.statement.row().expect("the step returned a row");
                row.get_value(0).clone()
            }
            StepResult::Interrupt => return Err(LimboError::Interrupt),
            other => unreachable!("an expression that reads no table gives a row, not {other:?}"),
        };
        // A statement that runs to completion can commit in autocommit mode. The calling statement
        // owns the transaction, so reset this one after its row and do not step it to completion.
        self.statement.reset()?;
        Ok(result)
    }
}

impl Connection {
    /// Prepares the statement `VALUES (expr)`. `expr` is typed, reads no table, and has no
    /// parameter other than `$1`. The connection counts the result as a nested statement until it
    /// is dropped, so drop it before the calling function returns.
    pub fn prepare_expression(
        self: &Arc<Self>,
        expr: &ast::Expr,
        times: StatementTimes,
    ) -> Result<PreparedExpression> {
        let values = ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Values(vec![vec![Box::new(expr.clone())]]),
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        };
        // The name resolution rules are those of a user statement.
        let (program, pager, mode) = self.compile_cmd(
            ast::Cmd::Stmt(ast::Stmt::Select(values)),
            "",
            StatementOrigin::Root,
        )?;
        // `nextval` starts a transaction. A nested statement does not end a transaction, so it
        // would stay open.
        if program.prepared().reads_database_file {
            return Err(LimboError::NotSupported(
                "a sequence function in an expression that a function runs is not supported"
                    .to_string(),
            ));
        }
        self.start_nested();
        let statement = Statement::new_with_origin(
            program,
            self.clone(),
            pager,
            mode,
            0,
            StatementOrigin::InternalHelper,
            true,
        );
        if statement.is_err() {
            self.end_nested();
        }
        Ok(PreparedExpression {
            statement: statement?,
            times,
        })
    }
}
