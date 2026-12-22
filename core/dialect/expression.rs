//! Lets a function of a dialect run an expression that core compiles.

use std::num::NonZero;

use super::StatementTimes;
use crate::statement::StatementOrigin;
use crate::sync::Arc;
use crate::vdbe::builder::QueryMode;
use crate::{ast, Connection, LimboError, Result, Statement, StepResult, Value};

/// A typed expression that a function of the dialect runs on one value, `$1`.
/// Example: PostgreSQL reads each element of `'{1,2}'::posint[]` with a C function that runs the
/// `VALUE > 0` of `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`.
pub struct PreparedExpression {
    statement: Statement,
    /// The times of the statement that calls the function, so that `now()` is the same in both.
    /// None when no statement calls it.
    times: Option<StatementTimes>,
}

impl PreparedExpression {
    /// Computes the expression with `value` as `$1`.
    pub fn run(&mut self, value: Value) -> Result<Value> {
        let first = NonZero::new(1).expect("1 is not zero");
        self.statement.bind_at(first, value)?;
        if let Some(times) = self.times {
            self.statement.set_statement_times(times);
        }
        let result = match self.statement.step_with_structured_errors()? {
            StepResult::Row => {
                let row = self.statement.row().expect("the step returned a row");
                row.get_value(0).clone()
            }
            StepResult::Interrupt => return Err(LimboError::Interrupt),
            other => unreachable!("an expression that reads no table gives a row, not {other:?}"),
        };
        // The end of a statement can commit. The calling statement owns the transaction, so this
        // one stops at its row.
        self.statement.reset()?;
        Ok(result)
    }
}

impl Connection {
    /// Compiles `expr`, a typed expression that reads no table, for a function that runs or that
    /// the typer calls. `$1` is the only parameter. While the result exists, the connection runs
    /// a nested statement, so drop it before the function returns.
    pub fn prepare_expression(
        self: &Arc<Self>,
        expr: &ast::Expr,
        times: Option<StatementTimes>,
    ) -> Result<PreparedExpression> {
        let program = crate::translate::translate_expression(self, expr)?;
        self.start_nested();
        let statement = Statement::new_with_origin(
            program,
            self.clone(),
            self.pager.load().clone(),
            QueryMode::Normal,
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
