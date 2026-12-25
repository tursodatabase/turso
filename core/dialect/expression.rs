//! Lets a function of a dialect run an expression that core compiles.

use std::num::NonZero;

use super::StatementTimes;
use crate::statement::StatementOrigin;
use crate::sync::Arc;
use crate::vdbe::builder::QueryMode;
use crate::vdbe::Program;
use crate::{ast, Connection, LimboError, Result, Statement, StepResult, Value};

/// A compiled expression that a function of the dialect runs on one value, `$1`.
/// Example: PostgreSQL reads each element of `'{1,2}'::posint[]` with a C function that runs the
/// `VALUE > 0` of `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`.
///
/// It holds no connection, so the state of a connection can keep it. Clones share the program.
#[derive(Clone)]
pub struct PreparedExpression(Program);

impl PreparedExpression {
    /// Computes the expression with `value` as `$1`. `times` are those of the statement that
    /// calls the function, so that `now()` is the same in both.
    pub fn run(
        &self,
        connection: &Arc<Connection>,
        value: Value,
        times: StatementTimes,
    ) -> Result<Value> {
        // The end of a statement can commit, but the calling statement owns the transaction. The
        // drop of `statement` ends the nested statement.
        connection.start_nested();
        let mut statement = Statement::new_with_origin(
            self.0.clone(),
            connection.clone(),
            connection.pager.load().clone(),
            QueryMode::Normal,
            0,
            StatementOrigin::InternalHelper,
            true,
        )
        .inspect_err(|_| connection.end_nested())?;
        let first = NonZero::new(1).expect("1 is not zero");
        statement.bind_at(first, value)?;
        statement.set_statement_times(times);
        match statement.step_with_structured_errors()? {
            StepResult::Row => {
                let row = statement.row().expect("the step returned a row");
                Ok(row.get_value(0).clone())
            }
            StepResult::Interrupt => Err(LimboError::Interrupt),
            other => unreachable!("an expression that reads no table gives a row, not {other:?}"),
        }
    }

    /// Whether no setting of `connection` that names are looked up with, such as the role or the
    /// search path, changed since the compilation. The caller checks that the catalog did not
    /// change.
    pub fn matches_settings_of(&self, connection: &Connection) -> bool {
        self.0.is_compatible_with(connection)
    }
}

impl Connection {
    /// Compiles `expr`, a typed expression that reads no table, for a function that runs or that
    /// the typer calls. `$1` is the only parameter.
    pub fn prepare_expression(self: &Arc<Self>, expr: &ast::Expr) -> Result<PreparedExpression> {
        crate::translate::translate_expression(self, expr).map(PreparedExpression)
    }
}
