//! Lets a scalar function of a dialect evaluate an expression. The engine has no expression
//! evaluator: it executes only whole statements. So the expression is compiled as the statement
//! `VALUES (expression)`.

use std::num::NonZero;

use super::StatementTimes;
use crate::statement::StatementOrigin;
use crate::sync::Arc;
use crate::vdbe::builder::QueryMode;
use crate::vdbe::Program;
use crate::{ast, Connection, LimboError, Result, Statement, StepResult, Value};

/// The compiled bytecode of a typed expression with one parameter, `$1`.
/// Example: `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`. For the constant
/// `'{1,2}'::posint[]`, the compiled `$1::posint` runs with `$1` = 1, then with `$1` = 2.
#[derive(Clone)]
pub struct PreparedExpression(Program);

impl PreparedExpression {
    /// Runs the expression with `$1` = `value`. `times` are the timestamps of the calling
    /// statement, so that `now()` returns the same value in both.
    pub fn run(
        &self,
        connection: &Arc<Connection>,
        value: Value,
        times: StatementTimes,
    ) -> Result<Value> {
        // The calling statement owns the transaction. A nested statement does not commit it or
        // roll it back. Dropping `statement` calls `end_nested`.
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

    /// Returns false if a setting that affects compilation, such as the role or the search path,
    /// was set on `connection` after the expression was compiled. This does not detect a change of
    /// the catalog, so the caller must check for that.
    pub fn matches_settings_of(&self, connection: &Connection) -> bool {
        self.0.is_compatible_with(connection)
    }
}

impl Connection {
    /// Compiles the statement `VALUES (expr)`. `expr` must be typed. It must not read a table or
    /// have a parameter other than `$1`.
    pub fn prepare_expression(self: &Arc<Self>, expr: &ast::Expr) -> Result<PreparedExpression> {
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
        let (program, _, _) = self.compile_cmd(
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
        crate::turso_assert!(
            program.statement_times_at_compile.is_none(),
            "a constant of an expression that later statements run again depends on the time"
        );
        Ok(PreparedExpression(program))
    }
}
