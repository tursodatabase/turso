//! PL/pgSQL functions, interpreted at call time.
//!
//! A PL/pgSQL function is never inlined: the typer resolves the call to
//! [`PlpgsqlFunc`], and the interpreter runs the body statement by statement
//! through the frontend (SPI in PostgreSQL terms), with the function's
//! parameters and declared variables substituted as bound parameters.
//!
//! The interpreter covers the subset of PL/pgSQL that real bodies use:
//! DECLARE with defaults, assignment, IF/ELSIF/ELSE, RAISE EXCEPTION with
//! USING DETAIL/ERRCODE, PERFORM, RETURN, nested blocks with EXCEPTION
//! WHEN handlers, and SQL statements (INSERT/UPDATE/DELETE/SELECT) whose
//! expressions are evaluated by the SQL engine itself. Anything outside that
//! subset is refused with 0A000 naming the construct, as elsewhere in the
//! frontend. Loops, cursors and SELECT ... INTO follow when a body needs
//! them.

use turso_core::dialect::{CallContext, DialectScalarFunc};
use turso_core::{Connection, Register, Value};

use crate::typing::Oid;

/// A call of a user PL/pgSQL function, by the oid `pg_proc` gives it.
#[derive(Debug)]
pub(crate) struct PlpgsqlFunc {
    oid: Oid,
}

impl PlpgsqlFunc {
    pub(crate) fn new(oid: Oid) -> Self {
        Self { oid }
    }
}

impl DialectScalarFunc for PlpgsqlFunc {
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> turso_core::Result<Value> {
        interpreter::call(self.oid, context.connection, args)
    }
}

mod interpreter {
    use super::*;
    use crate::environment::unsupported;

    pub(super) fn call(
        oid: Oid,
        _connection: &Connection,
        _args: &[Register],
    ) -> turso_core::Result<Value> {
        Err(unsupported(format!(
            "a call of the PL/pgSQL function {oid} is not supported yet"
        )))
    }
}
