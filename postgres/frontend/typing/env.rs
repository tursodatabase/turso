//! What the typer needs from the running system: the functions that parse analysis calls.

use turso_ast::Datum;

use crate::typing::catalog::Oid;
use crate::typing::error::Result;

/// The engine functions that PostgreSQL's parse analysis calls while it types a statement.
pub(crate) trait Environment: Send + Sync {
    /// Runs a type's input function on a constant's text (`OidInputFunctionCall`).
    /// An invalid text gives the input function's error.
    fn input(&self, input_function: Oid, text: &str, ioparam: Oid, typmod: i32) -> Result<Datum>;

    /// Runs a type's typmodin function on the written modifiers.
    fn typmod_in(&self, typmodin: Oid, modifiers: &[&str]) -> Result<i32>;

    /// Runs a type's typmodout function, giving text such as `(10,2)`.
    fn typmod_out(&self, typmodout: Oid, typmod: i32) -> String;

    /// Whether the engine has code for the pg_proc row `function`.
    fn has_implementation(&self, function: Oid) -> bool;

    /// Whether the lookup's role has USAGE on the schema. True when no role does the lookup.
    fn has_namespace_usage(&self, namespace: Oid) -> bool;
}
