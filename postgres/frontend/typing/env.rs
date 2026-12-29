//! The interface to Turso's implementations of the functions that parse analysis calls.

use std::sync::Arc;

use turso_ast::Datum;

use crate::typing::catalog::Oid;
use crate::typing::namespace::SearchPath;
use turso_core::Result;

/// The functions that the typer runs while it types a statement.
/// Example: `'12'::int4` runs `int4in` on the text `12`.
pub(crate) trait Environment: Send + Sync {
    /// The environment whose input functions look up names with `path`.
    /// Example: `regclassin` looks up `t` for `'t'::regclass`.
    fn searching(&self, path: &SearchPath) -> Arc<dyn Environment>;

    /// Runs a type's input function on a constant's text (`OidInputFunctionCall`).
    /// An invalid text returns the input function's error.
    fn input(&self, input_function: Oid, text: &str, ioparam: Oid, typmod: i32) -> Result<Datum>;

    /// Runs a type's typmodin function on the written modifiers.
    /// Example: numeric's typmodin returns 655366 for `(10,2)`.
    fn typmod_in(&self, typmodin: Oid, modifiers: &[&str]) -> Result<i32>;

    /// Runs a type's typmodout function. Example: `(10,2)` for numeric with typmod 655366.
    fn typmod_out(&self, typmodout: Oid, typmod: i32) -> String;

    /// True when core implements the pg_proc row `function`. A call of a function that core
    /// does not implement fails with 0A000.
    fn has_implementation(&self, function: Oid) -> bool;

    /// Whether the lookup's role has USAGE on the schema. True when no role does the lookup.
    fn has_namespace_usage(&self, namespace: Oid) -> bool;
}
