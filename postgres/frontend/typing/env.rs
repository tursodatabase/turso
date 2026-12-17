//! What the typer needs from the running system and cannot compute from the
//! catalog: the functions that parse analysis itself calls.

use turso_ast::Datum;

use crate::typing::catalog::Oid;
use crate::typing::error::Result;

/// The functions of the engine that PostgreSQL's parse analysis calls while
/// it types a statement. The dialect of the engine holds the typer and is
/// shared between threads, so an environment is too.
pub(crate) trait Environment: Send + Sync {
    /// Converts the text of a constant to a stored value by the input
    /// function `input_function` of a type (`OidInputFunctionCall`).
    /// `ioparam` and `typmod` are the second and third arguments of the input
    /// function (`getTypeIOParam` and the type modifier). An invalid text is
    /// the error of the input function.
    fn input(&self, input_function: Oid, text: &str, ioparam: Oid, typmod: i32) -> Result<Datum>;

    /// Calls the typmod-in function `typmodin` of a type (`numerictypmodin`,
    /// `varchartypmodin`, ...) on the written modifiers, each as the text
    /// that PostgreSQL's `typenameTypeMod` passes.
    fn typmod_in(&self, typmodin: Oid, modifiers: &[&str]) -> Result<i32>;

    /// Calls the typmod-out function `typmodout` of a type on `typmod`: the
    /// text that follows the type name, such as `(10,2)`. Error messages
    /// name a type with its modifier through it.
    fn typmod_out(&self, typmodout: Oid, typmod: i32) -> String;

    /// Whether the engine has an implementation of pg_proc row `function`.
    /// The typer refuses a statement that needs a function without one.
    fn has_implementation(&self, function: Oid) -> bool;

    /// Whether the role of the lookup has USAGE on the schema `namespace`
    /// (`object_aclcheck(NamespaceRelationId, namespace, GetUserId(),
    /// ACL_USAGE)`). A lookup that no role makes has it.
    fn has_namespace_usage(&self, namespace: Oid) -> bool;
}
