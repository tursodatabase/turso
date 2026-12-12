//! Types Turso AST expressions by the PostgreSQL 18 rules: the type of each
//! node, and the function each operator and cast runs. Reads the catalog
//! through [Catalog] and the engine through [turso_ast::TypingContext]. Keeps
//! no state.

mod builtins;
mod catalog;
mod operator;
mod typer;

pub use builtins::Builtins;
pub use catalog::{CastRow, Catalog, FunctionRow, OperatorRow, Rejection};
pub use typer::{coerce, common_type, type_expr, unquote, Coercion, Error, Unsupported};
