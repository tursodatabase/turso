//! Types Turso AST expressions by the PostgreSQL 18 rules: the type of each
//! node, and the function each operator and cast runs. Reads the catalog
//! through [Catalog] and the engine through [turso_ast::TypingContext]. Keeps
//! no state.

mod builtins;
pub mod catalog;
mod execution;
pub mod resolve;
mod typer;

pub use builtins::Builtins;
pub use catalog::{CastRow, Catalog, FunctionRow, OperatorCandidate, OperatorRow};
pub use execution::{coerce, common_type, type_expr, Coercion, Error, Unsupported};
pub use typer::{analyze_expr, Analysis, Inputs, Kind, Node, TypedExpr, TypedQuery};
