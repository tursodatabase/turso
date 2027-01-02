//! This fuzzer uses schema introspection (rather than shadow state) to detect
//! the current database schema and generates statements based on it. It uses a
//! differential oracle to compare Turso results with SQLite.

mod divergence;
pub mod engine_pair;
pub mod findings;
pub mod fk_coverage;
pub mod generate;
pub mod ivm;
pub mod memory;
pub mod oracle;
pub mod pg;
pub mod printf_gen;
pub mod runner;
pub mod schema;
pub mod shrinker;
mod signature;
pub mod sqlite_lab;
mod token_edits;
mod tokens;

pub use generate::{GeneratedStatement, GeneratorKind, SqlGenerator, WeightProfile};
pub use memory::{MemorySimFile, MemorySimIO, SimIO};
pub use oracle::{DifferentialOracle, Oracle, OracleResult, check_differential};
pub use runner::{Fuzzer, SimConfig, SimStats, TreeMode};
pub use schema::SchemaIntrospector;
