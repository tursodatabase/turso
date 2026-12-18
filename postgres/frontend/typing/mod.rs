//! Port of PostgreSQL 18's parse analysis of expressions: types each node and picks the
//! function of each operator, call and cast.
//!
//! [Typer] implements the typer hooks of `core/dialect/typer.rs`. It reads the catalog only
//! through [Catalog], and the rest of Turso only through [Environment].

mod builtins;
pub(crate) mod catalog;
mod coerce;
mod collate;
mod env;
mod error;
mod expr;
mod func;
mod funcapi;
mod keywords;
mod lsyscache;
mod namespace;
mod nodes;
mod oids;
mod oper;
mod parse_type;
mod pg_proc;
mod ruleutils;
mod statement;
mod subscript;
mod tablecmds;
mod typcache;
mod typer;

pub(crate) use builtins::Builtins;
pub(crate) use catalog::{AggregateRow, Catalog, Oid, ProcRow, TypeRow};
pub(crate) use coerce::CoercionContext;
pub(crate) use env::Environment;
pub(crate) use error::{Error, Result};
pub(crate) use namespace::SearchPath;
pub(crate) use tablecmds::ForeignKeyOperators;
pub(crate) use typer::{StatementTyper, Typer};

#[cfg(test)]
mod tests;
