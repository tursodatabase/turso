//! Port of PostgreSQL 18's parse analysis of expressions: types each node and picks the
//! function of each operator, call and cast.
//!
//! [TyperState] reads the catalog only through [Catalog], and the rest of Turso only through
//! [Environment].
#![allow(
    dead_code,
    reason = "nothing calls the typer port until #13887 switches the frontend to it"
)]

mod builtins;
mod catalog;
mod coerce;
mod collate;
mod env;
mod expr;
mod func;
mod funcapi;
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

#[allow(
    unused_imports,
    reason = "nothing outside the typer port imports all of these until #13887"
)]
pub(crate) use self::{
    builtins::Builtins,
    catalog::{AggregateRow, Catalog, Oid, ProcRow, TypeRow},
    coerce::CoercionContext,
    env::Environment,
    namespace::SearchPath,
    tablecmds::ForeignKeyOperators,
    typer::{StatementTyperState, TyperState},
};

#[cfg(test)]
mod tests;
