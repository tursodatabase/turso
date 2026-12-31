//! Port of PostgreSQL 18's parse analysis of expressions: types each node and picks the
//! function of each operator, call and cast.
//!
//! [TyperState] reads the catalog only through [Catalog], and the rest of Turso only through
//! [Environment].

mod builtins;
pub(crate) mod catalog;
pub(crate) mod clauses;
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
mod window;

pub(crate) use self::window::empty_window_definitions;
pub(crate) use self::{
    builtins::{proc_row, type_row, Builtins},
    catalog::{AggregateRow, Catalog, Oid, ProcRow, TypeRow},
    coerce::CoercionContext,
    env::Environment,
    namespace::SearchPath,
    parse_type::type_name_to_string,
    tablecmds::ForeignKeyOperators,
    typer::{StatementTyperState, TyperState},
};

#[cfg(test)]
mod tests;
