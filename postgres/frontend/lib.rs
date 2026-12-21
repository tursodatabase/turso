#![deny(unsafe_code)]

mod acl;
mod attrdefs;
mod auth_members;
mod cast_planning;
mod casts;
mod catalog;
mod catalog_table;
mod catalog_writer;
mod classes;
mod constraints;
mod copy;
mod depends;
mod descriptions;
mod enum_labels;
mod error;
mod foreign_keys;
mod function_catalog;
mod functions;
mod identifiers;
mod indexes;
mod namespace;
mod oids;
mod open;
mod policies;
mod proc_functions;
mod procs;
mod resolve;
mod role_keywords;
mod roles;
mod schema_init;
mod schema_state;
mod sequence_rows;
mod session;
mod settings;
mod sql_functions;
mod statement;
mod time_zone;
mod type_catalog;
#[cfg(test)]
#[path = "tests/type_differential/mod.rs"]
mod type_differential;
mod typing;
mod typing_hook;
mod unnest;

pub use catalog::{PostgresDialect, TypingMode};
pub use copy::CopyTextEncoder;
pub use error::{sql_parse_error, sqlstate_error, Error, ErrorReport, Result};
pub use open::{open_database_async, OpenDatabaseState};
pub use session::PgConnection as Connection;
pub use session::{
    open_database, open_database_with_io, open_database_with_typing, split_statements,
    tursopg_database_opts, PgConnection, PgQueryRunner, TransactionState,
};
pub use statement::{Statement, StatementResultKind};
pub use text::{value_text, TextType};
pub use time_zone::check_time_zone;
pub use turso_core::{
    types, Database, DatabaseOpts, Func, LimboError, Numeric, OpenFlags, PlatformIO, StepResult,
};

pub mod vtab {
    pub use turso_core::VirtualTable;
}
