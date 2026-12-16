#![forbid(unsafe_code)]

mod acl;
mod attrdefs;
mod auth_members;
mod cast_planning;
mod casts;
mod catalog;
mod catalog_table;
mod catalog_writer;
mod classes;
mod copy;
mod deparse;
mod descriptions;
mod enum_labels;
mod error;
mod foreign_keys;
mod function_catalog;
mod function_choice;
mod function_resolution;
mod functions;
mod identifiers;
mod indexes;
mod namespace;
mod oids;
mod open;
mod operator_classes;
mod operators;
mod options;
mod pg_type;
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
mod set_returning;
mod settings;
mod sql_functions;
mod statement;
mod text;
mod text_functions;
mod time_zone;
mod typing;
mod typing_hook;
mod unnest;

pub use catalog::{user_type, ExecutionMode, PostgresDialect, UserTypeKind};
pub use copy::CopyTextEncoder;
pub use error::{sql_parse_error, sqlstate_error, Error, ErrorReport, Result};
pub use open::{open_database_async, OpenDatabaseState};
pub use pg_type::{has_stored_input, type_input};
pub use session::PgConnection as Connection;
pub use session::{
    open_database, open_database_with_execution_mode, open_database_with_io, split_statements,
    tursopg_database_opts, PgConnection, PgQueryRunner, TransactionState,
};
pub use statement::{Statement, StatementResultKind};
pub use text::{value_text, TextType};
pub use time_zone::check_time_zone;
pub use turso_core::{
    types, Database, DatabaseOpts, Func, LimboError, Numeric, OpenFlags, PlatformIO, StepResult,
};

#[cfg(test)]
#[path = "tests/type_differential/mod.rs"]
mod type_differential;

#[cfg(test)]
#[path = "tests/type_differential/execution.rs"]
mod type_execution;

pub mod vtab {
    pub use turso_core::VirtualTable;
}
