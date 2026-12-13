//! PostgreSQL mode of the differential fuzzer (`--dialect postgres`).
//!
//! The fuzzer runs each generated statement on Turso's PostgreSQL frontend
//! (`turso_pg`, in this process, foreign keys on) and on a real PostgreSQL
//! server (`PG_DSN` or `--pg-dsn`), in a new database per run that is dropped
//! at the end. Both start with the schemas `public`, `auth` and `billing`.
//!
//! For every statement it compares the outcome kind (rows, command, error),
//! the SQLSTATE of an error (with the allow-list in
//! [`oracle::KNOWN_SQLSTATE_GAPS`]), the rows as multisets of PostgreSQL text
//! values, and the transaction state. After a statement that can change data
//! or the schema, and outside an aborted transaction, it compares the rows
//! of every table and the orphan count of every foreign key. After DDL, and
//! after the end of an aborted transaction, it also compares the catalogs of
//! both engines (see [`introspect`]). In an aborted transaction it mostly
//! issues ROLLBACK, ROLLBACK TO SAVEPOINT or COMMIT, and sometimes a
//! generated statement, which must fail with 25P02 (in_failed_sql_transaction)
//! on both engines.
//!
//! Every run writes the full statement history, with the setup statements
//! and the seed, to `simulator-output/test.sql`. After a divergence the file
//! also marks the failing statement. `psql` can replay the file on an empty
//! database. There is no shrinker in PostgreSQL mode: reduce the history by
//! hand.

pub mod engine;
pub mod introspect;
pub mod oracle;
pub mod runner;

pub use engine::{Engine, Outcome, PostgresEngine, Row, StepResult, TursoEngine, TxState};
pub use oracle::{KNOWN_SQLSTATE_GAPS, SqlstateGap, Verdict, compare_row_multisets, compare_steps};
pub use runner::{History, PgSession, PgSimConfig, StepReport};
