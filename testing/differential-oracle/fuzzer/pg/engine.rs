//! The two engines of the PostgreSQL mode: Turso's PostgreSQL frontend in this
//! process, and a real PostgreSQL server over the wire protocol.
//!
//! Both engines report a statement in the same form, [`StepResult`], so that
//! the oracle and the catalog introspection can treat them the same way.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use turso_pg::{PgConnection, StatementResultKind, TextType, TransactionState};
use turso_pg_client::{BackendEvent, ConnParams, PgConn};

/// One result row, as PostgreSQL text values. `None` is NULL.
pub type Row = Vec<Option<String>>;

/// What one statement did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The statement returned a result set, possibly empty.
    Rows(Vec<Row>),
    /// The statement completed and returned no result set.
    Command,
    /// The statement failed.
    Error { sqlstate: String, message: String },
}

/// The transaction state after a statement, as PostgreSQL reports it in
/// ReadyForQuery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxState {
    Idle,
    Active,
    Aborted,
}

/// The outcome of one statement and the transaction state after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepResult {
    pub outcome: Outcome,
    pub tx: TxState,
}

/// An engine that runs PostgreSQL statements.
pub trait Engine {
    /// The engine name for messages.
    fn name(&self) -> &'static str;

    /// Run `sql`. A SQL error is an [`Outcome::Error`]; `Err` means that the
    /// engine could not be reached or that the harness failed.
    fn run(&mut self, sql: &str) -> Result<StepResult>;

    /// Run a query that the fuzzer itself issues to check state. Such a query
    /// must not fail, so a SQL error is an `Err`.
    fn query(&mut self, sql: &str) -> Result<Vec<Row>> {
        let result = self.run(sql)?;
        match result.outcome {
            Outcome::Rows(rows) => Ok(rows),
            Outcome::Command => Ok(Vec::new()),
            Outcome::Error { sqlstate, message } => {
                bail!(
                    "{} query failed with {sqlstate}: {message}\n{sql}",
                    self.name()
                )
            }
        }
    }
}

/// Turso's PostgreSQL frontend on an in-memory database.
pub struct TursoEngine {
    conn: PgConnection,
    _db: Arc<turso_pg::Database>,
    _io: Arc<dyn turso_core::IO>,
}

impl TursoEngine {
    /// Open an empty in-memory database with the options of the tursopg
    /// server. Foreign keys are on, because PostgreSQL always enforces them
    /// and tursopg has no SQL to turn them on (gap D-01 in
    /// `postgres/conformance/pg-sqltests/gaps/errors.sqltest`).
    pub fn open() -> Result<Self> {
        let (io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::tursopg_database_opts(),
        )
        .map_err(|e| anyhow::anyhow!("cannot open the tursopg database: {e}"))?;
        let conn = PgConnection::connect(&db)
            .map_err(|e| anyhow::anyhow!("cannot connect to the tursopg database: {e}"))?;
        conn.inner().set_foreign_keys_enabled(true);
        Ok(Self {
            conn,
            _db: db,
            _io: io,
        })
    }
}

impl Engine for TursoEngine {
    fn name(&self) -> &'static str {
        "tursopg"
    }

    fn run(&mut self, sql: &str) -> Result<StepResult> {
        let outcome = match run_turso_statements(&self.conn, sql) {
            Ok(outcome) => outcome,
            Err(e) => Outcome::Error {
                sqlstate: e.sqlstate.to_string(),
                message: e.message.clone(),
            },
        };
        let tx = match self.conn.transaction_state() {
            TransactionState::Idle => TxState::Idle,
            TransactionState::Active => TxState::Active,
            TransactionState::Aborted => TxState::Aborted,
        };
        Ok(StepResult { outcome, tx })
    }
}

/// Run each statement of `sql` and return the outcome of the last one, as the
/// simple query protocol does. The first error stops the run.
fn run_turso_statements(conn: &PgConnection, sql: &str) -> turso_pg::Result<Outcome> {
    let mut outcome = Outcome::Command;
    for stmt in conn.query_runner(sql) {
        let Some(mut stmt) = stmt? else {
            continue;
        };
        outcome = match stmt.result_kind() {
            StatementResultKind::Rows => {
                let text_types: Vec<TextType> = (0..stmt.num_columns())
                    .map(|index| TextType::of_column(&stmt, index))
                    .collect();
                let connection = stmt.connection().clone();
                let rows = stmt.run_collect_rows()?;
                let rows: turso_core::Result<Vec<Row>> = rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .zip(&text_types)
                            .map(|(value, text_type)| {
                                turso_pg::value_text(value, text_type, &connection)
                            })
                            .collect()
                    })
                    .collect();
                Outcome::Rows(rows?)
            }
            // The generator does not write COPY, so its rows do not matter.
            StatementResultKind::Command | StatementResultKind::CopyOut => {
                stmt.run_ignore_rows()?;
                Outcome::Command
            }
        };
    }
    Ok(outcome)
}

/// A real PostgreSQL server. Each instance owns a new database, which it
/// drops when it is dropped, also after a failure or a panic.
pub struct PostgresEngine {
    conn: PgConn,
    admin: PgConn,
    database: String,
}

impl PostgresEngine {
    /// Create the database `database` on the server at `dsn` and connect to
    /// it. A database with the same name that an earlier, killed run left
    /// behind is dropped first. With `bytewise_text`, the database compares
    /// text by bytes, as tursopg does.
    pub(super) fn create(dsn: &str, database: &str, bytewise_text: bool) -> Result<Self> {
        let mut params =
            ConnParams::parse(dsn).with_context(|| format!("invalid PostgreSQL DSN {dsn}"))?;
        let mut admin = PgConn::connect(&params, &[])
            .with_context(|| format!("cannot connect to PostgreSQL at {dsn}"))?;
        check_server_version(&mut admin, dsn)?;
        admin_command(
            &mut admin,
            &format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)"),
        )?;
        // template0 makes the new database independent of what other tools
        // put into template1. tursopg stores text as UTF-8, so the database
        // must too: with the server's encoding, a SQL_ASCII server counts
        // the bytes of '日本語' against varchar(8) where tursopg counts
        // characters.
        let collation = if bytewise_text { " LC_COLLATE 'C'" } else { "" };
        admin_command(
            &mut admin,
            &format!("CREATE DATABASE {database} TEMPLATE template0 ENCODING 'UTF8'{collation}"),
        )?;
        params.database = database.to_string();
        let conn = PgConn::connect(&params, &[])
            .with_context(|| format!("cannot connect to PostgreSQL database {database}"))?;
        Ok(Self {
            conn,
            admin,
            database: database.to_string(),
        })
    }

    /// The name of the database that this engine owns.
    pub(super) fn database(&self) -> &str {
        &self.database
    }

    /// Make the database empty again, as [`Self::create`] left it: end the
    /// transaction, reset the session, and drop every schema of the fuzzer
    /// with all that is in it. This is much faster than a new database,
    /// and the shrinker runs thousands of scripts.
    pub(super) fn reset(&mut self) -> Result<()> {
        let schemas = super::introspect::SCHEMAS.join(", ");
        for sql in [
            "ROLLBACK".to_string(),
            "DISCARD ALL".to_string(),
            format!("DROP SCHEMA IF EXISTS {schemas} CASCADE"),
            format!("CREATE SCHEMA {}", super::introspect::DEFAULT_SCHEMA),
        ] {
            let result = self.run(&sql)?;
            if let Outcome::Error { sqlstate, message } = result.outcome {
                anyhow::bail!("`{sql}` failed on PostgreSQL: {sqlstate} {message}");
            }
        }
        Ok(())
    }
}

impl Drop for PostgresEngine {
    fn drop(&mut self) {
        // FORCE ends the session of `self.conn`, which is still open here.
        let sql = format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.database);
        if let Err(e) = admin_command(&mut self.admin, &sql) {
            tracing::warn!("Failed to drop PostgreSQL database: {e:#}");
        }
    }
}

/// Run an administrative command that must succeed.
fn admin_command(admin: &mut PgConn, sql: &str) -> Result<()> {
    let result = postgres_run(admin, sql)?;
    if let Outcome::Error { sqlstate, message } = result.outcome {
        bail!("PostgreSQL rejected `{sql}` with {sqlstate}: {message}");
    }
    Ok(())
}

/// The PostgreSQL version that tursopg copies, such as `18.7`, from the file
/// `postgres/version`. The POSTGRES_VERSION environment variable of
/// `with-postgres.sh` does not change it.
const EXPECTED_POSTGRES_VERSION: &str = include_str!("../../../../postgres/version");

/// Refuse a server whose major version is not the one in `postgres/version`.
/// The oracle compares the SQLSTATEs, messages and rows of the server with
/// those of tursopg, which copies that version. Other major versions differ
/// in these: PostgreSQL 17 reports a RESTRICT violation as 23503 where 18
/// reports 23001. A later major version can change them too, so a newer
/// server is refused as well.
fn check_server_version(admin: &mut PgConn, dsn: &str) -> Result<()> {
    let sql = "SHOW server_version_num";
    let version_num = server_version_num(postgres_run(admin, sql)?.outcome, sql, dsn)?;
    check_major_version(&version_num, EXPECTED_POSTGRES_VERSION).with_context(|| {
        let version = EXPECTED_POSTGRES_VERSION.trim();
        format!(
            "the PostgreSQL server at {dsn} cannot be the reference of tursopg. Pass \
             --pg-dsn with the URL of a PostgreSQL {version} server, or drop --pg-dsn, unset \
             PG_DSN and POSTGRES_VERSION, and run the fuzzer under \
             postgres/conformance/with-postgres.sh, which then starts PostgreSQL {version} in \
             Docker. with-postgres.sh uses the server in PG_DSN when PG_DSN is set, and \
             --pg-dsn overrides PG_DSN"
        )
    })
}

/// The value that `sql`, a `SHOW server_version_num`, returned. An error of
/// the server keeps its SQLSTATE and message, because they tell why the server
/// refused the query.
fn server_version_num(outcome: Outcome, sql: &str, dsn: &str) -> Result<String> {
    let value = match outcome {
        Outcome::Rows(rows) => rows
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next()),
        Outcome::Command => None,
        Outcome::Error { sqlstate, message } => {
            bail!("PostgreSQL at {dsn} rejected `{sql}` with {sqlstate}: {message}")
        }
    };
    value
        .flatten()
        .with_context(|| format!("PostgreSQL at {dsn} returned no value for `{sql}`"))
}

/// Fail unless `server_version_num`, such as `180007`, has the major version
/// of `expected`, such as `18.7`.
fn check_major_version(server_version_num: &str, expected: &str) -> Result<()> {
    let expected = expected.trim();
    let expected_major: u32 = expected
        .split('.')
        .next()
        .and_then(|major| major.parse().ok())
        .with_context(|| format!("postgres/version holds no major version: {expected:?}"))?;
    let number: u32 = server_version_num
        .trim()
        .parse()
        .with_context(|| format!("invalid server_version_num {server_version_num:?}"))?;
    // Since PostgreSQL 10, server_version_num is major * 10000 + minor.
    let major = number / 10000;
    if major != expected_major {
        bail!(
            "the server runs PostgreSQL {major} (server_version_num {number}), but the fuzzer \
             needs PostgreSQL {expected_major}, the version in postgres/version"
        );
    }
    Ok(())
}

impl Engine for PostgresEngine {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn run(&mut self, sql: &str) -> Result<StepResult> {
        postgres_run(&mut self.conn, sql)
    }
}

/// Run `sql` as one simple query. As for tursopg, the outcome is the outcome
/// of the last statement, and an error discards the rows before it.
fn postgres_run(conn: &mut PgConn, sql: &str) -> Result<StepResult> {
    let events = conn
        .simple_query(sql)
        .with_context(|| format!("PostgreSQL connection failed while running `{sql}`"))?;
    let mut outcome = Outcome::Command;
    let mut rows: Option<Vec<Row>> = None;
    let mut tx = None;
    for event in events {
        match event {
            BackendEvent::RowDescription(_) => rows = Some(Vec::new()),
            BackendEvent::DataRow(row) => rows.get_or_insert_with(Vec::new).push(row),
            BackendEvent::CommandComplete(_) | BackendEvent::EmptyQueryResponse => {
                outcome = match rows.take() {
                    Some(rows) => Outcome::Rows(rows),
                    None => Outcome::Command,
                };
            }
            BackendEvent::ErrorResponse(fields) => {
                outcome = Outcome::Error {
                    sqlstate: fields.get(&b'C').cloned().unwrap_or_default(),
                    message: turso_pg_client::error_message(&fields).to_string(),
                };
            }
            BackendEvent::ReadyForQuery(status) => {
                tx = Some(match status {
                    b'I' => TxState::Idle,
                    b'T' => TxState::Active,
                    b'E' => TxState::Aborted,
                    other => bail!("PostgreSQL sent the unknown transaction status {other}"),
                });
            }
            BackendEvent::CopyData(_)
            | BackendEvent::NoticeResponse(_)
            | BackendEvent::Other(_) => {}
        }
    }
    let tx = tx.context("PostgreSQL did not send ReadyForQuery")?;
    Ok(StepResult { outcome, tx })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_of_the_expected_major_version_is_accepted() {
        check_major_version("180007", "18.7\n").unwrap();
        check_major_version("180012", "18.7").unwrap();
    }

    #[test]
    fn a_server_of_another_major_version_is_refused() {
        let older = check_major_version("170012", "18.7").unwrap_err();
        assert!(
            format!("{older:#}").contains("runs PostgreSQL 17"),
            "{older:#}"
        );
        check_major_version("190000", "18.7").unwrap_err();
        check_major_version("not a number", "18.7").unwrap_err();
    }

    #[test]
    fn a_refused_version_query_reports_the_server_error() {
        let refused = Outcome::Error {
            sqlstate: "42501".to_string(),
            message: "permission denied".to_string(),
        };
        let err = server_version_num(refused, "SHOW server_version_num", "postgres://x")
            .unwrap_err()
            .to_string();
        assert!(err.contains("42501: permission denied"), "{err}");
    }
}
