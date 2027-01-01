//! The side of a session that a test command uses.

use std::fmt;
use std::time::Duration;

use turso_stress_server::sync::Arc;

use crate::protocol::{
    Check, ErrorKind, FaultKind, Request, Response, Setup, SqlError, SqliteCheck, TxMode, Workload,
};
use crate::server::{Server, SessionId};

/// Why a test command stops before its end.
#[derive(Debug)]
pub(crate) enum Stop {
    /// The server has no database.
    NotSetUp,
    /// The connection to the server failed, for example because a fault
    /// stopped the server.
    // A Shuttle build has no TCP transport, and no other code makes this
    // value.
    #[cfg_attr(shuttle, allow(dead_code))]
    Disconnected(String),
    /// The server closed the database while the session used it.
    SessionReset,
    /// The storage of the server failed in a step that the command cannot
    /// continue without.
    Storage(String),
    /// The server cannot do what the command asks for. This shows a wrong
    /// configuration of the test, and not a bug of the database.
    Refused(String),
    /// The server examined a result, and the result shows a bug of the
    /// database. The server reported the bug.
    CheckFailed(String),
}

impl Stop {
    /// True if the driver of the command must see the stop as a failure of
    /// the command.
    pub(crate) fn is_failure(&self) -> bool {
        // The match has no wildcard, so that the compiler asks for a
        // decision when a stop reason is new.
        match self {
            Stop::Refused(_) | Stop::CheckFailed(_) => true,
            Stop::NotSetUp | Stop::Disconnected(_) | Stop::SessionReset | Stop::Storage(_) => false,
        }
    }
}

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Stop::NotSetUp => write!(f, "the server has no database"),
            Stop::Disconnected(cause) => {
                write!(f, "the connection to the server failed: {cause}")
            }
            Stop::SessionReset => write!(f, "the server closed the database of this session"),
            Stop::Storage(cause) => write!(f, "the storage of the server failed: {cause}"),
            Stop::Refused(cause) => write!(f, "the server refused the request: {cause}"),
            Stop::CheckFailed(cause) => write!(f, "a check of the database failed: {cause}"),
        }
    }
}

/// A session with the stress server. The server gives each session one
/// database connection: a new one, or one that an earlier session used.
pub(crate) struct Session {
    transport: Transport,
    /// False while the database connection of the session has an open
    /// transaction.
    autocommit: bool,
}

enum Transport {
    /// The server is in this process.
    Local { server: Arc<Server>, id: SessionId },
    #[cfg(not(shuttle))]
    Tcp(crate::tcp::Client),
}

impl Session {
    pub(crate) fn local(server: &Arc<Server>, label: &str) -> Self {
        Self {
            transport: Transport::Local {
                server: server.clone(),
                id: server.open_session(label),
            },
            autocommit: true,
        }
    }

    #[cfg(not(shuttle))]
    pub(crate) fn tcp(client: crate::tcp::Client) -> Self {
        Self {
            transport: Transport::Tcp(client),
            autocommit: true,
        }
    }

    /// End the session. The server rolls back the open transaction of the
    /// session.
    pub(crate) async fn close(self) {
        match self.transport {
            Transport::Local { server, id } => server.close_session(id).await,
            // The server ends the session when the connection closes.
            #[cfg(not(shuttle))]
            Transport::Tcp(_) => {}
        }
    }

    pub(crate) fn in_transaction(&self) -> bool {
        !self.autocommit
    }

    /// Give the workload of the database, or `None` if the server has no
    /// database.
    pub(crate) async fn describe(&mut self) -> Result<Option<Workload>, Stop> {
        match self.call(Request::Describe).await? {
            Response::Workload(workload) => Ok(Some(workload)),
            Response::NotSetUp => Ok(None),
            response => unexpected("Describe", &response),
        }
    }

    pub(crate) async fn setup(&mut self, setup: Setup) -> Result<Result<(), SqlError>, Stop> {
        let response = self.call(Request::Setup(setup)).await?;
        done("Setup", response)
    }

    pub(crate) async fn switch_mode(
        &mut self,
        tx_mode: TxMode,
        vfs: Option<String>,
    ) -> Result<Result<(), SqlError>, Stop> {
        let response = self.call(Request::SwitchMode { tx_mode, vfs }).await?;
        done("SwitchMode", response)
    }

    pub(crate) async fn reopen(&mut self) -> Result<Result<(), SqlError>, Stop> {
        let response = self.call(Request::Reopen).await?;
        done("Reopen", response)
    }

    pub(crate) async fn sqlite_integrity_check(
        &mut self,
    ) -> Result<Result<SqliteCheck, SqlError>, Stop> {
        match self.call(Request::SqliteIntegrityCheck).await? {
            Response::SqliteCheck(check) => Ok(Ok(check)),
            Response::Failed(error) => Ok(Err(error)),
            Response::CheckFailed(cause) => Err(Stop::CheckFailed(cause)),
            Response::NotSetUp => Err(Stop::NotSetUp),
            response => unexpected("SqliteIntegrityCheck", &response),
        }
    }

    /// Wait until the server ended each other session. If a session does
    /// not end in `limit`, the command stops, because a statement of that
    /// session does not end.
    pub(crate) async fn other_sessions_end(&mut self, limit: Duration) -> Result<(), Stop> {
        let limit_ms = limit.as_millis() as u64;
        match self.call(Request::OtherSessionsEnd { limit_ms }).await? {
            Response::Done => Ok(()),
            Response::CheckFailed(cause) => Err(Stop::CheckFailed(cause)),
            response => unexpected("OtherSessionsEnd", &response),
        }
    }

    /// Fail the next `count` calls of the server process to the C library
    /// with a fault of the kind `kind`.
    pub(crate) async fn arm_faults(
        &mut self,
        kind: FaultKind,
        count: u32,
        seed: u64,
    ) -> Result<(), Stop> {
        match self.call(Request::Faults { kind, count, seed }).await? {
            Response::Done => Ok(()),
            Response::Refused(cause) => Err(Stop::Refused(cause)),
            response => unexpected("Faults", &response),
        }
    }

    /// Stop the faults of the fault library until this session ends. A
    /// command that examines the database calls this first.
    pub(crate) async fn stop_faults(&mut self) -> Result<(), Stop> {
        match self.call(Request::StopFaults).await? {
            Response::Done => Ok(()),
            response => unexpected("StopFaults", &response),
        }
    }

    /// Give the statements of the server that run for longer than the busy
    /// timeout of the workload and `margin` more.
    pub(crate) async fn long_statements(&mut self, margin: Duration) -> Result<Vec<String>, Stop> {
        let margin_ms = margin.as_millis() as u64;
        match self.call(Request::LongStatements { margin_ms }).await? {
            Response::Running(statements) => Ok(statements),
            response => unexpected("LongStatements", &response),
        }
    }

    /// Wait until the statements of [`Self::long_statements`] ended. The
    /// faults must be stopped during this wait. If a statement does not end
    /// in `limit`, the command stops.
    pub(crate) async fn long_statements_end(
        &mut self,
        margin: Duration,
        limit: Duration,
    ) -> Result<(), Stop> {
        let request = Request::LongStatementsEnd {
            margin_ms: margin.as_millis() as u64,
            limit_ms: limit.as_millis() as u64,
        };
        match self.call(request).await? {
            Response::Done => Ok(()),
            Response::CheckFailed(cause) => Err(Stop::CheckFailed(cause)),
            response => unexpected("LongStatementsEnd", &response),
        }
    }

    /// Ask for a connection that an earlier session used. If the server
    /// keeps connections, `choice` selects one of them, and the statements
    /// of this session run on it.
    pub(crate) async fn kept_connection(&mut self, choice: u64) -> Result<(), Stop> {
        match self.call(Request::KeptConnection { choice }).await? {
            Response::Done => Ok(()),
            response => unexpected("KeptConnection", &response),
        }
    }

    /// Ask a server process to stop without a close of the database. A
    /// server process that started less than `min_uptime_secs` seconds ago
    /// does not stop.
    pub(crate) async fn crash_server(&mut self, min_uptime_secs: u64) -> Result<(), Stop> {
        match self.call(Request::Crash { min_uptime_secs }).await {
            // The server stopped, and that ended the connection.
            Err(Stop::Disconnected(_)) => Ok(()),
            Err(stop) => Err(stop),
            // A server that keeps its files in memory, or that started a
            // short time ago, does not stop.
            Ok(Response::Done) => Ok(()),
            Ok(Response::Refused(cause)) => Err(Stop::Refused(cause)),
            Ok(response) => unexpected("Crash", &response),
        }
    }

    /// Run a statement and discard its rows.
    pub(crate) async fn execute(&mut self, sql: &str) -> Result<Result<(), SqlError>, Stop> {
        self.statement(sql, None).await
    }

    /// Run a statement, and let the server examine its rows. If the rows
    /// show a bug of the database, the command stops.
    pub(crate) async fn check(
        &mut self,
        sql: &str,
        check: Check,
    ) -> Result<Result<(), SqlError>, Stop> {
        self.statement(sql, Some(check)).await
    }

    async fn statement(
        &mut self,
        sql: &str,
        check: Option<Check>,
    ) -> Result<Result<(), SqlError>, Stop> {
        let request = Request::Statement {
            sql: sql.to_string(),
            check,
        };
        match self.call(request).await? {
            Response::Statement(outcome) => {
                self.autocommit = outcome.autocommit;
                match outcome.result {
                    Err(SqlError {
                        kind: ErrorKind::SessionReset,
                        ..
                    }) => Err(Stop::SessionReset),
                    result => Ok(result),
                }
            }
            Response::CheckFailed(cause) => Err(Stop::CheckFailed(cause)),
            Response::NotSetUp => Err(Stop::NotSetUp),
            response => unexpected("Statement", &response),
        }
    }

    async fn call(&mut self, request: Request) -> Result<Response, Stop> {
        match &mut self.transport {
            Transport::Local { server, id } => Ok(server.handle(*id, request).await),
            #[cfg(not(shuttle))]
            Transport::Tcp(client) => client.call(&request).await.map_err(Stop::Disconnected),
        }
    }
}

/// Read the answer to a request that gives no data.
fn done(request: &str, response: Response) -> Result<Result<(), SqlError>, Stop> {
    match response {
        Response::Done => Ok(Ok(())),
        Response::Failed(error) => Ok(Err(error)),
        Response::NotSetUp => Err(Stop::NotSetUp),
        Response::Refused(cause) => Err(Stop::Refused(cause)),
        response => unexpected(request, &response),
    }
}

fn unexpected(request: &str, response: &Response) -> ! {
    panic!("the server gave an answer that the {request} request does not have: {response:?}")
}
