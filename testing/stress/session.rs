//! The side of a session that a test command uses.

use std::fmt;

use turso_stress::sync::Arc;

use crate::protocol::{
    Check, ErrorKind, Request, Response, Setup, SqlError, SqliteCheck, TxMode, Value, Workload,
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
        matches!(self, Stop::Refused(_) | Stop::CheckFailed(_))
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
/// database connection.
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

    /// Ask a server process to stop without a close of the database.
    pub(crate) async fn crash_server(&mut self) -> Result<(), Stop> {
        match self.call(Request::Crash).await {
            // The server stopped, and that ended the connection.
            Err(Stop::Disconnected(_)) => Ok(()),
            Err(stop) => Err(stop),
            // A server that keeps its files in memory does not stop.
            Ok(Response::Done) => Ok(()),
            Ok(Response::Refused(cause)) => Err(Stop::Refused(cause)),
            Ok(response) => unexpected("Crash", &response),
        }
    }

    /// Run a statement and discard its rows.
    pub(crate) async fn execute(&mut self, sql: &str) -> Result<Result<(), SqlError>, Stop> {
        Ok(self.statement(sql, false, None).await?.map(|_| ()))
    }

    /// Run a statement and give its rows. No test command reads rows: the
    /// server examines them. Only the tests of the TCP transport call this
    /// function, and a Shuttle build does not have them.
    #[cfg(all(test, not(shuttle)))]
    pub(crate) async fn query(
        &mut self,
        sql: &str,
    ) -> Result<Result<Vec<Vec<Value>>, SqlError>, Stop> {
        self.statement(sql, true, None).await
    }

    /// Run a statement, and let the server examine its rows. If the rows
    /// show a bug of the database, the command stops.
    pub(crate) async fn check(
        &mut self,
        sql: &str,
        check: Check,
    ) -> Result<Result<(), SqlError>, Stop> {
        Ok(self.statement(sql, false, Some(check)).await?.map(|_| ()))
    }

    async fn statement(
        &mut self,
        sql: &str,
        fetch: bool,
        check: Option<Check>,
    ) -> Result<Result<Vec<Vec<Value>>, SqlError>, Stop> {
        let request = Request::Statement {
            sql: sql.to_string(),
            fetch,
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
