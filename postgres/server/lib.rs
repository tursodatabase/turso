use std::fmt::Debug;
use std::num::NonZero;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use async_trait::async_trait;
use futures::{stream, Sink, SinkExt};
use tokio::net::TcpListener;
use tracing::{error, info};
use turso_core::{ConnectOpts, Database, StatementTimes, Value, WallClockInstant};
use turso_pg::{
    split_statements, sql_parse_error, sqlstate_error, PgConnection, StatementResultKind,
    TransactionState,
};
use turso_pg_parser::cmdtag::CommandTag;
use turso_pg_parser::copy::{parse_copy_to_stdout, CopyToStdout};
use turso_pg_parser::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_PROTOCOL_VIOLATION,
};
use turso_pg_parser::ParseResult;

use pgwire::api::auth::{
    finish_authentication, protocol_negotiation, save_startup_parameters_to_metadata,
    DefaultServerParameterProvider, StartupHandler,
};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{
    send_execution_response, send_query_response, send_ready_for_query, ExtendedQueryHandler,
    SimpleQueryHandler,
};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo,
    QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, PgWireConnectionState, PgWireServerHandlers, Type, DEFAULT_NAME,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::copy::{CopyData, CopyDone, CopyOutResponse};
use pgwire::messages::data::{
    DataRow, FieldDescription, NoData, ParameterDescription, RowDescription,
};
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Describe, Execute, Sync as PgSync, TARGET_TYPE_BYTE_PORTAL,
    TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::{
    EmptyQueryResponse, ErrorResponse, NoticeResponse, ReadyForQuery, TransactionStatus,
};
use pgwire::messages::simplequery::Query;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use pgwire::tokio::process_socket;
use pgwire::types::format::FormatOptions;

pub struct TursoPgServer {
    address: String,
    db_file: String,
    db: Arc<Database>,
    /// The settings that each session connects with, such as the encryption
    /// key.
    connect_opts: ConnectOpts,
    interrupt_count: Arc<AtomicUsize>,
}

impl TursoPgServer {
    /// Every client gets its own connection from `connect`, so session
    /// state such as the current role is not shared between clients.
    pub fn new(
        address: String,
        db_file: String,
        db: Arc<Database>,
        connect_opts: ConnectOpts,
        interrupt_count: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            address,
            db_file,
            db,
            connect_opts,
            interrupt_count,
        }
    }

    pub fn run(&self) -> anyhow::Result<()> {
        let rt = tokio::runtime::Runtime::new()?;
        rt.block_on(self.run_async())
    }

    async fn run_async(&self) -> anyhow::Result<()> {
        let listener = TcpListener::bind(&self.address).await?;
        println!(
            "PostgreSQL server listening on {} (database: {})",
            listener.local_addr()?,
            self.db_file
        );
        self.serve(listener).await
    }

    /// Accepts clients on `listener` until the server is interrupted. Each
    /// client gets its own session, with its own transaction and settings.
    pub async fn serve(&self, listener: TcpListener) -> anyhow::Result<()> {
        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((socket, addr)) => {
                            info!("PostgreSQL client connected from {}", addr);
                            let session = match PgConnection::connect_with(
                                &self.db,
                                self.connect_opts.clone(),
                            ) {
                                Ok(session) => session,
                                Err(e) => {
                                    error!("Error opening a session for {}: {}", addr, e);
                                    continue;
                                }
                            };
                            let factory = Arc::new(TursoPgFactory {
                                handler: Arc::new(TursoPgHandler::new(session.clone())),
                            });
                            tokio::spawn(async move {
                                if let Err(e) = process_socket(socket, None, factory).await {
                                    error!("Error processing connection from {}: {}", addr, e);
                                }
                                if let Err(e) = run_blocking(|| session.close()) {
                                    error!("Error closing the session of {}: {}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            error!("Error accepting connection: {}", e);
                        }
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    println!("\nShutting down PostgreSQL server...");
                    break;
                }
            }

            if self.interrupt_count.load(Ordering::SeqCst) > 0 {
                println!("Shutting down PostgreSQL server...");
                break;
            }
        }

        Ok(())
    }
}

struct TursoPgHandler {
    conn: PgConnection,
    query_parser: Arc<TimedQueryParser>,
    message_times: Arc<MessageTimes>,
}

impl TursoPgHandler {
    fn new(conn: PgConnection) -> Self {
        let message_times = Arc::new(MessageTimes {
            conn: conn.clone(),
            implicit_transaction_start: Mutex::new(None),
        });
        Self {
            conn,
            query_parser: Arc::new(TimedQueryParser {
                message_times: message_times.clone(),
            }),
            message_times,
        }
    }
}

struct TursoPgFactory {
    handler: Arc<TursoPgHandler>,
}

impl PgWireServerHandlers for TursoPgFactory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.handler.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.handler.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::new(UtcOnlyStartupHandler {
            backend_pid: self.handler.conn.backend_pid(),
        })
    }
}

/// Accepts a connection like `NoopHandler`, except when the startup packet
/// asks for a session time zone that the session cannot have.
struct UtcOnlyStartupHandler {
    backend_pid: i32,
}

#[async_trait]
impl StartupHandler for UtcOnlyStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let PgWireFrontendMessage::Startup(startup) = &message {
            // PostgreSQL gives the TimeZone parameter priority over `options`.
            // Refusing any non-UTC zone needs no precedence rule.
            let refused = startup
                .parameters
                .iter()
                .flat_map(|(name, value)| -> Vec<&str> {
                    if name.eq_ignore_ascii_case("timezone") {
                        vec![value.as_str()]
                    } else if name == "options" {
                        time_zones_in_options(value)
                    } else {
                        Vec::new()
                    }
                })
                .find_map(|zone| turso_pg::check_time_zone(zone).err());
            if let Some(error) = refused {
                let mut info = ErrorInfo::new(
                    "FATAL".to_owned(),
                    error.sqlstate.to_string(),
                    error_field_value(&error.message),
                );
                if error.sqlstate == ERRCODE_FEATURE_NOT_SUPPORTED {
                    info.hint = Some(
                        "Set the TimeZone connection parameter to UTC (in psql, PGTZ=UTC). Times with time zone are then shown in UTC."
                            .to_owned(),
                    );
                }
                return Err(PgWireError::UserError(Box::new(info)));
            }
            // The steps of pgwire's `NoopHandler`, with the version of
            // tursopg in place of the version that pgwire gives.
            protocol_negotiation(client, startup).await?;
            save_startup_parameters_to_metadata(client, startup);
            let mut parameters = DefaultServerParameterProvider::default();
            turso_pg::SERVER_VERSION.clone_into(&mut parameters.server_version);
            // The secret key of BackendKeyData authenticates a CancelRequest. tursopg does not
            // support CancelRequest, so the key stays pgwire's default, 0.
            let (_, secret_key) = client.pid_and_secret_key();
            client.set_pid_and_secret_key(self.backend_pid, secret_key);
            finish_authentication(client, &parameters).await?;
        }
        Ok(())
    }
}

/// Every time zone that the `options` startup parameter sets, with
/// `-c TimeZone=x`, `-cTimeZone=x` or `--TimeZone=x`.
fn time_zones_in_options(options: &str) -> Vec<&str> {
    let mut zones = Vec::new();
    let mut words = options.split_whitespace();
    while let Some(word) = words.next() {
        let setting = if word == "-c" {
            words.next()
        } else {
            word.strip_prefix("-c").or_else(|| word.strip_prefix("--"))
        };
        if let Some((name, value)) = setting.and_then(|setting| setting.split_once('=')) {
            if name.eq_ignore_ascii_case("timezone") {
                zones.push(value);
            }
        }
    }
    zones
}

#[async_trait]
impl SimpleQueryHandler for TursoPgHandler {
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let _times = self.message_times.simple_query_received();
        let result = self.run_simple_query(client, query).await;
        finish_query(client, result, false, &self.conn).await
    }

    async fn do_query<C>(&self, _client: &mut C, _query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        unreachable!("on_query runs the statements itself, because a Response has no type modifiers for the row description")
    }
}

impl TursoPgHandler {
    async fn run_simple_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        client.set_state(PgWireConnectionState::QueryInProgress);
        let conn = &self.conn;
        let parse_error =
            |error: turso_pg_parser::ParseError| pg_error(sql_parse_error(error).into());
        turso_pg_parser::parse(&query.query).map_err(parse_error)?;
        let statements = turso_pg_parser::split_statements(&query.query).map_err(parse_error)?;
        if statements.is_empty() {
            client
                .feed(PgWireBackendMessage::EmptyQueryResponse(
                    EmptyQueryResponse::new(),
                ))
                .await?;
        }
        for sql in statements {
            match parse_copy_to_stdout(&sql).map_err(parse_error)? {
                Some(copy) => copy_to_stdout(client, conn, &copy).await?,
                None => {
                    let responses = run_simple_statements(conn, &sql);
                    // A statement can send a warning and then fail.
                    send_warnings(client, conn).await?;
                    for response in responses? {
                        match response {
                            SimpleResponse::Rows(description, mut rows) => {
                                client
                                    .send(PgWireBackendMessage::RowDescription(description))
                                    .await?;
                                send_query_response(client, &mut rows, false).await?
                            }
                            SimpleResponse::Command(tag) => {
                                send_execution_response(client, tag).await?
                            }
                        }
                    }
                }
            }
            client.set_transaction_status(wire_transaction_status(conn));
        }
        client.set_state(PgWireConnectionState::ReadyForQuery);
        send_ready_for_query(client, client.transaction_status()).await
    }
}

/// What the server sends for one statement of a Query message.
enum SimpleResponse {
    Rows(RowDescription, QueryResponse),
    Command(Tag),
}

/// Runs the statements of one Query message string.
fn run_simple_statements(conn: &PgConnection, query: &str) -> PgWireResult<Vec<SimpleResponse>> {
    // A simple query string can hold several statements separated by semicolons.
    let statements = split_statements(query).map_err(pg_error)?;

    let mut responses = Vec::new();
    for sql in &statements {
        let mut stmt = conn.prepare(sql).map_err(pg_error)?;
        let parsed = parse_statement(sql)?;

        let response = if stmt.result_kind() != StatementResultKind::Rows {
            match execute_non_query(&mut stmt, &parsed)? {
                Response::Execution(tag) => SimpleResponse::Command(tag),
                _ => unreachable!("simple queries return query or execution responses"),
            }
        } else {
            let fields = build_field_info(&stmt, &Format::UnifiedText)?;
            let description = row_description(&stmt, &fields)?;
            let Response::Query(rows) = execute_query(&mut stmt, Arc::new(fields))? else {
                unreachable!("a statement that returns rows has a query response")
            };
            SimpleResponse::Rows(description, rows)
        };
        responses.push(response);
    }

    Ok(responses)
}

/// Sends each warning of the statements of `conn` as a NoticeResponse.
async fn send_warnings<C>(client: &mut C, conn: &PgConnection) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    for warning in conn.take_warnings() {
        client
            .feed(PgWireBackendMessage::NoticeResponse(NoticeResponse::new(
                [
                    (b'S', "WARNING"),
                    (b'V', "WARNING"),
                    (b'C', warning.sqlstate.as_str()),
                    (b'M', warning.message),
                ]
                .into_iter()
                .chain(warning.hint.map(|hint| (b'H', hint)))
                .map(|(field, value)| (field, value.to_string()))
                .collect(),
            )))
            .await?;
    }
    Ok(())
}

async fn copy_to_stdout<C>(
    client: &mut C,
    conn: &PgConnection,
    copy: &CopyToStdout,
) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let mut stmt = conn.prepare_copy_to_stdout(copy).map_err(pg_error)?;
    let mut has_row = step_statement(&mut stmt).map_err(pg_error)?;
    let encoder = turso_pg::CopyTextEncoder::new(&stmt);
    let column_count = i16::try_from(stmt.num_columns())
        .map_err(|error| PgWireError::UserError(Box::new(error_info(&error.to_string()))))?;
    client
        .send(PgWireBackendMessage::CopyOutResponse(CopyOutResponse::new(
            0,
            column_count,
            vec![0; stmt.num_columns()],
        )))
        .await?;
    let mut row_count = 0;
    while has_row {
        let mut data = Vec::new();
        encoder
            .encode_row(stmt.row().expect("COPY row is present"), &mut data)
            .map_err(|error| pg_error(error.into()))?;
        client
            .send(PgWireBackendMessage::CopyData(CopyData::new(data.into())))
            .await?;
        row_count += 1;
        has_row = step_statement(&mut stmt).map_err(pg_error)?;
    }
    client
        .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
        .await?;
    send_execution_response(client, Tag::new("COPY").with_rows(row_count)).await
}

#[async_trait]
impl ExtendedQueryHandler for TursoPgHandler {
    type Statement = ParsedSql;
    type QueryParser = TimedQueryParser;

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let _times = self.message_times.extended_message_received();
        let in_transaction_block = !self.conn.inner().get_auto_commit();
        let result = self._on_execute(client, message).await;
        if in_transaction_block && self.conn.inner().get_auto_commit() {
            self.message_times.transaction_ended();
        }
        // PostgreSQL sends a warning before CommandComplete. pgwire sends CommandComplete itself,
        // so the warning comes after it, before ReadyForQuery.
        send_warnings(client, &self.conn).await?;
        finish_query(client, result, true, &self.conn).await
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.message_times.extended_message_received();
        let statement_name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        let Some(statement) = client.portal_store().get_statement(statement_name) else {
            return Err(PgWireError::StatementNotFound(statement_name.to_owned()));
        };
        let portal = Portal::try_new(&message, statement)?;
        client.portal_store().put_portal(Arc::new(portal));
        client
            .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_sync<C>(&self, client: &mut C, _message: PgSync) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.message_times.sync_received();
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                client.transaction_status(),
            )))
            .await?;
        client.flush().await?;
        Ok(())
    }

    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let _times = self.message_times.extended_message_received();
        let result = describe(client, &self.conn, message).await;
        // A statement can add a warning and then fail when Describe prepares it. When Describe
        // succeeds, Execute prepares the statement again and sends the warning. So drop it here:
        // a later message that fails must not send it.
        if result.is_err() {
            send_warnings(client, &self.conn).await?;
        } else {
            self.conn.take_warnings();
        }
        finish_query(client, result, true, &self.conn).await
    }

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn do_query<C>(
        &self,
        _client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let conn = &self.conn;
        let parsed_sql = &portal.statement.statement;
        let query = &parsed_sql.sql;
        if has_no_statements(query)? {
            return Ok(Response::EmptyQuery);
        }

        let mut stmt = conn.prepare(query).map_err(pg_error)?;
        // PostgreSQL computes `'now'::timestamptz` at Parse.
        stmt.check_constants_read_in(parsed_sql.transaction)
            .map_err(pg_error)?;

        // Bind parameters from the portal
        bind_portal_parameters(&mut stmt, portal)?;

        let parsed = parse_statement(query)?;
        if stmt.result_kind() != StatementResultKind::Rows {
            return execute_non_query(&mut stmt, &parsed)
                .map(|response| with_transaction_state(conn, response));
        }

        let header = Arc::new(build_field_info(&stmt, &portal.result_column_format)?);
        execute_query(&mut stmt, header)
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        _target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        unreachable!("on_describe sends the description itself, because a DescribeStatementResponse has no type modifiers")
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        _portal: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        unreachable!("on_describe sends the description itself, because a DescribePortalResponse has no type modifiers")
    }
}

/// Answers Describe of a statement or portal. pgwire's answer cannot carry a column's
/// length and modifier, so the server sends the messages itself.
async fn describe<C>(client: &mut C, conn: &PgConnection, message: Describe) -> PgWireResult<()>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::PortalStore: PortalStore<Statement = ParsedSql>,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
    match message.target_type {
        TARGET_TYPE_BYTE_STATEMENT => {
            let Some(statement) = client.portal_store().get_statement(name) else {
                return Err(PgWireError::StatementNotFound(name.to_owned()));
            };
            send_description(
                client,
                conn,
                &statement.statement.sql,
                &Format::UnifiedText,
                true,
            )
            .await
        }
        TARGET_TYPE_BYTE_PORTAL => {
            let Some(portal) = client.portal_store().get_portal(name) else {
                return Err(PgWireError::PortalNotFound(name.to_owned()));
            };
            let sql = &portal.statement.statement.sql;
            send_description(client, conn, sql, &portal.result_column_format, false).await
        }
        other => Err(PgWireError::InvalidTargetType(other)),
    }
}

/// Answers Describe of `sql`: ParameterDescription when `with_parameters` is true, then the
/// row description, or NoData when there are no rows.
async fn send_description<C>(
    client: &mut C,
    conn: &PgConnection,
    sql: &str,
    format: &Format,
    with_parameters: bool,
) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let stmt = if has_no_statements(sql)? {
        None
    } else {
        Some(conn.prepare(sql).map_err(pg_error)?)
    };
    if with_parameters {
        // The typer infers each parameter's type, as PostgreSQL does: `$1 + 1` makes `$1` int4.
        let types = match &stmt {
            Some(stmt) => turso_pg::TextType::of_parameters(stmt)
                .into_iter()
                .map(|ty| Ok(wire_type(ty.id.0, stmt.connection())?.oid()))
                .collect::<PgWireResult<_>>()?,
            None => vec![],
        };
        client
            .send(PgWireBackendMessage::ParameterDescription(
                ParameterDescription::new(types),
            ))
            .await?;
    }
    let fields = match &stmt {
        Some(stmt) => describe_fields(stmt, format)?,
        None => None,
    };
    match (stmt, fields) {
        (Some(stmt), Some(fields)) => {
            let description = row_description(&stmt, &fields)?;
            client
                .send(PgWireBackendMessage::RowDescription(description))
                .await?;
        }
        _ => {
            client
                .send(PgWireBackendMessage::NoData(NoData::new()))
                .await?
        }
    }
    Ok(())
}

/// The clock of the messages of one session, for the times that
/// `now()` and `statement_timestamp()` report. PostgreSQL takes the time of
/// a statement from the time it received the client message, and an
/// implicit transaction starts with the first message after the previous
/// Sync.
struct MessageTimes {
    conn: PgConnection,
    /// The first extended-protocol message since the last Sync or the end
    /// of a transaction block.
    implicit_transaction_start: Mutex<Option<WallClockInstant>>,
}

impl MessageTimes {
    /// A Query message is a whole implicit transaction.
    fn simple_query_received(&self) -> CommandTimesGuard<'_> {
        let now = self.conn.inner().current_time_wall_clock();
        self.set(StatementTimes {
            statement: now,
            transaction: now,
        })
    }

    fn extended_message_received(&self) -> CommandTimesGuard<'_> {
        let now = self.conn.inner().current_time_wall_clock();
        let transaction = *self
            .implicit_transaction_start
            .lock()
            .expect("the lock is not held across a panic")
            .get_or_insert(now);
        self.set(StatementTimes {
            statement: now,
            transaction,
        })
    }

    fn sync_received(&self) {
        self.transaction_ended();
    }

    /// The next message starts a new transaction, as after COMMIT or
    /// ROLLBACK of a transaction block in PostgreSQL.
    fn transaction_ended(&self) {
        *self
            .implicit_transaction_start
            .lock()
            .expect("the lock is not held across a panic") = None;
    }

    fn set(&self, times: StatementTimes) -> CommandTimesGuard<'_> {
        self.conn.inner().set_command_times(Some(times));
        CommandTimesGuard(&self.conn)
    }
}

/// Clears the times of the message when its handling ends.
struct CommandTimesGuard<'a>(&'a PgConnection);

impl Drop for CommandTimesGuard<'_> {
    fn drop(&mut self) {
        self.0.inner().set_command_times(None);
    }
}

/// Keeps the text of a statement as it is, and starts the implicit
/// transaction at the Parse message when it is the first message since Sync.
struct TimedQueryParser {
    message_times: Arc<MessageTimes>,
}

#[async_trait]
impl QueryParser for TimedQueryParser {
    type Statement = ParsedSql;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Self::Statement>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let _times = self.message_times.extended_message_received();
        Ok(ParsedSql {
            sql: sql.to_owned(),
            transaction: self.message_times.conn.inner().transaction_start(),
        })
    }
}

/// The text of a Parse message, and the start of the transaction of the Parse.
#[derive(Clone, Debug)]
struct ParsedSql {
    sql: String,
    transaction: WallClockInstant,
}

/// Whether `sql` holds only whitespace, semicolons and comments. PostgreSQL
/// answers Describe of such a query with NoData and Execute with
/// EmptyQueryResponse, not an error.
fn has_no_statements(sql: &str) -> PgWireResult<bool> {
    let statements = turso_pg_parser::split_statements(sql)
        .map_err(|error| pg_error(sql_parse_error(error).into()))?;
    Ok(statements.is_empty())
}

/// The fields of an ordinary result set. None for commands and COPY.
fn describe_fields(
    stmt: &turso_pg::Statement,
    format: &Format,
) -> PgWireResult<Option<Vec<FieldInfo>>> {
    if stmt.result_kind() != StatementResultKind::Rows {
        return Ok(None);
    }
    build_field_info(stmt, format).map(Some)
}

fn parse_statement(sql: &str) -> PgWireResult<ParseResult> {
    turso_pg_parser::parse(sql).map_err(|error| pg_error(sql_parse_error(error).into()))
}

/// The result fields that pgwire encodes rows with: the typer's type of each column, or its
/// base type for a domain.
fn build_field_info(stmt: &turso_pg::Statement, format: &Format) -> PgWireResult<Vec<FieldInfo>> {
    let binary = binary_formats(format, stmt.num_columns(), "result column")?;
    let connection = stmt.connection();
    (0..stmt.num_columns())
        .map(|i| {
            let name = stmt.get_column_name(i).into_owned();
            let (oid, _, _) = turso_pg::TextType::of_column(stmt, i)
                .described(connection)
                .map_err(|error| pg_error(error.into()))?;
            let pg_type = wire_type(oid, connection)?;
            let format = if binary[i] {
                FieldFormat::Binary
            } else {
                FieldFormat::Text
            };
            Ok(FieldInfo::new(name, None, None, pg_type, format))
        })
        .collect()
}

/// The RowDescription of `stmt`. pgwire's [FieldInfo] has no type length or modifier, so
/// the server builds the message itself.
fn row_description(
    stmt: &turso_pg::Statement,
    fields: &[FieldInfo],
) -> PgWireResult<RowDescription> {
    let connection = stmt.connection();
    let columns = fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let (oid, length, modifier) = turso_pg::TextType::of_column(stmt, i)
                .described(connection)
                .map_err(|error| pg_error(error.into()))?;
            assert_eq!(
                oid,
                field.datatype().oid(),
                "the field has the type of the column"
            );
            Ok(FieldDescription::new(
                field.name().to_owned(),
                0,
                0,
                oid,
                length,
                modifier,
                field.format().value(),
            ))
        })
        .collect::<PgWireResult<_>>()?;
    Ok(RowDescription::new(columns))
}

/// The wire type for a pg_type oid.
fn wire_type(oid: u32, connection: &turso_core::Connection) -> PgWireResult<Type> {
    turso_pg::client_type(oid, connection).map_err(|error| pg_error(error.into()))
}

/// For each of `count` parameters or result columns, whether the client
/// asked for binary format (code 1) rather than text (code 0).
fn binary_formats(format: &Format, count: usize, kind: &str) -> PgWireResult<Vec<bool>> {
    let codes = match format {
        Format::UnifiedText => return Ok(vec![false; count]),
        Format::UnifiedBinary => return Ok(vec![true; count]),
        Format::Individual(codes) => codes,
    };
    if codes.len() != count {
        let message = format!(
            "bind message has {} {kind} formats but {count} {kind}s",
            codes.len()
        );
        return Err(wire_error(ERRCODE_PROTOCOL_VIOLATION, message));
    }
    codes
        .iter()
        .map(|code| match code {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(wire_error(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("unsupported format code: {code}"),
            )),
        })
        .collect()
}

fn wire_error(sqlstate: turso_pg_parser::SqlState, message: String) -> PgWireError {
    pg_error(sqlstate_error(sqlstate, message, None).into())
}

/// Execute a query that returns rows and build a Query response.
fn execute_query(
    stmt: &mut turso_pg::Statement,
    header: Arc<Vec<FieldInfo>>,
) -> PgWireResult<Response> {
    let mut rows: Vec<PgWireResult<DataRow>> = Vec::new();
    let header_clone = header.clone();
    let text_types = result_text_types(stmt);

    // A schema change committed after prepare re-prepares the statement on
    // its first step. If its result columns changed, the rows no longer match
    // the description, so fail with the error that PostgreSQL gives when the
    // result columns of a prepared statement change, before sending any of
    // them, also when the query returns no rows. A statement that returned no
    // row has already run to its end, so it is not stopped. Stopping one that
    // returned a row rolls back what it wrote, as for any error.
    let has_row = step_statement(stmt).map_err(pg_error)?;
    if !same_result_columns(stmt, &header, &text_types) {
        if has_row {
            stop_statement(stmt)?;
        }
        return Err(wire_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "cached plan must not change result type".to_string(),
        ));
    }

    let connection = stmt.connection().clone();
    let mut encode_failed = false;

    let mut encode_row = |row: &turso_core::Row| -> turso_pg::Result<()> {
        let mut encoder = DataRowEncoder::new(header_clone.clone());
        for (i, val) in row.get_values().enumerate() {
            let format = header_clone[i].format();
            encode_value(&mut encoder, val, format, &text_types[i], &connection).inspect_err(
                |_| {
                    encode_failed = true;
                },
            )?;
        }
        rows.push(encoder.finish());
        Ok(())
    };

    let result = if !has_row {
        Ok(())
    } else {
        encode_row(stmt.row().expect("row should be present"))
            .and_then(|()| run_statement(stmt, &mut encode_row))
    };
    if encode_failed {
        stop_statement(stmt)?;
    }
    result.map_err(pg_error)?;

    let data_stream = stream::iter(rows);
    Ok(Response::Query(QueryResponse::new(header, data_stream)))
}

/// Whether `stmt`, re-prepared or not, still has the result columns that
/// `header` and `text_types` describe. `header` is built by
/// `build_field_info`, so this compares what that function reads.
fn same_result_columns(
    stmt: &turso_pg::Statement,
    header: &[FieldInfo],
    text_types: &[turso_pg::TextType],
) -> bool {
    stmt.num_columns() == header.len()
        && (0..stmt.num_columns()).all(|i| {
            // PostgreSQL compares the column names too, so a renamed column
            // also changes the result. The text type is the column's type and
            // typmod, so ALTER TYPE ... ADD VALUE or RENAME VALUE, which keeps
            // an enum's type, leaves the columns the same.
            stmt.get_column_name(i) == header[i].name()
                && turso_pg::TextType::of_column(stmt, i) == text_types[i]
        })
}

/// The text type of each result column of `stmt`.
fn result_text_types(stmt: &turso_pg::Statement) -> Vec<turso_pg::TextType> {
    (0..stmt.num_columns())
        .map(|i| turso_pg::TextType::of_column(stmt, i))
        .collect()
}

/// Stops `stmt` after a row it returned could not be sent, and rolls back the
/// statement's changes. Resetting the statement instead would commit the rows
/// that an autocommit `INSERT ... RETURNING` has already written.
fn stop_statement(stmt: &mut turso_pg::Statement) -> PgWireResult<()> {
    stmt.interrupt();
    let result = run_statement(stmt, |_| Ok(()));
    match result {
        Err(error) if matches!(error.core_error(), turso_core::LimboError::Interrupt) => Ok(()),
        Err(error) => Err(pg_error(error)),
        Ok(()) => unreachable!("a statement interrupted after returning a row ran to its end"),
    }
}

/// Execute a non-SELECT statement and build an Execution response.
fn execute_non_query(
    stmt: &mut turso_pg::Statement,
    parsed: &ParseResult,
) -> PgWireResult<Response> {
    run_statement(stmt, |_| Ok(())).map_err(pg_error)?;

    let affected = stmt.n_change() as usize;
    // A COMMIT that ended an aborted block performed a rollback; its tag
    // cannot come from the statement text.
    let tag = match stmt.command_tag_override() {
        Some(tag) => Tag::new(tag),
        None => wire_tag(
            stmt.executed_command_tag()
                .unwrap_or_else(|| CommandTag::of(parsed)),
            affected,
        ),
    };
    Ok(Response::Execution(tag))
}

/// Runs `stmt` to its end and gives each row to `on_row`. The run can block on
/// I/O, so it runs inside run_blocking.
#[turso_macros::funnel(id = "pg-nonblocking-step")]
fn run_statement(
    stmt: &mut turso_pg::Statement,
    on_row: impl FnMut(&turso_core::Row) -> turso_pg::Result<()>,
) -> turso_pg::Result<()> {
    run_blocking(|| stmt.run_with_row_callback(on_row))
}

/// Runs `stmt` until its next row and returns true if it returned a row. The
/// run can block on I/O, so it runs inside run_blocking.
#[turso_macros::funnel(id = "pg-nonblocking-step")]
fn step_statement(stmt: &mut turso_pg::Statement) -> turso_pg::Result<bool> {
    run_blocking(|| {
        stmt.run_one_step_blocking(|| Ok(()), || Ok(()))
            .map(|row| row.is_some())
    })
}

fn wire_tag(tag: CommandTag, affected_rows: usize) -> Tag {
    match tag {
        // INSERT also reports the OID of the inserted row, which is always 0
        // because tables have no OIDs.
        CommandTag::Insert => Tag::new(tag.name()).with_oid(0).with_rows(affected_rows),
        _ if tag.has_row_count() => Tag::new(tag.name()).with_rows(affected_rows),
        _ => Tag::new(tag.name()),
    }
}

/// Reflect the session's transaction state onto the wire protocol: pgwire
/// derives the ReadyForQuery status byte from TransactionStart and
/// TransactionEnd responses, so report which side of a transaction block the
/// statement left the session on.
fn with_transaction_state(conn: &PgConnection, response: Response) -> Response {
    let Response::Execution(tag) = response else {
        return response;
    };
    match conn.transaction_state() {
        TransactionState::Idle => Response::TransactionEnd(tag),
        TransactionState::Active | TransactionState::Aborted => Response::TransactionStart(tag),
    }
}

/// The ReadyForQuery status byte for the session's current transaction
/// state: 'I' idle, 'T' in a transaction block, 'E' in a failed one.
fn wire_transaction_status(conn: &PgConnection) -> TransactionStatus {
    match conn.transaction_state() {
        TransactionState::Idle => TransactionStatus::Idle,
        TransactionState::Active => TransactionStatus::Transaction,
        TransactionState::Aborted => TransactionStatus::Error,
    }
}

/// Binds a portal's parameters to a prepared statement, as PostgreSQL's Bind does: text
/// values go through the type's input function, binary values through its receive function.
///
/// PostgreSQL parameters ($1, $2, ...) map to portal parameters 0, 1, ...
/// The bytecode compiler may allocate internal parameter indices in a different
/// order than the $N numbering (e.g. if $2 appears before $1 in the SQL), so we
/// look up each parameter's internal index by name.
fn bind_portal_parameters<S: Clone>(
    stmt: &mut turso_pg::Statement,
    portal: &Portal<S>,
) -> PgWireResult<()> {
    let binary = binary_formats(
        &portal.parameter_format,
        portal.parameter_len(),
        "parameter",
    )?;
    let types = turso_pg::TextType::of_parameters(stmt);
    for (i, (bytes, binary)) in portal.parameters.iter().zip(binary).enumerate() {
        // Portal parameter i corresponds to PostgreSQL $N where N = i + 1.
        // Look up the internal index that the bytecode compiler assigned to $N.
        let pg_param_name = format!("${}", i + 1);
        let idx = stmt
            .parameter_index(&pg_param_name)
            .unwrap_or_else(|| NonZero::new(i + 1).expect("parameter index must be non-zero"));
        let ty = types.get(idx.get() - 1).copied();
        // FIXME(pg-typer-hooks): PostgreSQL types the statement with the types that Parse
        // declares. The typer cannot take them, so a different declared type is refused.
        let declared = portal
            .statement
            .parameter_types
            .get(i)
            .and_then(|declared| declared.as_ref())
            .map(Type::oid)
            .filter(|oid| *oid != 0);
        if let (Some(declared), Some(ty)) = (declared, ty) {
            if declared != ty.id.0 {
                return Err(wire_error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!(
                        "parameter ${} is declared with a type that is not the type that the statement gives it; this is not supported",
                        i + 1
                    ),
                ));
            }
        }
        match bytes {
            None => stmt.bind_at(idx, Value::Null),
            Some(bytes) if binary => stmt.bind_binary_at(idx, bytes),
            Some(bytes) => {
                let text = std::str::from_utf8(bytes).map_err(|_| {
                    wire_error(
                        turso_pg_parser::errcodes::ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
                        "invalid byte sequence for encoding \"UTF8\"".to_string(),
                    )
                })?;
                stmt.bind_at(idx, Value::build_text(text.to_owned()))
            }
        }
        .map_err(pg_error)?;
    }
    Ok(())
}

/// Writes `val` in the client's format, with the type's output or send function.
fn encode_value(
    encoder: &mut DataRowEncoder,
    val: &Value,
    format: FieldFormat,
    text_type: &turso_pg::TextType,
    connection: &Arc<turso_core::Connection>,
) -> turso_core::Result<()> {
    let written = match format {
        FieldFormat::Text => {
            let text = turso_pg::value_text(val, text_type, connection)?;
            // pgwire writes a string as is for Type::TEXT.
            encoder.encode_field_with_type_and_format(
                &text.as_deref(),
                &Type::TEXT,
                FieldFormat::Text,
                &FormatOptions::default(),
            )
        }
        FieldFormat::Binary => {
            let bytes = turso_pg::value_binary(val, text_type, connection)?;
            // pgwire writes a byte slice as it is for Type::BYTEA.
            encoder.encode_field_with_type_and_format(
                &bytes.as_deref(),
                &Type::BYTEA,
                FieldFormat::Binary,
                &FormatOptions::default(),
            )
        }
    };
    written.map_err(|e| turso_core::LimboError::InternalError(e.to_string()))
}

fn error_info(message: &str) -> ErrorInfo {
    ErrorInfo::new(
        "ERROR".to_owned(),
        "XX000".to_owned(),
        error_field_value(message),
    )
}

/// ErrorResponse fields are NUL-terminated strings, so a NUL inside a value
/// would end the field early and the client would read the rest as more
/// fields. PostgreSQL fills these fields from C strings, which also end at
/// the first NUL, so cut the value there.
fn error_field_value(value: &str) -> String {
    match value.find('\0') {
        Some(end) => value[..end].to_owned(),
        None => value.to_owned(),
    }
}

fn pg_error(error: turso_pg::Error) -> PgWireError {
    PgWireError::ApiError(Box::new(error))
}

async fn finish_query<C>(
    client: &mut C,
    result: PgWireResult<()>,
    wait_for_sync: bool,
    conn: &PgConnection,
) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if result.is_err() {
        // Any error inside a transaction block aborts the block, as in PostgreSQL.
        conn.abort_transaction_block_on_error();
    }
    let Err(PgWireError::ApiError(error)) = result else {
        return result;
    };
    let error = match error.downcast::<turso_pg::Error>() {
        Ok(error) => error,
        Err(error) => return Err(PgWireError::ApiError(error)),
    };
    let mut fields = vec![
        (b'S', "ERROR".to_string()),
        (b'C', error.sqlstate.to_string()),
        (b'M', error_field_value(&error.message)),
    ];
    for (tag, value) in [
        (b'D', &error.detail),
        (b'H', &error.hint),
        (b't', &error.table_name),
        (b'c', &error.column_name),
        (b'n', &error.constraint_name),
    ] {
        if let Some(value) = value {
            fields.push((tag, error_field_value(value)));
        }
    }
    client
        .send(PgWireBackendMessage::ErrorResponse(ErrorResponse::new(
            fields,
        )))
        .await?;
    let status = wire_transaction_status(conn);
    client.set_transaction_status(status);
    if wait_for_sync {
        client.set_state(PgWireConnectionState::AwaitingSync);
    } else {
        client.set_state(PgWireConnectionState::ReadyForQuery);
        client
            .feed(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                status,
            )))
            .await?;
    }
    client.flush().await?;
    Ok(())
}

/// Runs synchronous work, such as a statement, from an async handler. On a
/// multi-thread runtime, block_in_place lets tokio move the other tasks of
/// this worker to a different thread meanwhile. block_in_place panics on a
/// current-thread runtime, so there the work runs in place.
fn run_blocking<R>(work: impl FnOnce() -> R) -> R {
    let flavor = tokio::runtime::Handle::try_current().map(|handle| handle.runtime_flavor());
    match flavor {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_pg_parser::errcodes::{
        ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_TEXT_REPRESENTATION,
    };

    use turso_pg_client::{BackendEvent, ConnParams, PgConn};

    /// Runs `SELECT * FROM t` prepared on t(x int, y int) after another
    /// connection runs `ddl`.
    fn select_after_schema_change(ddl: &[&str]) -> PgWireResult<Response> {
        query_after_schema_change("SELECT * FROM t", ddl)
    }

    /// Runs `query` prepared on t(x int, y int) with one row after another
    /// connection runs `ddl`. The server prepares the SQL again for each
    /// query, so this is the window between that prepare and the first step
    /// that a concurrent schema change hits.
    fn query_after_schema_change(query: &str, ddl: &[&str]) -> PgWireResult<Response> {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let a = PgConnection::connect(&db).unwrap();
        let b = PgConnection::connect(&db).unwrap();
        a.execute("CREATE TABLE t(x int, y int)").unwrap();
        a.execute("INSERT INTO t VALUES (1, 2)").unwrap();
        let mut stmt = a.prepare(query).unwrap();
        let header = Arc::new(build_field_info(&stmt, &Format::UnifiedText).unwrap());
        for sql in ddl {
            b.execute(sql).unwrap();
        }
        execute_query(&mut stmt, header)
    }

    /// Another connection adds a column between prepare and the first step.
    #[test]
    fn column_added_between_prepare_and_run() {
        let Err(error) = select_after_schema_change(&["ALTER TABLE t ADD COLUMN z int"]) else {
            panic!("rows of the old shape after ADD COLUMN");
        };
        assert_eq!(sqlstate(error), ERRCODE_FEATURE_NOT_SUPPORTED);
    }

    /// The column count stays the same, but a column changes type.
    #[test]
    fn column_type_changed_between_prepare_and_run() {
        let Err(error) = select_after_schema_change(&[
            "ALTER TABLE t DROP COLUMN y",
            "ALTER TABLE t ADD COLUMN y text",
            "UPDATE t SET y = 'abc'",
        ]) else {
            panic!("text rows under an int4 description");
        };
        assert_eq!(sqlstate(error), ERRCODE_FEATURE_NOT_SUPPORTED);
    }

    /// A schema change that leaves the result columns alone still runs.
    #[test]
    fn unrelated_schema_change_between_prepare_and_run() {
        assert!(select_after_schema_change(&["CREATE TABLE u(a int)"]).is_ok());
    }

    /// A rename keeps the column count and types, but PostgreSQL compares
    /// the names too.
    #[test]
    fn column_renamed_between_prepare_and_run() {
        let Err(error) = select_after_schema_change(&["ALTER TABLE t RENAME COLUMN y TO yy"])
        else {
            panic!("rows under the old column name after RENAME COLUMN");
        };
        assert_eq!(sqlstate(error), ERRCODE_FEATURE_NOT_SUPPORTED);
    }

    /// PostgreSQL fails also when the query returns no rows.
    #[test]
    fn column_added_between_prepare_and_run_without_rows() {
        let Err(error) =
            select_after_schema_change(&["DELETE FROM t", "ALTER TABLE t ADD COLUMN z int"])
        else {
            panic!("no rows under the old description after ADD COLUMN");
        };
        assert_eq!(sqlstate(error), ERRCODE_FEATURE_NOT_SUPPORTED);
    }

    /// An autocommit `INSERT ... RETURNING` stopped by the error writes
    /// nothing.
    #[test]
    fn insert_returning_stopped_by_a_column_change_writes_nothing() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let a = PgConnection::connect(&db).unwrap();
        let b = PgConnection::connect(&db).unwrap();
        a.execute("CREATE TABLE r(x int, y int)").unwrap();
        let mut stmt = a
            .prepare("INSERT INTO r (x, y) VALUES (1, 2) RETURNING *")
            .unwrap();
        let header = Arc::new(build_field_info(&stmt, &Format::UnifiedText).unwrap());
        b.execute("ALTER TABLE r ADD COLUMN z int").unwrap();
        let Err(error) = execute_query(&mut stmt, header) else {
            panic!("rows of the old shape after ADD COLUMN");
        };
        assert_eq!(sqlstate(error), ERRCODE_FEATURE_NOT_SUPPORTED);
        drop(stmt);
        let mut count = a.prepare("SELECT count(*) FROM r").unwrap();
        assert!(step_statement(&mut count).unwrap());
        let row = count.row().unwrap();
        assert_eq!(
            row.get_values().next().map(|v| v.to_string()),
            Some("0".into())
        );
    }

    /// Re-preparing after a schema change that leaves the result columns
    /// alone gives the same column names, also when the names come from
    /// expressions, aliases or a join.
    #[test]
    fn unrelated_schema_change_keeps_column_names() {
        for query in [
            "SELECT x + 1, y AS b, x::text, 'lit', NULL FROM t",
            "SELECT t.x, t2.y FROM t JOIN t t2 ON t.x = t2.x",
            "SELECT x, x, upper('a') FROM t WHERE false",
        ] {
            let result = query_after_schema_change(
                query,
                &["CREATE TABLE u(a int)", "ALTER TABLE t ADD COLUMN z int"],
            );
            assert!(result.is_ok(), "{query}: {:?}", result.err().map(sqlstate));
        }
    }

    /// ALTER TYPE ... ADD VALUE and RENAME VALUE give an enum a new output
    /// function but leave its columns alone, so the query still runs, and
    /// writes the labels as they are now.
    #[test]
    fn enum_value_changed_between_prepare_and_run() {
        use futures::StreamExt;

        let cases: [(&[&str], &[&str]); 2] = [
            (
                &[
                    "ALTER TYPE mood ADD VALUE 'happy'",
                    "INSERT INTO e VALUES ('happy')",
                ],
                &["ok", "happy"],
            ),
            (&["ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'"], &["fine"]),
        ];
        for (ddl, labels) in cases {
            let (_io, db) = turso_pg::open_database(
                ":memory:",
                None,
                turso_pg::OpenFlags::default(),
                turso_pg::DatabaseOpts::new(),
            )
            .unwrap();
            let a = PgConnection::connect(&db).unwrap();
            let b = PgConnection::connect(&db).unwrap();
            a.execute("CREATE TYPE mood AS ENUM ('sad', 'ok')").unwrap();
            a.execute("CREATE TABLE e(m mood)").unwrap();
            a.execute("INSERT INTO e VALUES ('ok')").unwrap();
            let mut stmt = a.prepare("SELECT m FROM e").unwrap();
            let header = Arc::new(build_field_info(&stmt, &Format::UnifiedText).unwrap());
            for sql in ddl {
                b.execute(sql).unwrap();
            }
            let result = execute_query(&mut stmt, header);
            let Ok(Response::Query(mut result)) = result else {
                panic!("{ddl:?}: {:?}", result.err().map(sqlstate));
            };
            let rows = futures::executor::block_on(result.data_rows().collect::<Vec<_>>());
            // Each row has one column: its length, then its text.
            let texts: Vec<&[u8]> = rows
                .iter()
                .map(|row| &row.as_ref().unwrap().data[4..])
                .collect();
            let expected: Vec<&[u8]> = labels.iter().map(|label| label.as_bytes()).collect();
            assert_eq!(texts, expected, "{ddl:?}");
        }
    }

    #[test]
    fn error_response_fields_end_at_nul() {
        assert_eq!(
            error_field_value("unrecognized configuration parameter \"nodot\0Dinjected"),
            "unrecognized configuration parameter \"nodot"
        );
        // SQL cannot put a NUL in an error message: chr(0) fails, as in PostgreSQL 18.7.
        let (mut client, _conn) = copy_test_client();
        let events = client
            .simple_query("SELECT set_config('nodot' || chr(0) || 'Dinjected detail', 'x', false)")
            .unwrap();
        let fields = events
            .iter()
            .find_map(|event| match event {
                BackendEvent::ErrorResponse(fields) => Some(fields),
                _ => None,
            })
            .unwrap_or_else(|| panic!("{events:?}"));
        assert_eq!(
            fields.get(&b'M').map(String::as_str),
            Some("null character not permitted"),
            "{fields:?}"
        );
        assert_eq!(fields.get(&b'C').map(String::as_str), Some("54000"));
        assert!(!fields.contains_key(&b'D'), "{fields:?}");
        assert!(
            matches!(events.last(), Some(BackendEvent::ReadyForQuery(_))),
            "{events:?}"
        );
    }

    #[test]
    fn command_results_send_no_rows_and_still_apply_transaction_state() {
        let (mut client, _) = copy_test_client();
        client
            .simple_query("CREATE TABLE command_results (v INT)")
            .unwrap();
        let messages = query_messages(&mut client,
            "BEGIN; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY; LOCK TABLE command_results IN ACCESS SHARE MODE");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"CCCZ");
        assert_eq!(messages.last().unwrap().1, b"T");
        let messages = query_messages(&mut client, "INSERT INTO command_results VALUES (1)");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"EZ");
        assert_eq!(messages.last().unwrap().1, b"E");
        let messages = query_messages(&mut client, "COMMIT");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"CZ");
        assert_eq!(messages[0].1, b"ROLLBACK\0");
        assert_eq!(messages.last().unwrap().1, b"I");
        let messages = query_messages(&mut client, "SELECT v FROM command_results WHERE false");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"TCZ");
    }

    #[test]
    fn copy_to_stdout_sends_text_in_statement_order() {
        let (mut client, conn) = copy_test_client();
        let events = client
            .simple_query(
                r#"CREATE TABLE "A""B;C" (id INT, value TEXT, active BOOLEAN, data BYTEA);
                   INSERT INTO "A""B;C" VALUES
                     (7, E'one\ttwo\nthree\rfour\b\f\013\\N', true, NULL),
                     (9, '', false, NULL), (11, NULL, NULL, NULL);"#,
            )
            .unwrap();
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, BackendEvent::ErrorResponse(_))),
            "{events:?}"
        );
        for (id, bytes) in [(7, vec![0, 255]), (11, Vec::new())] {
            let mut stmt = conn
                .prepare(r#"UPDATE "A""B;C" SET data = $1 WHERE id = $2"#)
                .unwrap();
            stmt.bind_at(NonZero::new(1).unwrap(), Value::from_slice(&bytes).unwrap())
                .unwrap();
            stmt.bind_at(NonZero::new(2).unwrap(), Value::from_i64(id))
                .unwrap();
            stmt.run_ignore_rows().unwrap();
        }
        let messages = query_messages(
            &mut client,
            r#"SELECT 41; /* export */ COPY public."A""B;C" (value, id, active, data) TO stdout (FORMAT text); SELECT 43"#,
        );
        let tags: Vec<_> = messages.iter().map(|message| message.0).collect();
        let errors: Vec<_> = messages
            .iter()
            .filter(|m| m.0 == b'E')
            .map(|m| String::from_utf8_lossy(&m.1))
            .collect();
        assert_eq!(tags, b"TDCHdddcCTDCZ", "{errors:?}");
        assert_eq!(messages[3].1, [0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(
            messages[4].1,
            b"one\\ttwo\\nthree\\rfour\\b\\f\\v\\\\N\t7\tt\t\\\\x00ff\n"
        );
        assert_eq!(messages[5].1, b"\t9\tf\t\\N\n");
        assert_eq!(messages[6].1, b"\\N\t11\t\\N\t\\\\x\n");
        assert_eq!(messages[8].1, b"COPY 3\0");
        assert_eq!(messages.last().unwrap().1, b"I");
    }

    #[test]
    fn copy_to_stdout_handles_empty_tables_and_transactions() {
        let (mut client, _) = copy_test_client();
        client
            .simple_query("CREATE TABLE empty_table (id INT)")
            .unwrap();
        let messages = query_messages(&mut client, "BEGIN; COPY empty_table TO STDOUT");
        let tags: Vec<_> = messages.iter().map(|message| message.0).collect();
        assert_eq!(tags, b"CHcCZ");
        assert_eq!(messages[3].1, b"COPY 0\0");
        assert_eq!(messages[4].1, b"T");
        let messages = query_messages(&mut client, "COMMIT");
        assert_eq!(messages.last().unwrap().1, b"I");
        let messages = query_messages(&mut client, "BEGIN; COPY missing TO STDOUT; COMMIT");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"CEZ");
        assert_eq!(messages.last().unwrap().1, b"E");
        let messages = query_messages(&mut client, "ROLLBACK");
        assert_eq!(messages.last().unwrap().1, b"I");
        for sql in ["", "; ;", "-- no statement"] {
            let messages = query_messages(&mut client, sql);
            assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"IZ");
        }
    }

    #[test]
    fn copy_to_stdout_reports_errors_without_running_later_statements() {
        let (mut client, _conn) = copy_test_client();
        client
            .simple_query("CREATE TABLE items (id INT); INSERT INTO items VALUES (7)")
            .unwrap();
        // FIXME(pg-views): tursopg refuses CREATE VIEW. In PostgreSQL 18.7 the COPY of a view
        // fails with 42809 "cannot copy from view".
        let messages = query_messages(&mut client, "CREATE VIEW item_view AS SELECT id FROM items");
        assert_eq!(
            messages.iter().map(|m| m.0).collect::<Vec<_>>(),
            b"EZ",
            "{messages:?}"
        );
        assert!(
            String::from_utf8_lossy(&messages[0].1).contains("0A000"),
            "{messages:?}"
        );
        for sql in [
            // FIXME(pg-copy): PostgreSQL writes CSV; see parse_copy_to_stdout.
            "COPY items TO STDOUT (FORMAT csv); DELETE FROM items",
            "COPY items TO ''; DELETE FROM items",
            "COPY items (missing) TO STDOUT; DELETE FROM items",
            "COPY missing TO STDOUT; DELETE FROM items",
            "COPY items (id, id) TO STDOUT; DELETE FROM items",
            "COPY items (rowid) TO STDOUT; DELETE FROM items",
            "INSERT INTO items VALUES (99); COPY items TO STDOUT WHERE id > 0",
        ] {
            let messages = query_messages(&mut client, sql);
            assert_eq!(
                messages.iter().map(|m| m.0).collect::<Vec<_>>(),
                b"EZ",
                "{sql}: {messages:?}"
            );
            assert_eq!(messages.last().unwrap().1, b"I");
        }
        let messages = query_messages(&mut client, "COPY items TO STDOUT");
        assert_eq!(messages[1].1, b"7\n");
        assert_eq!(messages[3].1, b"COPY 1\0");
    }

    #[test]
    fn copy_to_stdout_uses_the_schema_and_search_path() {
        let (mut client, conn) = copy_test_client();
        conn.execute(
            r#"CREATE SCHEMA other;
               CREATE TABLE public.items (id INT);
               INSERT INTO public.items VALUES (7);
               CREATE TABLE other.items (id INT, "Text Value" TEXT);
               INSERT INTO other.items VALUES (19, 'São Paulo');"#,
        )
        .unwrap();
        client
            .simple_query("SET search_path TO other, public")
            .unwrap();
        let messages = query_messages(&mut client, r#"COPY items ("Text Value", id) TO STDOUT"#);
        assert_eq!(messages[1].1, "São Paulo\t19\n".as_bytes());
        let messages = query_messages(&mut client, "COPY public.items TO STDOUT");
        assert_eq!(messages[1].1, b"7\n");
        conn.execute("DROP TABLE other.items").unwrap();
        // FIXME(pg-views): tursopg refuses CREATE VIEW. In PostgreSQL 18.7 a view other.items
        // first in the search path makes COPY fail with 42809 "cannot copy from view".
        let messages = query_messages(&mut client, "CREATE VIEW other.items AS SELECT 23 AS id");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"EZ");
        assert!(
            String::from_utf8_lossy(&messages[0].1).contains("0A000"),
            "{messages:?}"
        );
        let messages = query_messages(&mut client, "COPY items TO STDOUT");
        assert_eq!(messages[1].1, b"7\n");
        client
            .simple_query("SELECT set_config('search_path', '', false)")
            .unwrap();
        let messages = query_messages(&mut client, "COPY items TO STDOUT");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"EZ");
    }

    #[test]
    fn copy_to_stdout_sends_rows_before_a_later_read_error() {
        let (mut client, conn) = copy_test_client();
        conn.execute(
            "CREATE TABLE items (id INT);
             WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 10000)
             INSERT INTO items SELECT n FROM numbers",
        )
        .unwrap();
        let steps = AtomicUsize::new(0);
        conn.inner().set_progress_handler(
            1,
            Some(Box::new(move || {
                steps.fetch_add(1, Ordering::SeqCst) > 1000
            })),
        );
        let messages = query_messages(&mut client, "COPY items TO STDOUT; DELETE FROM items");
        conn.inner().set_progress_handler(0, None);
        assert_eq!(messages[0].0, b'H', "{messages:?}");
        let rows: Vec<_> = messages.iter().filter(|m| m.0 == b'd').collect();
        assert!(!rows.is_empty());
        assert!(rows.len() < 10000);
        assert_eq!(rows[0].1, b"1\n");
        assert_eq!(messages[messages.len() - 2].0, b'E');
        assert_eq!(messages.last().unwrap().1, b"I");
        assert!(!messages.iter().any(|m| matches!(m.0, b'c' | b'C')));
        let messages = query_messages(&mut client, "SELECT count(*) FROM items");
        assert_eq!(
            turso_pg_client::parse_data_row(&messages[1].1).unwrap(),
            vec![Some("10000".to_owned())]
        );
    }

    fn copy_test_client() -> (PgConn, PgConnection) {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new().with_attach(true),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        let handler = Arc::new(TursoPgHandler::new(conn.clone()));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let listener = TcpListener::from_std(listener).unwrap();
                    let (socket, _) = listener.accept().await.unwrap();
                    process_socket(socket, None, Arc::new(TursoPgFactory { handler }))
                        .await
                        .unwrap();
                });
        });
        let client = PgConn::connect(
            &ConnParams {
                host: address.ip().to_string(),
                port: address.port(),
                user: "turso".to_owned(),
                password: None,
                database: "main".to_owned(),
            },
            &[],
        )
        .unwrap();
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        (client, conn)
    }

    #[test]
    fn server_side_parse_errors_abort_the_block_on_the_wire() {
        // A syntax error fails the server's own parse of the query string and
        // never reaches PgConnection::prepare, but it is still an error
        // inside the transaction block: later statements must get 25P02 and
        // COMMIT must roll the block back.
        let (mut client, _) = copy_test_client();
        query_messages(&mut client, "CREATE TABLE d1 (x INT)");
        query_messages(&mut client, "BEGIN");
        query_messages(&mut client, "INSERT INTO d1 VALUES (1)");
        let messages = query_messages(&mut client, "SELCT 1");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"EZ");
        assert_eq!(messages.last().unwrap().1, b"E");
        let messages = query_messages(&mut client, "SELECT 'after'");
        assert_eq!(messages.iter().map(|m| m.0).collect::<Vec<_>>(), b"EZ");
        assert!(
            String::from_utf8_lossy(&messages[0].1).contains("25P02"),
            "{messages:?}"
        );
        let messages = query_messages(&mut client, "COMMIT");
        assert_eq!(messages[0].1, b"ROLLBACK\0");
        assert_eq!(messages.last().unwrap().1, b"I");
        let messages = query_messages(&mut client, "SELECT count(*) FROM d1");
        assert_eq!(messages[1].1, b"\0\x01\0\0\0\x010");
    }

    fn query_messages(client: &mut PgConn, sql: &str) -> Vec<(u8, Vec<u8>)> {
        client.send_query(sql).unwrap();
        let mut messages = Vec::new();
        loop {
            let message = client.read_message().unwrap();
            let done = message.0 == b'Z';
            messages.push(message);
            if done {
                return messages;
            }
        }
    }

    #[test]
    fn binary_numbers_follow_the_column_type() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute("CREATE TABLE t (i int, b bigint, s smallint)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (42, 42, 42)").unwrap();
        // Each field is a 4-byte length followed by the value.
        for (sql, expected_type, binary, text) in [
            (
                "SELECT 42::int4",
                Type::INT4,
                &b"\0\0\0\x04\0\0\0\x2a"[..],
                &b"\0\0\0\x0242"[..],
            ),
            (
                "SELECT -1::int4",
                Type::INT4,
                b"\0\0\0\x04\xff\xff\xff\xff",
                b"\0\0\0\x02-1",
            ),
            (
                "SELECT 42::int2",
                Type::INT2,
                b"\0\0\0\x02\0\x2a",
                b"\0\0\0\x0242",
            ),
            (
                "SELECT s FROM t",
                Type::INT2,
                b"\0\0\0\x02\0\x2a",
                b"\0\0\0\x0242",
            ),
            (
                "SELECT i FROM t",
                Type::INT4,
                b"\0\0\0\x04\0\0\0\x2a",
                b"\0\0\0\x0242",
            ),
            (
                "SELECT b FROM t",
                Type::INT8,
                b"\0\0\0\x08\0\0\0\0\0\0\0\x2a",
                b"\0\0\0\x0242",
            ),
            (
                "SELECT 9000000000::int8",
                Type::INT8,
                b"\0\0\0\x08\0\0\0\x02\x18\x71\x1a\0",
                b"\0\0\0\x0a9000000000",
            ),
            (
                "SELECT int8(9000000000)",
                Type::INT8,
                b"\0\0\0\x08\0\0\0\x02\x18\x71\x1a\0",
                b"\0\0\0\x0a9000000000",
            ),
            (
                "SELECT 1.5::float8",
                Type::FLOAT8,
                b"\0\0\0\x08\x3f\xf8\0\0\0\0\0\0",
                b"\0\0\0\x031.5",
            ),
            ("SELECT true", Type::BOOL, b"\0\0\0\x01\x01", b"\0\0\0\x01t"),
            // Text format gives the name of the relation, binary the oid.
            (
                "SELECT 'pg_class'::regclass",
                Type::REGCLASS,
                b"\0\0\0\x04\0\0\x04\xeb",
                b"\0\0\0\x08pg_class",
            ),
            (
                "SELECT typinput AS f FROM pg_type WHERE typname = 'int4'",
                Type::REGPROC,
                b"\0\0\0\x04\0\0\0\x2a",
                b"\0\0\0\x06int4in",
            ),
            (
                "SELECT 'int4'::regtype",
                Type::REGTYPE,
                b"\0\0\0\x04\0\0\0\x17",
                b"\0\0\0\x07integer",
            ),
            (
                "SELECT count(*) FROM t",
                Type::INT8,
                b"\0\0\0\x08\0\0\0\0\0\0\0\x01",
                b"\0\0\0\x011",
            ),
            (
                "SELECT sum(i) FROM t",
                Type::INT8,
                b"\0\0\0\x08\0\0\0\0\0\0\0\x2a",
                b"\0\0\0\x0242",
            ),
            (
                "SELECT mod(i, 5) FROM t",
                Type::INT4,
                b"\0\0\0\x04\0\0\0\x02",
                b"\0\0\0\x012",
            ),
            (
                "SELECT sqrt(i) FROM t",
                Type::FLOAT8,
                b"\0\0\0\x08\x40\x19\xec\x47\x4a\x26\x12\x64",
                b"\0\0\0\x106.48074069840786",
            ),
            // sum(int8) and int4 UNION numeric return numeric. Binary numeric is base-10000 digits.
            (
                "SELECT sum(9007199254740993::int8)",
                Type::NUMERIC,
                b"\0\0\0\x10\0\x04\0\x03\0\0\0\0\x23\x2f\x07\xc8\x15\x62\x03\xe1",
                b"\0\0\0\x109007199254740993",
            ),
            (
                "SELECT 1 UNION ALL SELECT 12.5",
                Type::NUMERIC,
                b"\0\0\0\x0a\0\x01\0\0\0\0\0\0\0\x01",
                b"\0\0\0\x011",
            ),
            // Binary timestamptz is microseconds since 2000-01-01 00:00 UTC.
            (
                "SELECT CAST('2024-01-05 10:00+00' AS timestamptz)",
                Type::TIMESTAMPTZ,
                b"\0\0\0\x08\0\x02\xb1\x2e\xae\x0b\x28\0",
                b"\0\0\0\x162024-01-05 10:00:00+00",
            ),
            (
                "SELECT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
                Type::UUID,
                b"\0\0\0\x10\xa0\xee\xbc\x99\x9c\x0b\x4e\xf8\xbb\x6d\x6b\xb9\xbd\x38\x0a\x11",
                b"\0\0\0\x24a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            ),
            // json_each() returns a json value column. Binary json is its text.
            (
                "SELECT value FROM json_each('{\"a\":\"s\"}')",
                Type::JSON,
                b"\0\0\0\x03\"s\"",
                b"\0\0\0\x03\"s\"",
            ),
            (
                "SELECT coalesce(NULL::float8, 1)",
                Type::FLOAT8,
                b"\0\0\0\x08\x3f\xf0\0\0\0\0\0\0",
                b"\0\0\0\x011",
            ),
            // The binary format of json is its text, and that of jsonb is
            // the version byte 1 and then its text.
            (
                "SELECT '{\"a\":{\"b\":1}}'::json -> 'a'",
                Type::JSON,
                b"\0\0\0\x07{\"b\":1}",
                b"\0\0\0\x07{\"b\":1}",
            ),
            (
                "SELECT '{\"a\":{\"b\":1}}'::jsonb -> 'a'",
                Type::JSONB,
                b"\0\0\0\x09\x01{\"b\": 1}",
                b"\0\0\0\x08{\"b\": 1}",
            ),
        ] {
            for (format, expected) in [(Format::UnifiedBinary, binary), (Format::UnifiedText, text)]
            {
                let mut stmt = conn.prepare(sql).unwrap();
                let fields = Arc::new(build_field_info(&stmt, &format).unwrap());
                assert_eq!(*fields[0].datatype(), expected_type, "{sql}");
                let rows = stmt.run_collect_rows().unwrap();
                let mut encoder = DataRowEncoder::new(fields.clone());
                encode_value(
                    &mut encoder,
                    &rows[0][0],
                    fields[0].format(),
                    &turso_pg::TextType::of_column(&stmt, 0),
                    stmt.connection(),
                )
                .unwrap();
                assert_eq!(&encoder.finish().unwrap().data[..], expected, "{sql}");
            }
        }
        // A value that the type int4 cannot hold fails, as in PostgreSQL 18.7.
        let mut stmt = conn.prepare("SELECT abs(i) * 100000000 FROM t").unwrap();
        let fields = Arc::new(build_field_info(&stmt, &Format::UnifiedBinary).unwrap());
        let Err(error) = execute_query(&mut stmt, fields) else {
            panic!("no error");
        };
        assert_eq!(sqlstate(error), "22003");
    }

    #[test]
    fn binary_format_codes_and_parameters() {
        let conn = memory_connection();
        let codes = |codes: Vec<i16>, count| binary_formats(&Format::Individual(codes), count, "x");
        assert_eq!(codes(vec![0, 1], 2).unwrap(), [false, true]);
        assert_eq!(
            sqlstate(codes(vec![1, 1], 1).unwrap_err()),
            ERRCODE_PROTOCOL_VIOLATION
        );
        let error = codes(vec![0, 2], 2).unwrap_err();
        assert_eq!(sqlstate(error), ERRCODE_INVALID_PARAMETER_VALUE);

        // Parameter types declared in Parse, the binary bytes, and the value
        // bound or the SQLSTATE of the error, as PostgreSQL 18.7 returns them
        // for `SELECT $1`, or 0A000 where tursopg refuses.
        for (declared, bytes, expected) in [
            (
                vec![Some(Type::TEXT)],
                &b"42"[..],
                Ok(Value::from_text("42")),
            ),
            // OID 0: `SELECT $1` types the parameter as text, and textrecv refuses the NUL bytes.
            (vec![None], b"\0\0\0\x2a", Err("22021")),
            // FIXME(pg-typer-hooks): PostgreSQL types `SELECT $1` with the declared type.
            // tursopg refuses a declared type that differs from the typer's.
            (vec![Some(Type::BYTEA)], b"\\x41", Err("0A000")),
            (vec![Some(Type::INT8)], b"\0\0\0\0\0\0\0\x2a", Err("0A000")),
            (
                vec![Some(Type::TIMESTAMPTZ)],
                b"\0\0\0\0\0\0\0\0",
                Err("0A000"),
            ),
            (vec![], b"42", Ok(Value::from_text("42"))),
        ] {
            let mut portal = Portal::<String>::default();
            portal.statement =
                Arc::new(StoredStatement::new(String::new(), String::new(), declared));
            portal.parameter_format = Format::UnifiedBinary;
            portal.parameters = vec![Some(bytes.to_vec().into())];
            let mut stmt = conn.prepare("SELECT $1").unwrap();
            match (bind_portal_parameters(&mut stmt, &portal), expected) {
                (Ok(()), Ok(value)) => assert_eq!(stmt.run_collect_rows().unwrap(), [[value]]),
                (Err(error), Err(code)) => assert_eq!(sqlstate(error), code, "{bytes:?}"),
                (result, expected) => panic!("{bytes:?}: {result:?}, expected {expected:?}"),
            }
        }
    }

    /// A parameter sent without a type has type unknown, which PostgreSQL
    /// reads as text input, whatever the text looks like.
    #[test]
    fn untyped_parameters_are_text_input_for_time_and_json_types() {
        let conn = memory_connection();
        conn.execute("CREATE TABLE w (j json, ts timestamp)")
            .unwrap();
        let bind = |sql: &str, text: &str| {
            let mut portal = Portal::<String>::default();
            portal.statement = Arc::new(StoredStatement::new(
                String::new(),
                String::new(),
                vec![None],
            ));
            portal.parameters = vec![Some(text.as_bytes().to_vec().into())];
            let mut stmt = conn.prepare(sql).unwrap();
            bind_portal_parameters(&mut stmt, &portal).unwrap();
            stmt.run_collect_rows().unwrap()
        };
        bind("INSERT INTO w (j) VALUES ($1)", "123");
        bind("INSERT INTO w (ts) VALUES ($1)", "20200101");
        let rows = bind("SELECT $1::timestamp::text", "20200103");
        assert_eq!(rows, [[Value::from_text("2020-01-03 00:00:00")]]);
        let rows = bind(
            "SELECT (SELECT j::text FROM w WHERE j IS NOT NULL), (SELECT ts::text FROM w WHERE ts IS NOT NULL), $1::text",
            "x",
        );
        assert_eq!(
            rows,
            [[
                Value::from_text("123"),
                Value::from_text("2020-01-01 00:00:00"),
                Value::from_text("x")
            ]]
        );
    }

    /// PostgreSQL 18.7 reads an untyped 'true' for a jsonb column as the JSON value true.
    #[test]
    fn untyped_parameter_true_in_jsonb_is_the_json_value_true() {
        let conn = memory_connection();
        conn.execute("CREATE TABLE w (j jsonb)").unwrap();
        let mut portal = Portal::<String>::default();
        portal.statement = Arc::new(StoredStatement::new(
            String::new(),
            String::new(),
            vec![None],
        ));
        portal.parameters = vec![Some(b"true".to_vec().into())];
        let mut stmt = conn.prepare("INSERT INTO w VALUES ($1)").unwrap();
        bind_portal_parameters(&mut stmt, &portal).unwrap();
        stmt.run_collect_rows().unwrap();
        let mut stmt = conn.prepare("SELECT j::text FROM w").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, [[Value::from_text("true")]]);
    }

    /// PostgreSQL reads the text '20240101' of an untyped parameter compared
    /// with a date column as the date 2024-01-01.
    #[test]
    fn untyped_number_like_parameter_compared_with_date_is_read_as_a_date() {
        let conn = memory_connection();
        conn.execute("CREATE TABLE w (d date)").unwrap();
        conn.execute("INSERT INTO w VALUES ('2024-01-01')").unwrap();
        let mut portal = Portal::<String>::default();
        portal.statement = Arc::new(StoredStatement::new(
            String::new(),
            String::new(),
            vec![None],
        ));
        portal.parameters = vec![Some(b"20240101".to_vec().into())];
        let mut stmt = conn.prepare("SELECT count(*) FROM w WHERE d = $1").unwrap();
        bind_portal_parameters(&mut stmt, &portal).unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap(), [[Value::from_i64(1)]]);
    }

    /// An untyped parameter next to a date, a time or an interval is read as
    /// the type that the chosen operator takes, so the function of the operator
    /// gets the stored form and not the text that the client bound.
    #[test]
    fn untyped_parameter_in_date_and_time_arithmetic_is_read_as_the_operand_type() {
        let conn = memory_connection();
        let run = |sql: &str, text: &str| {
            let mut portal = Portal::<String>::default();
            portal.statement = Arc::new(StoredStatement::new(
                String::new(),
                String::new(),
                vec![None],
            ));
            portal.parameters = vec![Some(text.as_bytes().to_vec().into())];
            let mut stmt = conn.prepare(sql).unwrap();
            // PostgreSQL reads parameter text at Bind, so an input error comes from Bind.
            bind_portal_parameters(&mut stmt, &portal).map_err(|error| error.to_string())?;
            stmt.run_collect_rows().map_err(|error| error.to_string())
        };
        let text = |sql: &str, parameter: &str| match run(sql, parameter).unwrap().as_slice() {
            [row] => row[0].to_string(),
            rows => panic!("{sql}: {rows:?}"),
        };
        assert_eq!(
            text("SELECT (time '10:00' - $1)::text", "09:00"),
            "01:00:00"
        );
        assert_eq!(
            text("SELECT (interval '1 day' + $1)::text", "1 hour"),
            "1 day 01:00:00"
        );
        assert_eq!(
            text("SELECT (timestamp '2020-01-01' + $1)::text", "1 day"),
            "2020-01-02 00:00:00"
        );
        let error = run("SELECT date '2020-01-10' - $1", "5").unwrap_err();
        assert!(
            error.contains("invalid input syntax for type date"),
            "{error}"
        );
    }

    /// PostgreSQL reads the text '1' of an untyped parameter on the right of
    /// jsonb `-` as text, and deletes the string element "1".
    #[test]
    fn untyped_number_like_parameter_of_jsonb_minus_deletes_a_key() {
        let conn = memory_connection();
        let mut portal = Portal::<String>::default();
        portal.statement = Arc::new(StoredStatement::new(
            String::new(),
            String::new(),
            vec![None],
        ));
        portal.parameters = vec![Some(b"1".to_vec().into())];
        let mut stmt = conn
            .prepare(r#"SELECT ('["1","b"]'::jsonb - $1)::text"#)
            .unwrap();
        bind_portal_parameters(&mut stmt, &portal).unwrap();
        // The parameter is text, as in PostgreSQL, so it deletes the string
        // "1" and not the element at index 1. The cast to text returns the
        // output of jsonb and not its stored form.
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, [[Value::from_text(r#"["b"]"#)]]);
    }

    /// PostgreSQL 18.7 sends uuid in binary, so the transaction block stays open.
    #[test]
    fn a_binary_uuid_result_keeps_the_transaction_block() {
        let (mut client, _conn) = copy_test_client();
        client.simple_query("CREATE TABLE u (u uuid)").unwrap();
        client.simple_query("BEGIN").unwrap();
        client
            .simple_query("INSERT INTO u VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')")
            .unwrap();
        let events = execute_with_binary_result(&mut client, "SELECT u FROM u");
        let [_, _, BackendEvent::DataRow(row), BackendEvent::CommandComplete(tag), BackendEvent::ReadyForQuery(status)] =
            &events[..]
        else {
            panic!("{events:?}");
        };
        assert_eq!(row.len(), 1);
        assert!(row[0].is_some(), "{row:?}");
        assert_eq!(tag, "SELECT 1");
        assert_eq!(*status, b'T');
        let events = client.simple_query("COMMIT").unwrap();
        assert!(matches!(&events[0], BackendEvent::CommandComplete(tag) if tag == "COMMIT"));
        assert_row_count(&mut client, "u", "1");
    }

    /// A BEGIN inside a block, or COMMIT or ROLLBACK outside one, succeeds with a WARNING.
    #[test]
    fn a_misplaced_transaction_command_sends_a_warning() {
        let (mut client, _conn) = copy_test_client();
        let warning = |events: &[BackendEvent], tag: &str| {
            let [BackendEvent::NoticeResponse(fields), BackendEvent::CommandComplete(complete), BackendEvent::ReadyForQuery(_)] =
                events
            else {
                panic!("{events:?}");
            };
            assert_eq!(complete, tag);
            assert_eq!(fields.get(&b'S').map(String::as_str), Some("WARNING"));
            (fields[&b'C'].clone(), fields[&b'M'].clone())
        };
        let events = client.simple_query("BEGIN").unwrap();
        assert!(matches!(&events[0], BackendEvent::CommandComplete(tag) if tag == "BEGIN"));
        let events = client.simple_query("BEGIN").unwrap();
        assert_eq!(
            warning(&events, "BEGIN"),
            (
                "25001".into(),
                "there is already a transaction in progress".into()
            )
        );
        let events = client.simple_query("COMMIT").unwrap();
        assert!(matches!(&events[0], BackendEvent::CommandComplete(tag) if tag == "COMMIT"));
        for (sql, tag) in [("COMMIT", "COMMIT"), ("ROLLBACK", "ROLLBACK")] {
            let events = client.simple_query(sql).unwrap();
            assert_eq!(
                warning(&events, tag),
                ("25P01".into(), "there is no transaction in progress".into())
            );
        }
    }

    #[test]
    fn a_policy_for_public_and_a_role_sends_a_warning_with_a_hint() {
        let (mut client, _conn) = copy_test_client();
        client.simple_query("CREATE TABLE d (i int)").unwrap();
        let events = client
            .simple_query("CREATE POLICY p ON d TO PUBLIC, nobody USING (true)")
            .unwrap();
        let BackendEvent::NoticeResponse(fields) = &events[0] else {
            panic!("{events:?}");
        };
        let field = |name: u8| fields.get(&name).map(String::as_str);
        assert_eq!(field(b'C'), Some("22023"));
        assert_eq!(
            field(b'M'),
            Some("ignoring specified roles other than PUBLIC")
        );
        assert_eq!(
            field(b'H'),
            Some("All roles are members of the PUBLIC role.")
        );
        assert!(
            matches!(&events[1], BackendEvent::CommandComplete(tag) if tag == "CREATE POLICY"),
            "{events:?}"
        );
    }

    #[test]
    fn a_statement_that_fails_sends_its_warnings_before_the_error() {
        let (mut client, _conn) = copy_test_client();
        let sql = "CREATE POLICY p ON missing TO PUBLIC, nobody USING (true)";
        let simple = vec![(b'Q', format!("{sql}\0").into_bytes())];
        let parse = (b'P', format!("\0{sql}\0\0\0").into_bytes());
        let bind = (b'B', vec![0; 8]);
        let describe_statement = (b'D', b"S\0".to_vec());
        let describe_portal = (b'D', b"P\0".to_vec());
        let execute = (b'E', vec![0; 5]);
        let sync = (b'S', Vec::new());
        for messages in [
            simple,
            vec![parse.clone(), describe_statement, sync.clone()],
            vec![
                parse.clone(),
                bind.clone(),
                describe_portal,
                execute.clone(),
                sync.clone(),
            ],
            vec![parse, bind, execute, sync],
        ] {
            for (kind, body) in &messages {
                client.write_message(*kind, body).unwrap();
            }
            let mut sent = Vec::new();
            loop {
                match client.read_event().unwrap() {
                    BackendEvent::NoticeResponse(fields) | BackendEvent::ErrorResponse(fields) => {
                        sent.push(fields[&b'C'].clone());
                    }
                    BackendEvent::ReadyForQuery(_) => break,
                    _ => {}
                }
            }
            assert_eq!(sent, ["22023", "42P01"], "{messages:?}");
        }
    }

    #[test]
    fn a_describe_that_fails_does_not_send_the_warning_of_an_earlier_statement() {
        let (mut client, _conn) = copy_test_client();
        let sql = "CREATE POLICY p ON t TO PUBLIC, nobody USING (true)";
        for (kind, body) in [
            (b'Q', b"CREATE TABLE t(a int)\0".to_vec()),
            (b'P', format!("\0{sql}\0\0\0").into_bytes()),
            (b'D', b"S\0".to_vec()),
            (b'D', b"Smissing\0".to_vec()),
            (b'S', Vec::new()),
        ] {
            client.write_message(kind, &body).unwrap();
        }
        let mut sent = Vec::new();
        let mut ready = 0;
        while ready < 2 {
            match client.read_event().unwrap() {
                BackendEvent::NoticeResponse(fields) | BackendEvent::ErrorResponse(fields) => {
                    sent.push(fields[&b'C'].clone());
                }
                BackendEvent::ReadyForQuery(_) => ready += 1,
                _ => {}
            }
        }
        assert_eq!(sent, ["26000"]);
    }

    #[test]
    fn an_empty_extended_query_keeps_the_transaction_block() {
        let (mut client, _conn) = copy_test_client();
        client.simple_query("CREATE TABLE q (i int)").unwrap();
        client.simple_query("BEGIN").unwrap();
        client.simple_query("INSERT INTO q VALUES (1)").unwrap();
        for sql in ["", ";", "-- c", "/* c */"] {
            // Parse, Describe statement, Bind, Describe portal, Execute, Sync.
            let mut parse = vec![0];
            parse.extend_from_slice(sql.as_bytes());
            parse.extend_from_slice(b"\0\0\0");
            client.write_message(b'P', &parse).unwrap();
            client.write_message(b'D', b"S\0").unwrap();
            client.write_message(b'B', b"\0\0\0\0\0\0\0\0").unwrap();
            client.write_message(b'D', b"P\0").unwrap();
            client.write_message(b'E', b"\0\0\0\0\0").unwrap();
            client.write_message(b'S', b"").unwrap();
            let mut events = Vec::new();
            while !matches!(events.last(), Some(BackendEvent::ReadyForQuery(_))) {
                events.push(client.read_event().unwrap());
            }
            // ParseComplete, ParameterDescription, NoData, BindComplete, NoData.
            let [BackendEvent::Other(b'1'), BackendEvent::Other(b't'), BackendEvent::Other(b'n'), BackendEvent::Other(b'2'), BackendEvent::Other(b'n'), BackendEvent::EmptyQueryResponse, BackendEvent::ReadyForQuery(b'T')] =
                &events[..]
            else {
                panic!("{sql:?}: {events:?}");
            };
        }
        let events = client.simple_query("COMMIT").unwrap();
        assert!(matches!(&events[0], BackendEvent::CommandComplete(tag) if tag == "COMMIT"));
        assert_row_count(&mut client, "q", "1");
    }

    const THREE_TIMES: &str = "SELECT now(), statement_timestamp(), clock_timestamp()";

    fn data_rows(events: &[BackendEvent]) -> Vec<Vec<Option<String>>> {
        events
            .iter()
            .filter_map(|event| match event {
                BackendEvent::DataRow(row) => Some(row.clone()),
                _ => None,
            })
            .collect()
    }

    /// Sends Parse, Bind and Execute of `sql`, without Sync.
    fn send_extended(client: &mut PgConn, sql: &str) {
        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(b"\0\0\0");
        client.write_message(b'P', &parse).unwrap();
        client.write_message(b'B', b"\0\0\0\0\0\0\0\0").unwrap();
        client.write_message(b'E', b"\0\0\0\0\0").unwrap();
    }

    fn sync_and_read(client: &mut PgConn) -> Vec<BackendEvent> {
        client.write_message(b'S', b"").unwrap();
        let mut events = Vec::new();
        while !matches!(events.last(), Some(BackendEvent::ReadyForQuery(_))) {
            events.push(client.read_event().unwrap());
        }
        events
    }

    #[test]
    fn the_statements_of_one_query_message_share_now_and_statement_timestamp() {
        let (mut client, _conn) = copy_test_client();
        let events = client
            .simple_query(&format!(
                "{THREE_TIMES}; SELECT count(*) FROM generate_series(1, 100000); {THREE_TIMES}"
            ))
            .unwrap();
        let rows = data_rows(&events);
        let [first, _, second] = &rows[..] else {
            panic!("{events:?}");
        };
        assert_eq!(first[0], second[0], "now()");
        assert_eq!(first[1], second[1], "statement_timestamp()");
        // Windows reads the clock in steps of about 15 ms, so two
        // statements of one message can read the same time.
        assert!(first[2] <= second[2], "clock_timestamp()");
        // A later message is a later statement and transaction.
        std::thread::sleep(std::time::Duration::from_millis(20));
        let later = data_rows(&client.simple_query(THREE_TIMES).unwrap());
        assert_ne!(first[0], later[0][0]);
        assert_ne!(first[1], later[0][1]);
    }

    #[test]
    fn an_extended_batch_shares_now_until_sync() {
        let (mut client, _conn) = copy_test_client();
        send_extended(&mut client, THREE_TIMES);
        std::thread::sleep(std::time::Duration::from_millis(20));
        send_extended(&mut client, THREE_TIMES);
        let rows = data_rows(&sync_and_read(&mut client));
        let [first, second] = &rows[..] else {
            panic!("{rows:?}");
        };
        assert_eq!(first[0], second[0], "now() lasts until Sync");
        assert_ne!(first[1], second[1], "each Execute has its own time");
        std::thread::sleep(std::time::Duration::from_millis(20));
        send_extended(&mut client, THREE_TIMES);
        let after_sync = data_rows(&sync_and_read(&mut client));
        assert_ne!(first[0], after_sync[0][0], "Sync ends the transaction");
    }

    #[test]
    fn a_transaction_after_commit_in_an_extended_batch_has_its_own_now() {
        let (mut client, _conn) = copy_test_client();
        send_extended(&mut client, "BEGIN");
        send_extended(&mut client, THREE_TIMES);
        send_extended(&mut client, "COMMIT");
        std::thread::sleep(std::time::Duration::from_millis(20));
        send_extended(&mut client, THREE_TIMES);
        let rows = data_rows(&sync_and_read(&mut client));
        let [first, second] = &rows[..] else {
            panic!("{rows:?}");
        };
        assert_ne!(first[0], second[0], "COMMIT ends the transaction");
    }

    const NOW_STRING_IS_NOW: &str = "SELECT 'now'::timestamptz = now()";

    /// Sends Parse of `sql` as the statement `name`, without Sync.
    fn send_parse(client: &mut PgConn, name: &str, sql: &str) {
        let message = format!("{name}\0{sql}\0\0\0");
        client.write_message(b'P', message.as_bytes()).unwrap();
    }

    /// Sends Bind of the statement `name` to the unnamed portal, Execute and Sync, and returns
    /// the events.
    fn execute_named(client: &mut PgConn, name: &str) -> Vec<BackendEvent> {
        let bind = format!("\0{name}\0\0\0\0\0\0\0");
        client.write_message(b'B', bind.as_bytes()).unwrap();
        client.write_message(b'E', b"\0\0\0\0\0").unwrap();
        sync_and_read(client)
    }

    fn one_value(events: &[BackendEvent]) -> Option<String> {
        let rows = data_rows(events);
        let [row] = &rows[..] else {
            panic!("{events:?}");
        };
        row[0].clone()
    }

    #[test]
    fn a_now_string_of_a_parse_is_refused_in_a_later_transaction() {
        let (mut client, _conn) = copy_test_client();
        send_extended(&mut client, NOW_STRING_IS_NOW);
        let events = sync_and_read(&mut client);
        assert_eq!(one_value(&events).as_deref(), Some("t"), "one batch");

        send_parse(&mut client, "p", NOW_STRING_IS_NOW);
        let events = execute_named(&mut client, "p");
        assert_eq!(
            one_value(&events).as_deref(),
            Some("t"),
            "Parse and Execute before Sync"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        let events = execute_named(&mut client, "p");
        assert_eq!(error_sqlstate(&events), Some("0A000"), "{events:?}");

        send_parse(&mut client, "q", "SELECT now() <= statement_timestamp()");
        sync_and_read(&mut client);
        let events = execute_named(&mut client, "q");
        assert_eq!(one_value(&events).as_deref(), Some("t"), "now() only");
    }

    #[test]
    fn a_now_string_of_a_parse_is_accepted_later_in_its_transaction_block() {
        let (mut client, _conn) = copy_test_client();
        client.simple_query("BEGIN").unwrap();
        send_parse(&mut client, "p", NOW_STRING_IS_NOW);
        sync_and_read(&mut client);
        let events = execute_named(&mut client, "p");
        assert_eq!(one_value(&events).as_deref(), Some("t"));
        client.simple_query("COMMIT").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let events = execute_named(&mut client, "p");
        assert_eq!(error_sqlstate(&events), Some("0A000"), "{events:?}");
    }

    // 4000000000 doesn't fit int4, so the second row fails after the first
    // row is inserted.
    const INSERT_RETURNING_MISFIT: &str =
        "INSERT INTO r VALUES (1), (2) RETURNING abs(i) * 2000000000";

    #[test]
    fn a_refused_returning_row_rolls_back_the_insert() {
        let (mut client, _conn) = copy_test_client();
        client.simple_query("CREATE TABLE r (i int)").unwrap();
        let events = execute_with_binary_result(&mut client, INSERT_RETURNING_MISFIT);
        assert_failed(&events, "22003", b'I');
        assert_row_count(&mut client, "r", "0");
    }

    #[test]
    fn a_refused_returning_row_in_a_block_is_not_committed() {
        let (mut client, _conn) = copy_test_client();
        client.simple_query("CREATE TABLE r (i int)").unwrap();
        client.simple_query("BEGIN").unwrap();
        let events = execute_with_binary_result(&mut client, INSERT_RETURNING_MISFIT);
        assert_failed(&events, "22003", b'E');
        let events = client.simple_query("COMMIT").unwrap();
        assert!(matches!(&events[0], BackendEvent::CommandComplete(tag) if tag == "ROLLBACK"));
        assert_row_count(&mut client, "r", "0");
    }

    /// Sends Parse, Bind asking for the one result column in binary format,
    /// Execute and Sync, and returns the events up to ReadyForQuery.
    fn execute_with_binary_result(client: &mut PgConn, sql: &str) -> Vec<BackendEvent> {
        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(b"\0\0\0");
        client.write_message(b'P', &parse).unwrap();
        client
            .write_message(b'B', b"\0\0\0\0\0\0\0\x01\0\x01")
            .unwrap();
        client.write_message(b'E', b"\0\0\0\0\0").unwrap();
        client.write_message(b'S', b"").unwrap();
        let mut events = Vec::new();
        while !matches!(events.last(), Some(BackendEvent::ReadyForQuery(_))) {
            events.push(client.read_event().unwrap());
        }
        events
    }

    #[test]
    fn a_text_parameter_with_a_fraction_cast_to_an_integer_fails() {
        let (mut client, _conn) = copy_test_client();
        let events = execute_with_text_parameter(&mut client, "SELECT $1::int", "2.5");
        assert_eq!(
            error_sqlstate(&events),
            Some(ERRCODE_INVALID_TEXT_REPRESENTATION.as_str()),
            "{events:?}"
        );
    }

    #[test]
    fn a_text_parameter_with_a_fraction_written_to_an_integer_column_fails() {
        let (mut client, _conn) = copy_test_client();
        client
            .simple_query("CREATE TABLE fraction (n int)")
            .unwrap();
        let events =
            execute_with_text_parameter(&mut client, "INSERT INTO fraction VALUES ($1)", "2.5");
        assert_eq!(
            error_sqlstate(&events),
            Some(ERRCODE_INVALID_TEXT_REPRESENTATION.as_str()),
            "{events:?}"
        );
        assert_row_count(&mut client, "fraction", "0");
    }

    /// Sends Parse, Bind with the one parameter `parameter` in text format,
    /// Execute and Sync, and returns the events up to ReadyForQuery.
    fn execute_with_text_parameter(
        client: &mut PgConn,
        sql: &str,
        parameter: &str,
    ) -> Vec<BackendEvent> {
        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(b"\0\0\0");
        client.write_message(b'P', &parse).unwrap();
        let mut bind = b"\0\0\0\0\0\x01".to_vec();
        bind.extend_from_slice(&(parameter.len() as u32).to_be_bytes());
        bind.extend_from_slice(parameter.as_bytes());
        bind.extend_from_slice(b"\0\0");
        client.write_message(b'B', &bind).unwrap();
        client.write_message(b'E', b"\0\0\0\0\0").unwrap();
        sync_and_read(client)
    }

    fn error_sqlstate(events: &[BackendEvent]) -> Option<&str> {
        events.iter().find_map(|event| match event {
            BackendEvent::ErrorResponse(fields) => fields.get(&b'C').map(String::as_str),
            _ => None,
        })
    }

    /// Checks that Execute got `sqlstate` and no rows, followed by ReadyForQuery
    /// with the transaction status `status`.
    fn assert_failed(events: &[BackendEvent], sqlstate: &str, status: u8) {
        let [_, _, BackendEvent::ErrorResponse(fields), BackendEvent::ReadyForQuery(got)] = events
        else {
            panic!("{events:?}");
        };
        assert_eq!(fields[&b'C'], sqlstate);
        assert_eq!(*got, status, "{events:?}");
    }

    fn assert_row_count(client: &mut PgConn, table: &str, count: &str) {
        let events = client
            .simple_query(&format!("SELECT count(*) FROM {table}"))
            .unwrap();
        let Some(BackendEvent::DataRow(row)) = events.get(1) else {
            panic!("{events:?}");
        };
        assert_eq!(row[0].as_deref(), Some(count));
    }

    fn memory_connection() -> PgConnection {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        PgConnection::connect(&db).unwrap()
    }

    fn sqlstate(error: PgWireError) -> turso_pg_parser::SqlState {
        let PgWireError::ApiError(error) = error else {
            panic!("not an SQL error: {error:?}");
        };
        error.downcast::<turso_pg::Error>().unwrap().sqlstate
    }

    /// pg_is_in_recovery() is false on a primary and is a bool in both formats. A column with
    /// the same name is not a call.
    #[test]
    fn test_pg_is_in_recovery_returns_false_bool_on_wire() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        for sql in [
            "SELECT pg_catalog.pg_is_in_recovery()",
            "SELECT pg_is_in_recovery() AS recovery",
            "SELECT (PG_IS_IN_RECOVERY())",
        ] {
            for format in [Format::UnifiedText, Format::UnifiedBinary] {
                let mut stmt = conn.prepare(sql).unwrap();
                let fields = Arc::new(build_field_info(&stmt, &format).unwrap());
                assert_eq!(*fields[0].datatype(), Type::BOOL, "{sql}");
                let rows = stmt.run_collect_rows().unwrap();
                assert_eq!(rows.len(), 1);
                let mut encoder = DataRowEncoder::new(fields.clone());
                encode_value(
                    &mut encoder,
                    &rows[0][0],
                    fields[0].format(),
                    &turso_pg::TextType::of_column(&stmt, 0),
                    stmt.connection(),
                )
                .unwrap();
                let row = encoder.finish().unwrap();
                assert_eq!(row.field_count, 1);
                let expected: &[u8] = if matches!(format, Format::UnifiedText) {
                    b"\0\0\0\x01f"
                } else {
                    b"\0\0\0\x01\x00"
                };
                assert_eq!(&row.data[..], expected, "{sql}");
            }
        }
        let stmt = conn.prepare("SELECT 7 AS pg_is_in_recovery").unwrap();
        let fields = build_field_info(&stmt, &Format::UnifiedText).unwrap();
        assert_eq!(*fields[0].datatype(), Type::INT4);
    }

    #[test]
    fn test_aborted_transaction_wire_status_and_commit_tag() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();

        let mut begin = conn.prepare("BEGIN").unwrap();
        let response =
            execute_non_query(&mut begin, &turso_pg_parser::parse("BEGIN").unwrap()).unwrap();
        assert!(matches!(
            with_transaction_state(&conn, response),
            Response::TransactionStart(_)
        ));
        assert_eq!(
            wire_transaction_status(&conn),
            TransactionStatus::Transaction
        );

        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        assert!(conn.execute("SELECT 1/0").is_err());
        assert_eq!(wire_transaction_status(&conn), TransactionStatus::Error);

        // COMMIT ends the aborted block as a rollback and reports it so.
        let mut commit = conn.prepare("COMMIT").unwrap();
        let response =
            execute_non_query(&mut commit, &turso_pg_parser::parse("COMMIT").unwrap()).unwrap();
        let wrapped = with_transaction_state(&conn, response);
        let Response::TransactionEnd(tag) = wrapped else {
            panic!("COMMIT must report the end of the transaction block");
        };
        assert_eq!(tag, Tag::new("ROLLBACK"));
        assert_eq!(wire_transaction_status(&conn), TransactionStatus::Idle);
    }

    #[test]
    fn test_integer_case_and_function_results_are_int4_on_wire() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute("CREATE TABLE t(id int PRIMARY KEY, x int)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 1)").unwrap();
        for sql in [
            "SELECT x * 2 FROM t",
            "SELECT coalesce(x, 2) * coalesce(x, 3) FROM t",
            "SELECT abs(x) * 2 FROM t",
            "SELECT CASE WHEN x = 1 THEN x ELSE 0 END - 1 FROM t",
            "SELECT coalesce(x, 2) FROM t",
        ] {
            let stmt = conn.prepare(sql).unwrap();
            let fields = build_field_info(&stmt, &Format::UnifiedText).unwrap();
            assert_eq!(*fields[0].datatype(), Type::INT4, "{sql}");
        }
    }

    #[test]
    fn test_functions_that_return_a_custom_type_are_described_as_that_type() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        for (sql, expected_type) in [
            ("SELECT booleq(true, true)", Type::BOOL),
            ("SELECT now()", Type::TIMESTAMPTZ),
            (
                "SELECT CAST('2024-01-05 10:00:00+00' AS timestamptz)",
                Type::TIMESTAMPTZ,
            ),
            ("SELECT random()", Type::FLOAT8),
            ("SELECT random() * 10", Type::FLOAT8),
            ("SELECT array_to_json(ARRAY[1])", Type::JSON),
        ] {
            let mut stmt = conn.prepare(sql).unwrap();
            let fields = Arc::new(build_field_info(&stmt, &Format::UnifiedText).unwrap());
            assert_eq!(*fields[0].datatype(), expected_type, "{sql}");
            let _ = stmt.run_collect_rows().unwrap();
        }

        let mut stmt = conn.prepare("SELECT booleq(true, true)").unwrap();
        let fields = Arc::new(build_field_info(&stmt, &Format::UnifiedText).unwrap());
        let rows = stmt.run_collect_rows().unwrap();
        let mut encoder = DataRowEncoder::new(fields.clone());
        encode_value(
            &mut encoder,
            &rows[0][0],
            fields[0].format(),
            &turso_pg::TextType::of_column(&stmt, 0),
            stmt.connection(),
        )
        .unwrap();
        assert_eq!(&encoder.finish().unwrap().data[..], b"\0\0\0\x01t");
    }

    #[test]
    fn commands_and_copy_have_no_ordinary_result_fields() {
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = turso_pg::PgConnection::connect(&db).unwrap();
        conn.execute("CREATE TABLE items (v INTEGER)").unwrap();
        for sql in [
            "LOCK TABLE items IN ACCESS SHARE MODE",
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            "RESET ALL",
            "COPY items TO STDOUT",
        ] {
            let stmt = conn.prepare(sql).unwrap();
            for format in [Format::UnifiedText, Format::UnifiedBinary] {
                assert!(describe_fields(&stmt, &format).unwrap().is_none(), "{sql}");
            }
        }
        let sql = "SELECT 'LOCK TABLE items'";
        let query = conn.prepare(sql).unwrap();
        assert_eq!(
            describe_fields(&query, &Format::UnifiedText)
                .unwrap()
                .map(|fields| fields.len()),
            Some(1)
        );
    }

    #[test]
    fn a_result_column_has_the_oid_of_its_type() {
        let (mut client, _conn) = copy_test_client();
        let events = client.simple_query("SELECT 5::int2, 1.5::numeric").unwrap();
        let oids: Vec<u32> = events
            .iter()
            .find_map(|event| match event {
                BackendEvent::RowDescription(columns) => {
                    Some(columns.iter().map(|c| c.type_oid).collect())
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("{events:?}"));
        assert_eq!(oids, [Type::INT2.oid(), Type::NUMERIC.oid()]);
    }

    /// PostgreSQL 18.7 sends an enum's oid, a domain's base type oid, and the array type oid
    /// for arrays of them.
    #[test]
    fn a_column_of_a_type_of_a_user_has_the_oid_that_postgres_sends() {
        let (mut client, _conn) = copy_test_client();
        for sql in [
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
            "CREATE DOMAIN posint AS int4 CHECK (VALUE > 0)",
            "CREATE DOMAIN vc AS varchar(5)",
            "CREATE TABLE t (m mood, d posint, a mood[], v vc, dv vc[])",
            "INSERT INTO t VALUES ('ok', 3, ARRAY['sad', 'happy']::mood[], 'ab', ARRAY['x']::vc[])",
        ] {
            let events = client.simple_query(sql).unwrap();
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event, BackendEvent::ErrorResponse(_))),
                "{sql}: {events:?}"
            );
        }
        let rows = |events: &[BackendEvent]| -> Vec<Vec<Option<String>>> {
            events
                .iter()
                .filter_map(|event| match event {
                    BackendEvent::DataRow(row) => Some(row.clone()),
                    _ => None,
                })
                .collect()
        };
        let events = client
            .simple_query(
                "SELECT oid::text, typarray::text FROM pg_type \
                 WHERE typname IN ('mood', 'vc') ORDER BY typname",
            )
            .unwrap();
        let oid = |row: &Vec<Option<String>>, i: usize| -> u32 {
            row[i].as_deref().unwrap().parse().unwrap()
        };
        let [mood, vc] = &rows(&events)[..] else {
            panic!("{events:?}");
        };
        let (mood, mood_array, vc_array) = (oid(mood, 0), oid(mood, 1), oid(vc, 1));

        let events = client.simple_query("SELECT m, d, a, v, dv FROM t").unwrap();
        let oids: Vec<u32> = events
            .iter()
            .find_map(|event| match event {
                BackendEvent::RowDescription(columns) => {
                    Some(columns.iter().map(|c| c.type_oid).collect())
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("{events:?}"));
        assert_eq!(
            oids,
            [
                mood,
                Type::INT4.oid(),
                mood_array,
                Type::VARCHAR.oid(),
                vc_array
            ]
        );
        let text = |value: &str| Some(value.to_owned());
        assert_eq!(
            rows(&events),
            [[
                text("ok"),
                text("3"),
                text("{sad,happy}"),
                text("ab"),
                text("{x}")
            ]]
        );
    }
}
