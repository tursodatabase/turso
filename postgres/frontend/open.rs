use std::collections::VecDeque;
use std::sync::Arc;

use turso_core::{
    ConnectAsyncState, ConnectOpts, Connection, Database, IOResult, LimboError, OpenDbAsyncState,
    OpenOptions, ReparseSchemaState, Statement, IO,
};

/// Opens a PostgreSQL database and initializes its catalog before returning it.
/// `options` must use `PostgresDialect`; `connect_opts` supplies the bootstrap
/// connection's encryption key and superuser role. Drop the state after an
/// error before retrying the open.
pub fn open_database_async(
    state: &mut OpenDatabaseState,
    io: Arc<dyn IO>,
    path: &str,
    options: &OpenOptions,
    connect_opts: ConnectOpts,
) -> turso_core::types::IOResultOr<Arc<Database>> {
    loop {
        match state.phase {
            OpenPhase::Opening => {
                let db = match Database::open_async(&mut state.core, io.clone(), path, options)? {
                    IOResult::Done(value) => value,
                    IOResult::IO(completions) => return Ok(IOResult::IO(completions)),
                };
                if db.dialect().name() != "postgres" {
                    return Err(LimboError::InvalidArgument(
                        "PostgreSQL opening requires PostgresDialect".into(),
                    )
                    .into());
                }
                state.db = Some(db);
                state.phase = OpenPhase::Connecting;
            }
            OpenPhase::Connecting => {
                let db = state.db.as_ref().unwrap();
                let conn = match db.connect_async(connect_opts.clone(), &mut state.connect)? {
                    IOResult::Done(value) => value,
                    IOResult::IO(completions) => return Ok(IOResult::IO(completions)),
                };
                crate::session::refuse_tables_in_no_schema(&conn)?;
                let schema = conn.current_schema();
                let mut statements =
                    crate::schema_init::initialize_statements(&schema, db.is_readonly())?;
                if statements.next().is_none() {
                    state.phase = OpenPhase::Done;
                    return Ok(IOResult::Done(state.db.take().unwrap()));
                }
                state.statement = Some(conn.prepare_engine_schema_statement("BEGIN IMMEDIATE")?);
                state.conn = Some(conn);
                state.phase = OpenPhase::Beginning;
            }
            OpenPhase::Beginning => {
                match state
                    .statement
                    .as_mut()
                    .unwrap()
                    .run_ignore_rows_nonblock()?
                {
                    IOResult::Done(value) => value,
                    IOResult::IO(completions) => return Ok(IOResult::IO(completions)),
                };
                state.statement = None;
                let schema = state.conn.as_ref().unwrap().current_schema();
                let read_only = state.db.as_ref().unwrap().is_readonly();
                state.queries =
                    crate::schema_init::initialize_statements(&schema, read_only)?.collect();
                state.phase = OpenPhase::Initializing;
            }
            OpenPhase::Initializing => {
                let conn = state.conn.as_ref().unwrap();
                if state.statement.is_none() {
                    let Some(sql) = state.queries.pop_front() else {
                        state.phase = OpenPhase::Reloading;
                        continue;
                    };
                    state.statement = Some(conn.prepare_engine_schema_statement(&sql)?);
                }
                match state
                    .statement
                    .as_mut()
                    .unwrap()
                    .run_ignore_rows_nonblock()?
                {
                    IOResult::Done(value) => value,
                    IOResult::IO(completions) => return Ok(IOResult::IO(completions)),
                };
                state.statement = None;
            }
            OpenPhase::Reloading => {
                let conn = state.conn.as_ref().unwrap();
                match conn.reparse_schema_nonblock(&mut state.reparse)? {
                    IOResult::Done(()) => {}
                    IOResult::IO(completions) => return Ok(IOResult::IO(completions)),
                }
                state.statement = Some(conn.prepare_engine_schema_statement("COMMIT")?);
                state.phase = OpenPhase::Committing;
            }
            OpenPhase::Committing => {
                match state
                    .statement
                    .as_mut()
                    .unwrap()
                    .run_ignore_rows_nonblock()?
                {
                    IOResult::Done(value) => value,
                    IOResult::IO(completions) => return Ok(IOResult::IO(completions)),
                };
                state.statement = None;
                // A caller can keep the state after the open completes. Drop
                // the connection that wrote the catalog now, so that the
                // close of the last user connection is the last close and
                // checkpoints the WAL.
                state.conn = None;
                state.phase = OpenPhase::Done;
                return Ok(IOResult::Done(state.db.take().unwrap()));
            }
            OpenPhase::Done => panic!("PostgreSQL open called after completion"),
        }
    }
}

/// Resumable PostgreSQL database opening, including catalog initialization.
#[derive(Default)]
pub struct OpenDatabaseState {
    core: OpenDbAsyncState,
    connect: ConnectAsyncState,
    phase: OpenPhase,
    db: Option<Arc<Database>>,
    conn: Option<Arc<Connection>>,
    statement: Option<Statement>,
    queries: VecDeque<String>,
    reparse: ReparseSchemaState,
}

#[derive(Default)]
enum OpenPhase {
    #[default]
    Opening,
    Connecting,
    Beginning,
    Initializing,
    Reloading,
    Committing,
    Done,
}
