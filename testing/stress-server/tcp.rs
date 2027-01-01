//! The server process, the client process, and the TCP connection between
//! them.
//!
//! One TCP connection is one session of the server. Each message is one line
//! of JSON. The first line of a connection is a [`Hello`]. After that, the
//! client sends a [`Request`] and the server answers with a [`Response`].

use std::process::ExitCode;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use crate::commands::{self, Command, SESSIONS_END_LIMIT_SECS};
use crate::logging::Tracer;
use crate::opts::{ClientOpts, ServerOpts};
use crate::protocol::{Hello, Request, Response};
use crate::rng::CommandRng;
use crate::server::{Server, SessionId};
use crate::session::{Session, Stop};

/// The time between two tries to connect to the server.
const CONNECT_PAUSE: Duration = Duration::from_millis(200);

/// The number of times that a command starts again when the server stops
/// while the command runs.
const COMMAND_RESTARTS: usize = 3;

/// A client waits this time for the answer to a request. A server that a
/// fault stops can go away without an end of its connections, and a server
/// that hangs gives no answer. Each request of the test commands completes in
/// much less time.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// The server has at least this number of worker threads. A statement that
/// does not end and does not yield holds its worker thread. With one thread
/// for each CPU, one such statement on a machine with one CPU stops each
/// answer of the server, and `liveness-check` then gets no answer and
/// reports nothing. With this number, the server answers while fewer than 16
/// statements hang.
const MIN_WORKER_THREADS: usize = 16;

/// A thread wakes the runtime of the server after each interval of this
/// length. A statement that hangs stops the answers of the server for at
/// most this time.
const RUNTIME_WAKE_INTERVAL: Duration = Duration::from_secs(1);

/// The server ends a session that sends no request for this time. The driver
/// stops a test command at any moment, and a network fault can lose the end
/// of its connection. Without this limit, the session of such a command
/// keeps its transaction and its locks until the server stops. A test command
/// sends its requests one immediately after the other.
const SESSION_IDLE_LIMIT: Duration = Duration::from_secs(10);

// The check after the faults waits this time for the end of the sessions of
// the commands that the driver stopped. In that time, the server must end
// the session of a command that is gone without an end of its connection.
const _: () = assert!(SESSION_IDLE_LIMIT.as_secs() < SESSIONS_END_LIMIT_SECS);

/// The client side of a TCP connection to the server.
pub(crate) struct Client {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
    request_timeout: Duration,
}

pub(crate) fn server_main(opts: ServerOpts) -> ExitCode {
    // A panic shows a bug, and the state of the database is not known after
    // it. Without this hook, the runtime keeps the panic in the task of one
    // connection, and the server continues with the other connections.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        #[cfg(antithesis)]
        antithesis_sdk::assert_unreachable!(
            "the stress server panicked",
            &serde_json::json!({ "panic": info.to_string() })
        );
        // The process reported the panic. An abort stops the process with a
        // signal, and the next server process then reports a second failure
        // for the same panic. 101 is the status of a Rust program that a
        // panic stops.
        std::process::exit(101);
    }));
    if let Some(signal) = opts.earlier_status.and_then(fault_signal) {
        // A process that such a signal stops reports nothing, and a test
        // command sees only a connection that ends. Thus this process
        // reports the stop.
        eprintln!("signal {signal} stopped the server process before this one");
        turso_macros::turso_soft_unreachable!(
            "a signal stopped the stress server process",
            { "signal": signal }
        );
    }
    let runtime = server_runtime().expect("the server makes its runtime");
    match runtime.block_on(serve(opts)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("the server stopped: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Make the runtime of the server process.
fn server_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    let cpus = std::thread::available_parallelism().map_or(1, |cpus| cpus.get());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cpus.max(MIN_WORKER_THREADS))
        .enable_all()
        .build()?;
    // One worker thread without a task reads the sockets and the timers,
    // and the other worker threads without a task sleep. If the thread of
    // the sockets gets a statement that does not end, no thread reads the
    // sockets, and the server gives no answer to `liveness-check`. A task
    // from outside the runtime wakes a worker thread that sleeps, and that
    // thread then reads the sockets.
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("wake-runtime".to_string())
        .spawn(move || loop {
            std::thread::sleep(RUNTIME_WAKE_INTERVAL);
            handle.spawn(async {});
        })?;
    Ok(runtime)
}

/// Give the signal that stopped a process, if the signal shows a fault of the
/// program. `status` is the exit status that a shell gives for the process.
fn fault_signal(status: u8) -> Option<u8> {
    // A shell gives the status 128 + N to a process that signal N stopped.
    let signal = status.checked_sub(128)?;
    // SIGHUP (1), SIGINT (2), SIGQUIT (3), SIGKILL (9) and SIGTERM (15) come
    // from outside of the process: from a person, from the system, or from a
    // fault of Antithesis. No part of the test sends a different signal to
    // the server. Thus a different signal shows a fault of the program, for
    // example SIGSEGV, or SIGABRT after a stack overflow.
    ((1..=64).contains(&signal) && !matches!(signal, 1 | 2 | 3 | 9 | 15)).then_some(signal)
}

async fn serve(opts: ServerOpts) -> std::io::Result<()> {
    // The server makes the directory of the database, and the events are in
    // the same directory. The events of a server process that stopped show
    // what it did before the stop, so the file keeps them.
    let tracing_log = format!("{}.jsonl", opts.db_file);
    #[cfg(antithesis)]
    let started = format!("{}.started", opts.db_file);
    let server = Server::new(opts.db_file, true)?;
    let _tracer = Tracer::to_file(&tracing_log, true)?;
    // Antithesis takes its first snapshot after the first server process
    // listens, and each timeline continues from that snapshot. The first
    // report of a process writes the catalog of all its assertions. The
    // first server process writes the catalog here, before the snapshot.
    // Thus the catalog is in the output one time, and not one time for each
    // timeline. A later process starts after the snapshot, and it writes
    // the catalog only if it reports a property.
    #[cfg(antithesis)]
    if first_start(std::path::Path::new(&started)) {
        antithesis_sdk::antithesis_init();
    }
    let listener = TcpListener::bind(&opts.listen).await?;
    println!("the stress server listens on {}", listener.local_addr()?);
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                // A client that goes away before the server accepts it gives
                // an error here, and the listener continues to work. The
                // pause is for an error that does not go away immediately,
                // such as too many open files.
                eprintln!("cannot accept a connection: {error}");
                tokio::time::sleep(CONNECT_PAUSE).await;
                continue;
            }
        };
        let server = server.clone();
        tokio::spawn(async move {
            // The driver stops a test command at any moment, so a connection
            // that breaks is not a problem of the server.
            let served = serve_connection(&server, stream, SESSION_IDLE_LIMIT).await;
            if let Err(error) = served {
                eprintln!("the connection from {peer} failed: {error}");
            }
        });
    }
}

/// True for the first server process that calls this function with `marker`.
/// The function makes the file `marker`, so a later process gets `false`.
#[cfg(any(antithesis, test))]
fn first_start(marker: &std::path::Path) -> bool {
    let created = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(marker);
    let Ok(file) = created else {
        // The file exists, or a disk fault prevents the answer. Antithesis
        // starts the faults after its first snapshot, so a fault shows a
        // later process.
        return false;
    };
    // A power loss must not remove the file. If it does, the only result is
    // that one later process writes the catalog at its start.
    let _ = file.sync_all();
    if let Some(Ok(directory)) = marker.parent().map(std::fs::File::open) {
        let _ = directory.sync_all();
    }
    true
}

async fn serve_connection(
    server: &Server,
    stream: TcpStream,
    idle_limit: Duration,
) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    let Some(hello) = next_line(&mut lines, idle_limit).await? else {
        return Ok(());
    };
    let hello: Hello = serde_json::from_str(&hello)?;
    let session = server.open_session(&hello.label);
    let result = serve_requests(server, session, &mut lines, &mut write, idle_limit).await;
    server.close_session(session).await;
    result
}

async fn serve_requests(
    server: &Server,
    session: SessionId,
    lines: &mut Lines<BufReader<OwnedReadHalf>>,
    write: &mut OwnedWriteHalf,
    idle_limit: Duration,
) -> std::io::Result<()> {
    while let Some(line) = next_line(lines, idle_limit).await? {
        let request: Request = serde_json::from_str(&line)?;
        let response = server.handle(session, request).await;
        let mut line = serde_json::to_string(&response)?;
        line.push('\n');
        write.write_all(line.as_bytes()).await?;
    }
    Ok(())
}

pub(crate) fn client_main(opts: ClientOpts) -> ExitCode {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the client makes its runtime");
    runtime.block_on(run_client(opts))
}

async fn run_client(opts: ClientOpts) -> ExitCode {
    Tracer::to_stdout();
    #[cfg(antithesis)]
    if opts.seed.is_some() {
        eprintln!("Error: --seed is not supported under Antithesis");
        return ExitCode::FAILURE;
    }
    let mut rng = CommandRng::new(opts.seed.unwrap_or_else(rand::random));
    let label = opts.command.label(&mut rng);
    match run_with_checks(&opts, &mut rng, &label).await {
        Ok(()) => {
            println!("{label}: done");
            ExitCode::SUCCESS
        }
        Err(stop) => {
            println!("{label}: stopped: {stop}");
            // A fault can stop most commands before their end, and that is
            // not a failure of the test. The driver runs the setup before
            // the faults start, and a timeline without a database tests
            // nothing. A caller of `ping` waits for the server, so it must
            // see that the server gave no answer.
            let must_complete = matches!(opts.command, Command::Setup(_) | Command::Ping);
            if stop.is_failure() || must_complete {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
    }
}

/// Run the command of the client, and the checks that go with it.
async fn run_with_checks(opts: &ClientOpts, rng: &mut CommandRng, label: &str) -> Result<(), Stop> {
    let connect_timeout = Duration::from_secs(opts.connect_timeout);
    let address = &opts.server;
    match &opts.command {
        // The faults stopped, so the server must answer.
        Command::CheckAfterFaults { .. } => {
            let result =
                run_after_server_stop(&opts.command, address, rng, label, connect_timeout).await;
            if let Err(Stop::Disconnected(cause)) = &result {
                turso_macros::turso_assert_unreachable!("the stress server does not answer after the faults stopped", { "cause": cause });
            }
            result
        }
        Command::CrashServer { .. } => {
            let deadline = Instant::now() + connect_timeout;
            run_command(&opts.command, address, rng, label, deadline).await?;
            // The server starts again after the stop. The check shows that
            // Turso recovers the database of a process that stopped without
            // a close.
            let check = Command::IntegrityCheck;
            run_after_server_stop(&check, address, rng, label, connect_timeout).await
        }
        command => {
            let deadline = Instant::now() + connect_timeout;
            run_command(command, address, rng, label, deadline).await
        }
    }
}

/// Run a command on a server that a fault or a request stopped a short time
/// before. The server needs some time to start again. The connection of the
/// command can also go to the process that stops, and that process ends it.
/// Thus the command runs again if it loses its connection.
async fn run_after_server_stop(
    command: &Command,
    address: &str,
    rng: &mut CommandRng,
    label: &str,
    connect_timeout: Duration,
) -> Result<(), Stop> {
    let deadline = Instant::now() + connect_timeout;
    let mut result = run_command(command, address, rng, label, deadline).await;
    // A server that stops again and again stops because of the command, for
    // example on an engine bug that it reported. Each new server process
    // writes the catalog of all its assertions to the output of Antithesis,
    // so the number of tries has a limit.
    let mut restarts = 0;
    while matches!(result, Err(Stop::Disconnected(_)))
        && restarts < COMMAND_RESTARTS
        && Instant::now() < deadline
    {
        restarts += 1;
        tokio::time::sleep(CONNECT_PAUSE).await;
        result = run_command(command, address, rng, label, deadline).await;
    }
    result
}

/// Run a command in a new session with the server.
async fn run_command(
    command: &Command,
    address: &str,
    rng: &mut CommandRng,
    label: &str,
    deadline: Instant,
) -> Result<(), Stop> {
    let client = Client::connect(address, label, deadline)
        .await
        .map_err(Stop::Disconnected)?;
    let mut session = Session::tcp(client);
    let result = commands::run(command, &mut session, rng, label).await;
    session.close().await;
    result
}

impl Client {
    /// Connect to the server. A server that a fault stopped needs some time
    /// to start again, so this function tries until `deadline`.
    async fn connect(address: &str, label: &str, deadline: Instant) -> Result<Self, String> {
        let stream = loop {
            // A network fault can lose the request for a connection, and the
            // system then tries for some minutes.
            let connected = tokio::time::timeout_at(deadline.into(), TcpStream::connect(address));
            let error = match connected.await {
                Ok(Ok(stream)) => break stream,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "the server gave no answer".to_string(),
            };
            if Instant::now() >= deadline {
                return Err(format!("cannot connect to {address}: {error}"));
            }
            tokio::time::sleep(CONNECT_PAUSE).await;
        };
        stream
            .set_nodelay(true)
            .map_err(|error| error.to_string())?;
        let (read, write) = stream.into_split();
        let mut client = Self {
            lines: BufReader::new(read).lines(),
            write,
            request_timeout: REQUEST_TIMEOUT,
        };
        let hello = Hello {
            label: label.to_string(),
        };
        client.send(&hello).await?;
        Ok(client)
    }

    /// Send a request and give the answer of the server. After an error,
    /// the connection is not in a state that a caller can use again.
    pub(crate) async fn call(&mut self, request: &Request) -> Result<Response, String> {
        self.send(request).await?;
        let line = next_line(&mut self.lines, self.request_timeout)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("the server closed the connection")?;
        serde_json::from_str(&line).map_err(|error| error.to_string())
    }

    async fn send(&mut self, message: &impl serde::Serialize) -> Result<(), String> {
        let mut line = serde_json::to_string(message).map_err(|error| error.to_string())?;
        line.push('\n');
        self.write
            .write_all(line.as_bytes())
            .await
            .map_err(|error| error.to_string())
    }
}

/// Give the next line of a connection, or `None` at the end of the
/// connection. A connection that sends no line for the time `limit` gives an
/// error.
async fn next_line(
    lines: &mut Lines<BufReader<OwnedReadHalf>>,
    limit: Duration,
) -> std::io::Result<Option<String>> {
    match tokio::time::timeout(limit, lines.next_line()).await {
        Ok(line) => line,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("no message in {limit:?}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::net::TcpListener;

    use super::{
        fault_signal, first_start, run_after_server_stop, run_with_checks, serve_connection,
        server_runtime, Client, COMMAND_RESTARTS, MIN_WORKER_THREADS, SESSION_IDLE_LIMIT,
    };
    use crate::commands::{self, Command};
    use crate::opts::ClientOpts;
    use crate::protocol::{Check, Request, Response, TxMode};
    use crate::rng::CommandRng;
    use crate::server::Server;
    use crate::session::{Session, Stop};

    /// A statement that does not end and does not yield holds a worker
    /// thread. In this test, a task that sleeps is such a statement.
    #[test]
    fn the_server_answers_while_a_statement_that_hangs_holds_each_cpu() {
        let runtime = server_runtime().unwrap();
        let cpus = std::thread::available_parallelism().unwrap().get();
        let hangs = cpus.min(MIN_WORKER_THREADS - 1);
        let held = Arc::new(AtomicUsize::new(0));
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        for _ in 0..hangs {
            let (held, released) = (held.clone(), released.clone());
            runtime.spawn(async move {
                held.fetch_add(1, Ordering::SeqCst);
                while !released.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }
        // Each task holds a worker thread of its own, because a task that
        // sleeps gives its thread to no other task.
        let start = Instant::now();
        while held.load(Ordering::SeqCst) < hangs {
            assert!(start.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(1));
        }

        let (answer, answered) = std::sync::mpsc::channel();
        runtime.spawn(async move { answer.send(()).unwrap() });
        let result = answered.recv_timeout(Duration::from_secs(5));
        released.store(true, Ordering::SeqCst);
        assert!(result.is_ok(), "the runtime gave no answer");
    }

    /// The runtime reads the sockets on a worker thread that has no task.
    /// A statement that does not end and does not yield can take that
    /// thread, while each other worker thread sleeps.
    #[test]
    fn the_server_answers_a_new_connection_while_a_statement_holds_the_thread_of_the_sockets() {
        // This statement runs for some seconds, and then the test ends.
        const LONG: &str = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                            WHERE x < 1000000) SELECT count(*) FROM c";
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        let runtime = server_runtime().unwrap();
        let (_server, address) = runtime.block_on(start_server(&db_file, SESSION_IDLE_LIMIT));
        // The commands have a runtime of their own, as a client process has.
        let clients = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let answered = clients.block_on(async {
            let mut rng = CommandRng::new(7);
            let mut session = connect(&address, "setup").await;
            let command = setup_command(&["--tx-mode", "sqlite", "--tables", "1"]);
            commands::run(&command, &mut session, &mut rng, "setup")
                .await
                .unwrap();
            let mut long = connect(&address, "long").await;
            // The worker threads of the server go to sleep.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let running = tokio::spawn(async move { long.execute(LONG).await.map(|_| ()) });
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert!(!running.is_finished());

            let mut session = connect(&address, "ping").await;
            let answer = tokio::time::timeout(Duration::from_secs(4), session.describe()).await;
            // The answer must come while the statement runs.
            let in_time = !running.is_finished();
            running.await.unwrap().unwrap();
            answer.is_ok() && in_time
        });
        assert!(answered);
    }

    #[tokio::test]
    async fn commands_run_over_tcp() {
        let dir = tempfile::tempdir().unwrap();
        let (_, address) = start_server(&dir.path().join("test.db"), SESSION_IDLE_LIMIT).await;
        let mut rng = CommandRng::new(7);

        let mut session = connect(&address, "setup").await;
        let setup = setup_command(&["--tx-mode", "concurrent", "--tables", "2"]);
        commands::run(&setup, &mut session, &mut rng, "setup")
            .await
            .unwrap();
        let workload = session.describe().await.unwrap().unwrap();
        assert_eq!(workload.tx_mode, TxMode::Concurrent);

        for command in [
            Command::Query,
            Command::InteractiveTransaction,
            Command::HotRows,
            Command::Savepoints,
            Command::Checkpoint,
            Command::IntegrityCheck,
            Command::LivenessCheck { stop_faults: None },
            Command::Reopen,
            Command::SqliteIntegrityCheck,
            Command::CHECK_AFTER_FAULTS,
        ] {
            let label = command.label(&mut rng);
            let mut session = connect(&address, &label).await;
            commands::run(&command, &mut session, &mut rng, &label)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn a_connection_that_closes_rolls_back_its_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let (server, address) = start_server(&dir.path().join("test.db"), SESSION_IDLE_LIMIT).await;
        let mut rng = CommandRng::new(7);
        let mut session = connect(&address, "setup").await;
        commands::run(&setup_command(&[]), &mut session, &mut rng, "setup")
            .await
            .unwrap();

        let mut writer = connect(&address, "writer").await;
        writer.execute("BEGIN").await.unwrap().unwrap();
        writer
            .execute("INSERT INTO stress_liveness (value) VALUES (7)")
            .await
            .unwrap()
            .unwrap();
        assert!(writer.in_transaction());
        drop(writer);

        // The server sees the close of the connection a short time later.
        // Until then, the write lock of the transaction makes this insert
        // wait.
        session
            .execute("INSERT INTO stress_liveness (value) VALUES (8)")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(liveness_values(&server).await, [8]);
    }

    #[tokio::test]
    async fn a_check_that_fails_is_a_failure_of_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let (_, address) = start_server(&dir.path().join("test.db"), SESSION_IDLE_LIMIT).await;
        let mut rng = CommandRng::new(7);
        let mut session = connect(&address, "setup").await;
        commands::run(&setup_command(&[]), &mut session, &mut rng, "setup")
            .await
            .unwrap();
        let check = Check::Integrity {
            after_faults: false,
        };

        let passed = session.check("PRAGMA integrity_check", check.clone()).await;
        assert!(matches!(passed, Ok(Ok(()))), "{passed:?}");

        // These rows are not the rows of a database without damage.
        let stop = session
            .check("SELECT 'page 7 is never used'", check)
            .await
            .unwrap_err();
        assert!(
            matches!(&stop, Stop::CheckFailed(cause) if cause.contains("page 7 is never used")),
            "{stop:?}"
        );
        assert!(stop.is_failure());
    }

    #[tokio::test]
    async fn a_client_sees_a_server_that_goes_away() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut client = Client::connect(&address, "client", deadline).await.unwrap();
        let answer: Result<Response, String> = client.call(&Request::Describe).await;
        assert!(answer.is_err());
    }

    #[tokio::test]
    async fn a_client_waits_a_limited_time_for_an_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // A server that hangs keeps the connection and gives no answer.
            let (stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(stream);
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut client = Client::connect(&address, "client", deadline).await.unwrap();
        client.request_timeout = Duration::from_millis(100);

        let answer = client.call(&Request::Describe).await;

        assert_eq!(answer.unwrap_err(), "no message in 100ms");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_connect_that_gets_no_answer_stops_at_its_deadline() {
        // Linux gives no answer to a request for a connection while the
        // queue of the listener is full. This listener accepts no
        // connection, so its queue stays full.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let mut queued = Vec::new();
        loop {
            let connect = tokio::net::TcpStream::connect(&address);
            match tokio::time::timeout(Duration::from_millis(500), connect).await {
                Ok(stream) => queued.push(stream.unwrap()),
                Err(_) => break,
            }
            assert!(queued.len() < 64, "the queue of the listener does not fill");
        }
        let deadline = Instant::now() + Duration::from_millis(500);

        let connect = Client::connect(&address, "client", deadline);
        let connected = tokio::time::timeout(Duration::from_secs(10), connect)
            .await
            .expect("the connect stops at its deadline");

        assert!(connected.is_err());
        drop(listener);
    }

    #[tokio::test]
    async fn the_server_ends_a_session_that_sends_no_request() {
        let dir = tempfile::tempdir().unwrap();
        let idle_limit = Duration::from_secs(1);
        let (server, address) = start_server(&dir.path().join("test.db"), idle_limit).await;
        let mut rng = CommandRng::new(7);
        let mut session = connect(&address, "setup").await;
        commands::run(&setup_command(&[]), &mut session, &mut rng, "setup")
            .await
            .unwrap();
        drop(session);

        // The driver stopped this command, and the end of its connection
        // did not come to the server.
        let mut writer = connect(&address, "writer").await;
        writer.execute("BEGIN").await.unwrap().unwrap();
        writer
            .execute("INSERT INTO stress_liveness (value) VALUES (7)")
            .await
            .unwrap()
            .unwrap();

        // The transaction of the writer has the write lock. This insert
        // waits until the server ends the session of the writer.
        let mut other = connect(&address, "other").await;
        other
            .execute("INSERT INTO stress_liveness (value) VALUES (8)")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(liveness_values(&server).await, [8]);
        let stop = writer.execute("COMMIT").await.unwrap_err();
        assert!(matches!(stop, Stop::Disconnected(_)), "{stop:?}");
    }

    #[tokio::test]
    async fn the_check_after_the_faults_waits_until_the_server_ended_the_other_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let idle_limit = Duration::from_secs(1);
        let (_, address) = start_server(&dir.path().join("test.db"), idle_limit).await;
        let mut rng = CommandRng::new(7);
        let mut session = connect(&address, "setup").await;
        commands::run(&setup_command(&[]), &mut session, &mut rng, "setup")
            .await
            .unwrap();
        drop(session);
        // The driver stopped this command, and the end of its connection
        // did not come to the server.
        let mut writer = connect(&address, "writer").await;
        writer.execute("BEGIN").await.unwrap().unwrap();

        // A check that does not wait finds the session of the writer.
        let no_wait = Command::CheckAfterFaults {
            sessions_end_limit: 0,
        };
        let mut check = connect(&address, "check").await;
        let stop = commands::run(&no_wait, &mut check, &mut rng, "check")
            .await
            .unwrap_err();
        let Stop::CheckFailed(cause) = stop else {
            panic!("the check stopped with {stop:?}");
        };
        assert!(cause.contains(":writer conn:"), "{cause}");
        drop(check);

        // The server ends the session of the writer at the idle limit, and
        // the check continues then.
        let start = Instant::now();
        let mut check = connect(&address, "check").await;
        commands::run(&Command::CHECK_AFTER_FAULTS, &mut check, &mut rng, "check")
            .await
            .unwrap();
        assert!(start.elapsed() < Duration::from_secs(30));
        let stop = writer.execute("COMMIT").await.unwrap_err();
        assert!(matches!(stop, Stop::Disconnected(_)), "{stop:?}");
    }

    #[tokio::test]
    async fn the_check_after_a_server_stop_runs_again_if_its_connection_breaks() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        let server = Server::new(db_file.to_str().unwrap().to_string(), true).unwrap();
        let mut rng = CommandRng::new(7);
        let mut session = Session::local(&server, "setup");
        commands::run(&setup_command(&[]), &mut session, &mut rng, "setup")
            .await
            .unwrap();
        session.close().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // The first connection asks for the stop. A server that stops
            // ends the connection without an answer.
            let (stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(stream).lines();
            for _message in ["hello", "request"] {
                lines.next_line().await.unwrap();
            }
            drop(lines);
            // The second connection goes to the process that stops.
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
            // The next server process has the connections after that.
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let server = server.clone();
                tokio::spawn(
                    async move { serve_connection(&server, stream, SESSION_IDLE_LIMIT).await },
                );
            }
        });
        let opts = client_opts(&[
            "--server",
            &address,
            "--connect-timeout",
            "5",
            "crash-server",
            "--one-in",
            "1",
            "--min-uptime",
            "0",
        ]);

        let result = run_with_checks(&opts, &mut rng, "crash").await;

        assert!(result.is_ok(), "{result:?}");
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        assert!(sql_log.contains("PRAGMA integrity_check;"), "{sql_log}");
    }

    #[tokio::test]
    async fn the_check_after_the_faults_stops_if_the_server_stops_again_and_again() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                accepted.fetch_add(1, Ordering::SeqCst);
                drop(stream);
            }
        });
        let mut rng = CommandRng::new(7);
        let command = Command::CHECK_AFTER_FAULTS;
        let timeout = Duration::from_secs(10);

        let result = run_after_server_stop(&command, &address, &mut rng, "check", timeout).await;

        assert!(matches!(result, Err(Stop::Disconnected(_))), "{result:?}");
        assert_eq!(connections.load(Ordering::SeqCst), COMMAND_RESTARTS + 1);
    }

    #[tokio::test]
    async fn the_check_after_the_faults_ends_its_liveness_message_if_the_server_goes_away() {
        use tokio::io::AsyncWriteExt;

        use crate::protocol::{Schema, Workload};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // This server says that it has no other session, that the
            // faults are off, and that it has a database. Then it goes away
            // when it gets the first statement of the check.
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            lines.next_line().await.unwrap();
            let workload = Response::Workload(Workload {
                tx_mode: TxMode::SQLite,
                vfs: None,
                schema: Arc::new(Schema::Tables(Vec::new())),
                busy_timeout_ms: 1000,
                triggers: false,
            });
            for answer in [Response::Done, Response::Done, workload] {
                lines.next_line().await.unwrap();
                let mut line = serde_json::to_string(&answer).unwrap();
                line.push('\n');
                write.write_all(line.as_bytes()).await.unwrap();
            }
            lines.next_line().await.unwrap();
        });
        let mut rng = CommandRng::new(7);
        let mut session = connect(&address, "check").await;

        let result = commands::run(
            &Command::CHECK_AFTER_FAULTS,
            &mut session,
            &mut rng,
            "check",
        )
        .await;

        assert!(matches!(result, Err(Stop::Disconnected(_))), "{result:?}");
        // The runtime of this test has one thread, which ran the command.
        let sent = crate::events::SENT.take();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert!(
            sent[0].starts_with("stress_transaction_started "),
            "{sent:?}"
        );
        assert!(
            sent[1].starts_with("stress_transaction_finished ")
                && sent[1].ends_with(" interrupted"),
            "{sent:?}"
        );
    }

    #[test]
    fn only_the_first_server_process_of_a_directory_starts_first() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("stress.db.started");

        assert!(first_start(&marker));
        assert!(!first_start(&marker));
        // A file that the process cannot make shows nothing about the
        // processes before this one, so this is not a first start.
        assert!(!first_start(&dir.path().join("missing/stress.db.started")));
    }

    #[test]
    fn only_a_signal_from_the_program_shows_a_fault() {
        // A server process exits with 0 after an assertion that it
        // reported, with 1 after a request to stop, and with 101 after a
        // panic that it reported.
        for status in [0, 1, 101, 127, 128] {
            assert_eq!(fault_signal(status), None, "status {status}");
        }
        // SIGHUP, SIGINT, SIGQUIT, SIGKILL and SIGTERM.
        for status in [129, 130, 131, 137, 143] {
            assert_eq!(fault_signal(status), None, "status {status}");
        }
        // SIGILL, SIGABRT, SIGBUS, SIGFPE and SIGSEGV.
        for (status, signal) in [(132, 4), (134, 6), (135, 7), (136, 8), (139, 11)] {
            assert_eq!(fault_signal(status), Some(signal), "status {status}");
        }
        // The largest signal number is 64.
        assert_eq!(fault_signal(192), Some(64));
        assert_eq!(fault_signal(193), None);
        assert_eq!(fault_signal(255), None);
    }

    /// Give the values of the liveness table. A client does not get rows,
    /// thus the test reads them in the server.
    async fn liveness_values(server: &Server) -> Vec<i64> {
        let reader = server.open_session("reader");
        let rows = server
            .query(reader, "SELECT value FROM stress_liveness")
            .await
            .unwrap();
        server.close_session(reader).await;
        rows.iter()
            .map(|row| *row[0].as_integer().unwrap())
            .collect()
    }

    /// Start a server on a free port, and give the server and its address.
    async fn start_server(
        db_file: &std::path::Path,
        idle_limit: Duration,
    ) -> (Arc<Server>, String) {
        let server = Server::new(db_file.to_str().unwrap().to_string(), true).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accepting = server.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let server = accepting.clone();
                tokio::spawn(async move { serve_connection(&server, stream, idle_limit).await });
            }
        });
        (server, address)
    }

    async fn connect(address: &str, label: &str) -> Session {
        let deadline = Instant::now() + Duration::from_secs(5);
        Session::tcp(Client::connect(address, label, deadline).await.unwrap())
    }

    fn setup_command(args: &[&str]) -> Command {
        let mut all = vec!["setup"];
        all.extend(args);
        client_opts(&all).command
    }

    /// Give the options of `turso_stress_server client` with these arguments.
    fn client_opts(args: &[&str]) -> ClientOpts {
        use clap::Parser;

        let mut all = vec!["turso_stress_server", "client"];
        all.extend(args);
        match crate::opts::Opts::parse_from(all).mode {
            Some(crate::opts::Mode::Client(client)) => client,
            _ => panic!("the arguments select the client mode"),
        }
    }
}
