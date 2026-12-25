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

use crate::commands::{self, Command};
use crate::logging::Tracer;
use crate::opts::{ClientOpts, ServerOpts};
use crate::protocol::{Hello, Request, Response};
use crate::rng::CommandRng;
use crate::server::{Server, SessionId};
use crate::session::{Session, Stop};

/// The time between two tries to connect to the server.
const CONNECT_PAUSE: Duration = Duration::from_millis(200);

/// The number of times that the check after the faults starts again when
/// the server stops during the check.
const CHECK_RESTARTS: usize = 3;

/// The client side of a TCP connection to the server.
pub(crate) struct Client {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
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
        std::process::abort();
    }));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the server makes its runtime");
    match runtime.block_on(serve(opts)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("the server stopped: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(opts: ServerOpts) -> std::io::Result<()> {
    // The server makes the directory of the database, and the events are in
    // the same directory. The events of a server process that stopped show
    // what it did before the stop, so the file keeps them.
    let tracing_log = format!("{}.jsonl", opts.db_file);
    let server = Server::new(opts.db_file, true)?;
    let _tracer = Tracer::to_file(&tracing_log, true)?;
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
            if let Err(error) = serve_connection(&server, stream).await {
                eprintln!("the connection from {peer} failed: {error}");
            }
        });
    }
}

async fn serve_connection(server: &Server, stream: TcpStream) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    let Some(hello) = lines.next_line().await? else {
        return Ok(());
    };
    let hello: Hello = serde_json::from_str(&hello)?;
    let session = server.open_session(&hello.label);
    let result = serve_requests(server, session, &mut lines, &mut write).await;
    server.close_session(session).await;
    result
}

async fn serve_requests(
    server: &Server,
    session: SessionId,
    lines: &mut Lines<BufReader<OwnedReadHalf>>,
    write: &mut OwnedWriteHalf,
) -> std::io::Result<()> {
    while let Some(line) = lines.next_line().await? {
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
    let deadline = Instant::now() + Duration::from_secs(opts.connect_timeout);
    let mut result = match &opts.command {
        Command::EventuallyCheck => {
            let result = check_after_faults(&opts.server, &mut rng, &label, deadline).await;
            if let Err(Stop::Disconnected(cause)) = &result {
                turso_macros::turso_assert_unreachable!("the stress server does not answer after the faults stopped", { "cause": cause });
            }
            result
        }
        command => run_command(command, &opts.server, &mut rng, &label, deadline).await,
    };
    if matches!(opts.command, Command::CrashServer { .. }) && result.is_ok() {
        // The server starts again after the stop. The check shows that Turso
        // recovers the database of a process that stopped without a close.
        result = run_command(
            &Command::IntegrityCheck,
            &opts.server,
            &mut rng,
            &label,
            deadline,
        )
        .await;
    }
    match result {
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

/// Run the check after the faults. The faults stopped, so the server must
/// answer. It can need some time to start again after the last fault.
async fn check_after_faults(
    address: &str,
    rng: &mut CommandRng,
    label: &str,
    deadline: Instant,
) -> Result<(), Stop> {
    let command = Command::EventuallyCheck;
    let mut result = run_command(&command, address, rng, label, deadline).await;
    // The last fault can stop the server after the check connects. A server
    // that stops again and again stops because of the check, for example on
    // an engine bug that it reported. Each new server process writes the
    // catalog of all its assertions to the output of Antithesis, so the
    // number of tries has a limit.
    let mut restarts = 0;
    while matches!(result, Err(Stop::Disconnected(_)))
        && restarts < CHECK_RESTARTS
        && Instant::now() < deadline
    {
        restarts += 1;
        tokio::time::sleep(CONNECT_PAUSE).await;
        result = run_command(&command, address, rng, label, deadline).await;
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
            match TcpStream::connect(address).await {
                Ok(stream) => break stream,
                Err(error) if Instant::now() >= deadline => {
                    return Err(format!("cannot connect to {address}: {error}"));
                }
                Err(_) => tokio::time::sleep(CONNECT_PAUSE).await,
            }
        };
        stream
            .set_nodelay(true)
            .map_err(|error| error.to_string())?;
        let (read, write) = stream.into_split();
        let mut client = Self {
            lines: BufReader::new(read).lines(),
            write,
        };
        let hello = Hello {
            label: label.to_string(),
        };
        client.send(&hello).await?;
        Ok(client)
    }

    pub(crate) async fn call(&mut self, request: &Request) -> Result<Response, String> {
        self.send(request).await?;
        let line = self
            .lines
            .next_line()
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use tokio::net::TcpListener;

    use super::{check_after_faults, serve_connection, Client, CHECK_RESTARTS};
    use crate::commands::{self, Command};
    use crate::protocol::{Check, Response, TxMode, Value};
    use crate::rng::CommandRng;
    use crate::server::Server;
    use crate::session::{Session, Stop};

    #[tokio::test]
    async fn commands_run_over_tcp() {
        let dir = tempfile::tempdir().unwrap();
        let address = start_server(&dir.path().join("test.db")).await;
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
            Command::Reopen,
            Command::SqliteIntegrityCheck,
            Command::EventuallyCheck,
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
        let address = start_server(&dir.path().join("test.db")).await;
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
        let rows = session
            .query("SELECT value FROM stress_liveness")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows, vec![vec![Value::Integer(8)]]);
    }

    #[tokio::test]
    async fn a_check_that_fails_is_a_failure_of_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let address = start_server(&dir.path().join("test.db")).await;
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
        let answer: Result<Response, String> =
            client.call(&crate::protocol::Request::Describe).await;
        assert!(answer.is_err());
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
        let deadline = Instant::now() + Duration::from_secs(10);

        let result = check_after_faults(&address, &mut rng, "check", deadline).await;

        assert!(matches!(result, Err(Stop::Disconnected(_))), "{result:?}");
        assert_eq!(connections.load(Ordering::SeqCst), CHECK_RESTARTS + 1);
    }

    /// Start a server on a free port, and give its address.
    async fn start_server(db_file: &std::path::Path) -> String {
        let server = Server::new(db_file.to_str().unwrap().to_string(), true).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let server = server.clone();
                tokio::spawn(async move { serve_connection(&server, stream).await });
            }
        });
        address
    }

    async fn connect(address: &str, label: &str) -> Session {
        let deadline = Instant::now() + Duration::from_secs(5);
        Session::tcp(Client::connect(address, label, deadline).await.unwrap())
    }

    fn setup_command(args: &[&str]) -> Command {
        use clap::Parser;

        let mut all = vec!["turso_stress", "client", "setup"];
        all.extend(args);
        match crate::opts::Opts::parse_from(all).mode {
            Some(crate::opts::Mode::Client(client)) => client.command,
            _ => panic!("the arguments select the client mode"),
        }
    }
}
