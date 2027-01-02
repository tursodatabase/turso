use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{reload, EnvFilter};

/// Antithesis moves fast through the time in which each process is idle. The
/// stress server runs for the full timeline, so the thread that reads the
/// log level must not wake many times each second.
const LOG_LEVEL_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
const LOG_LEVEL_FILE: &str = "RUST_LOG";

type LogLevelReloadHandle = reload::Handle<EnvFilter, tracing_subscriber::Registry>;

pub(crate) struct Tracer {
    _guard: WorkerGuard,
}

impl Tracer {
    /// Write the events of this process to the standard output. A test
    /// command does this, because its driver keeps the output of the command.
    #[cfg(not(shuttle))]
    pub(crate) fn to_stdout() {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        if let Err(e) = tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stdout)
                    .with_ansi(false),
            )
            .try_init()
        {
            println!("Unable to setup tracing: {e:?}");
        }
    }

    /// Write the events of this process to a file, as JSON lines. With
    /// `append`, the file keeps the events of the processes before this one.
    pub(crate) fn to_file(log_path: &str, append: bool) -> Result<Self, std::io::Error> {
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .append(append)
            .truncate(!append)
            .open(log_path)?;
        let (non_blocking, guard) = tracing_appender::non_blocking(log_file);
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        let (filter_layer, reload_handle) = reload::Layer::new(filter);

        if let Err(e) = tracing_subscriber::registry()
            .with(filter_layer)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(non_blocking)
                    .with_ansi(false)
                    .with_line_number(true)
                    .with_thread_ids(true)
                    .json(),
            )
            .try_init()
        {
            println!("Unable to setup tracing appender: {e:?}");
        }

        Self::spawn_log_level_watcher(reload_handle);

        Ok(Self { _guard: guard })
    }

    /// Spawns a background thread that watches for a RUST_LOG file and dynamically
    /// updates the log level when the file contents change.
    fn spawn_log_level_watcher(reload_handle: LogLevelReloadHandle) {
        std::thread::spawn(move || {
            let mut last_content: Option<String> = None;

            loop {
                std::thread::sleep(LOG_LEVEL_POLL_INTERVAL);

                let content = match std::fs::read_to_string(LOG_LEVEL_FILE) {
                    Ok(content) => content.trim().to_string(),
                    Err(_) => {
                        continue;
                    }
                };

                if last_content.as_ref() == Some(&content) {
                    continue;
                }

                match content.parse::<EnvFilter>() {
                    Ok(new_filter) => {
                        if let Err(e) = reload_handle.reload(new_filter) {
                            eprintln!("Failed to reload log filter: {e}");
                        } else {
                            last_content = Some(content);
                        }
                    }
                    Err(e) => {
                        eprintln!("Invalid log filter in {LOG_LEVEL_FILE}: {e}");
                        last_content = Some(content);
                    }
                }
            }
        });
    }
}
