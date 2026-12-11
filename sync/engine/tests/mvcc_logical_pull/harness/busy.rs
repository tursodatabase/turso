//! Helpers for tests whose app threads run next to pulls and checkpoints.

use std::thread;
use std::time::{Duration, Instant};

use turso_core::LimboError;
use turso_sync_engine::errors::Error;
use turso_sync_engine::Result;

/// How long [retry_on_busy] retries an operation.
pub const BUSY_LIMIT: Duration = Duration::from_secs(10);

/// Runs `operation` again while it fails with Busy, for up to [BUSY_LIMIT].
pub fn retry_on_busy(mut operation: impl FnMut() -> Result<()>) -> Result<()> {
    let started = Instant::now();
    loop {
        match operation() {
            Err(error) if is_busy(&error) && started.elapsed() < BUSY_LIMIT => {
                thread::sleep(Duration::from_millis(1));
            }
            result => return result,
        }
    }
}

/// Whether `error` says that another connection holds a lock.
pub fn is_busy(error: &Error) -> bool {
    match error {
        Error::TursoError(LimboError::Busy | LimboError::BusySnapshot) => true,
        other => other.to_string().contains("Database is busy"),
    }
}

/// Adds the step and round to `error`.
pub fn step_error(step: &str, round: usize, error: Error) -> Error {
    Error::DatabaseSyncEngineError(format!("{step} in round {round}: {error:?}"))
}
