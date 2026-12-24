use std::fs::File;
use std::io::LineWriter;
use std::io::Write;
use turso_stress::sync::{Arc, StdMutex};

/// SqlLog uses [StdMutex] instead of [AsyncMutex] (shuttle-instrumented) because
/// we don't care about Shuttle intercepting invocations on the logger.
type SqlLog = Arc<StdMutex<LogFile>>;

struct LogFile {
    /// The log writes each line to the file immediately. The server does not
    /// stop in an orderly way, and the last lines before a failure are the
    /// ones that a reader needs.
    lines: LineWriter<File>,
    /// True after a write failed, until a write completes again. The logger
    /// reports only the first failure of such a sequence.
    failed: bool,
}

#[derive(Clone)]
pub(crate) struct SqlLogger {
    log: SqlLog,
}

impl SqlLogger {
    /// Open the log file. With `append`, the log continues after the lines
    /// that an earlier process wrote. Without it, the log starts empty.
    pub(crate) fn new(sql_log_path: &str, append: bool) -> Result<Self, std::io::Error> {
        let file = File::options()
            .create(true)
            .write(true)
            .append(append)
            .truncate(!append)
            .open(sql_log_path)?;
        let log: SqlLog = Arc::new(StdMutex::new(LogFile {
            lines: LineWriter::new(file),
            failed: false,
        }));
        Ok(Self { log })
    }

    pub(crate) fn log_result<T>(&self, session: &str, sql: &str, result: &Result<T, turso::Error>) {
        match result {
            Ok(_) => {
                self.log(session, sql, "OK");
            }
            Err(turso::Error::Busy(e)) => {
                self.log(session, sql, &format!("ERROR(busy): {e}"));
            }
            Err(turso::Error::DatabaseFull(e)) => {
                self.log(session, sql, &format!("ERROR(database_full): {e}"));
            }
            Err(turso::Error::IoError(std::io::ErrorKind::StorageFull, _)) => {
                self.log(session, sql, "ERROR(io): StorageFull");
            }
            Err(turso::Error::BusySnapshot(e)) => {
                self.log(session, sql, &format!("ERROR(busy_snapshot): {e}"));
            }
            Err(turso::Error::IoError(kind, op)) => {
                self.log(session, sql, &format!("ERROR(io): {op}: {kind:?}"));
            }
            Err(turso::Error::Corrupt(e)) => {
                self.log(session, sql, &format!("ERROR(corrupt): {e}"));
            }
            Err(turso::Error::Constraint(e)) => {
                self.log(session, sql, &format!("ERROR(constraint): {e}"));
            }
            Err(e) => {
                self.log(session, sql, &format!("ERROR: {e}"));
            }
        }
    }

    /// Write a statement and its result. `session` is the label of the session
    /// that ran the statement.
    pub(crate) fn log(&self, session: &str, sql: &str, result: &str) {
        let sql = sql.trim().trim_end_matches(';');
        let mut log = self.log.lock().unwrap();
        // The log only helps a person to examine a run. A disk fault can make
        // a write to it fail, and the server must continue after that.
        match writeln!(log.lines, "{sql}; -- [session:{session}] {result}") {
            Ok(()) => log.failed = false,
            Err(error) => {
                if !std::mem::replace(&mut log.failed, true) {
                    eprintln!("cannot write to the SQL log: {error}");
                }
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::SqlLogger;

    #[test]
    fn a_failed_write_to_the_log_does_not_stop_the_server() {
        // Each write to this device fails with the error of a full disk.
        let logger = SqlLogger::new("/dev/full", true).unwrap();
        logger.log("0:test", "SELECT 1", "OK");
        logger.log("0:test", "SELECT 2", "OK");
    }
}
