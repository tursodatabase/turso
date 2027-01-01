use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::LineWriter;
use std::io::Write;
use std::time::{Duration, Instant};
use turso_stress_server::sync::{Arc, StdMutex};

/// The logger keeps this number of the last lines of the log in memory.
pub(crate) const RECENT_LINES: usize = 100;

/// The logger keeps this number of the lines of one open transaction in
/// memory: the first line, and the last lines.
const TRANSACTION_LINES: usize = 24;

/// The logger keeps this number of characters of a statement in memory, and
/// this number of characters of its result. A statement of the workload can
/// have a value of many kilobytes.
const KEPT_CHARS: usize = 200;

/// One server process writes this number of reports. Antithesis limits the
/// output of a run, and a failure that occurs again adds little.
const MAX_REPORTS: usize = 2;

/// Each line of a report starts with this text, so that a search finds the
/// lines in the output of a run.
const REPORT_PREFIX: &str = "stress report:";

/// The log uses [StdMutex], which Shuttle does not instrument. The lock of
/// the logger is not a point where Shuttle must try a different schedule.
type SqlLog = Arc<StdMutex<LogFile>>;

struct LogFile {
    /// The log writes each line to the file immediately. The server does not
    /// stop in an orderly way, and the last lines before a failure are the
    /// ones that a reader needs.
    lines: LineWriter<File>,
    /// True after a write failed, until a write completes again. The logger
    /// reports only the first failure of such a sequence.
    failed: bool,
    history: History,
}

/// The part of the log that the logger keeps in memory. The SQL log is a
/// file on the disk of the server, and a person who reads the output of a
/// run does not have it. Thus the server writes this part to its output when
/// it finds a failure.
#[derive(Default)]
struct History {
    /// The number of lines that the logger got. A line has this number in a
    /// report, so that the report shows the sequence and the lines that it
    /// does not have.
    lines: u64,
    /// The last lines of the log. The oldest line is first.
    recent: VecDeque<(u64, String)>,
    /// The lines of each session since its open transaction started.
    transactions: BTreeMap<String, Vec<(u64, String)>>,
    /// The statements that run at this time, in the sequence of their start.
    running: BTreeMap<u64, Running>,
    /// The number of statements that started.
    started: u64,
    /// The number of reports that the logger gave.
    reports: usize,
}

/// A statement that runs.
struct Running {
    /// The statement, as a report shows it.
    line: String,
    started: Instant,
}

#[derive(Clone)]
pub(crate) struct SqlLogger {
    log: SqlLog,
}

/// A statement that runs. The logger forgets the statement when this value
/// goes away, also when the task of the statement stops before its end.
pub(crate) struct RunningStatement<'a> {
    logger: &'a SqlLogger,
    id: u64,
}

impl Drop for RunningStatement<'_> {
    fn drop(&mut self) {
        // A panic of a different task can poison the lock. A second panic
        // in this function stops the process without the message of the
        // first one.
        if let Ok(mut log) = self.logger.log.lock() {
            log.history.running.remove(&self.id);
        }
    }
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
            history: History::default(),
        }));
        Ok(Self { log })
    }

    /// Tell the logger that a statement of `session` starts. A report shows
    /// the statement as one that runs, until the value that this function
    /// gives goes away.
    pub(crate) fn start(&self, session: &str, sql: &str) -> RunningStatement<'_> {
        let mut log = self.log.lock().unwrap();
        let history = &mut log.history;
        let id = history.started;
        history.started += 1;
        let line = format!(
            "{}; -- [session:{session}] started after #{}",
            shortened(clean(sql), KEPT_CHARS),
            history.lines
        );
        let started = Instant::now();
        history.running.insert(id, Running { line, started });
        RunningStatement { logger: self, id }
    }

    /// Give the report of a failure that the server found in `session`, for
    /// the output of the server: the statements of the open transactions, the
    /// last lines of the log, and the statements that run. Also write the
    /// failure to the log. The result is `None` after `MAX_REPORTS` reports.
    pub(crate) fn failure_report(&self, session: &str, cause: &str) -> Option<String> {
        let report = self.log.lock().unwrap().history.report(session, cause);
        // The report names the cause, so it does not need this line.
        self.log(session, "-- the server found a failure", cause);
        report
    }

    /// Give the statements that run at this time, in the sequence of their
    /// start.
    pub(crate) fn running(&self) -> Vec<String> {
        self.running_for(Duration::ZERO)
            .into_iter()
            .map(|(_, line)| line)
            .collect()
    }

    /// Give the statements that run at this time and that started the time
    /// `age` ago or earlier, in the sequence of their start. Each statement
    /// has the number that identifies it for [`Self::still_running`].
    pub(crate) fn running_for(&self, age: Duration) -> Vec<(u64, String)> {
        let log = self.log.lock().unwrap();
        let running = log.history.running.iter();
        running
            .filter(|(_, statement)| statement.started.elapsed() >= age)
            .map(|(id, statement)| (*id, statement.line.clone()))
            .collect()
    }

    /// Give the statements of `ids` that run at this time.
    pub(crate) fn still_running(&self, ids: &[u64]) -> Vec<String> {
        let log = self.log.lock().unwrap();
        ids.iter()
            .filter_map(|id| log.history.running.get(id))
            .map(|statement| statement.line.clone())
            .collect()
    }

    pub(crate) fn log_result<T>(&self, session: &str, sql: &str, result: &Result<T, turso::Error>) {
        self.log(session, sql, &result_text(result));
    }

    /// Write a statement and its result. `session` is the label of the session
    /// that ran the statement.
    pub(crate) fn log(&self, session: &str, sql: &str, result: &str) {
        self.write(session, sql, result, None);
    }

    /// Write a statement that a connection of the database ran, and its
    /// result. `in_transaction` is true if the connection has an open
    /// transaction after the statement.
    pub(crate) fn log_statement(
        &self,
        session: &str,
        sql: &str,
        result: &str,
        in_transaction: bool,
    ) {
        self.write(session, sql, result, Some(in_transaction));
    }

    /// Forget the open transaction of a session whose connection is gone.
    pub(crate) fn forget_transaction(&self, session: &str) {
        self.log
            .lock()
            .unwrap()
            .history
            .transactions
            .remove(session);
    }

    /// Forget the open transactions of all the sessions. The server calls
    /// this function when it closes the database, because the connections go
    /// away then.
    pub(crate) fn forget_transactions(&self) {
        self.log.lock().unwrap().history.transactions.clear();
    }

    fn write(&self, session: &str, sql: &str, result: &str, in_transaction: Option<bool>) {
        let sql = clean(sql);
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
        log.history.keep(session, sql, result, in_transaction);
    }
}

impl History {
    /// Keep a line of the log. `in_transaction` is `None` for a line that is
    /// not a statement of a connection.
    fn keep(&mut self, session: &str, sql: &str, result: &str, in_transaction: Option<bool>) {
        self.lines += 1;
        let line = format!(
            "#{} {}; -- [session:{session}] {}",
            self.lines,
            shortened(sql, KEPT_CHARS),
            shortened(result, KEPT_CHARS)
        );
        match in_transaction {
            Some(true) => {
                let transaction = match self.transactions.get_mut(session) {
                    Some(transaction) => transaction,
                    None => self.transactions.entry(session.to_string()).or_default(),
                };
                if transaction.len() == TRANSACTION_LINES {
                    // The first line shows how the transaction started.
                    transaction.remove(1);
                }
                transaction.push((self.lines, line.clone()));
            }
            Some(false) => {
                self.transactions.remove(session);
            }
            None => {}
        }
        if self.recent.len() == RECENT_LINES {
            self.recent.pop_front();
        }
        self.recent.push_back((self.lines, line));
    }

    fn report(&mut self, session: &str, cause: &str) -> Option<String> {
        if self.reports == MAX_REPORTS {
            return None;
        }
        self.reports += 1;
        // A line can be in the two sources. The map has each line one time,
        // in the sequence of the log.
        let logged: BTreeMap<u64, &str> = self
            .transactions
            .values()
            .flatten()
            .chain(&self.recent)
            .map(|(number, line)| (*number, line.as_str()))
            .collect();
        let cause = shortened(cause, KEPT_CHARS);
        let reports = self.reports;
        let mut lines = vec![
            format!("report {reports} of at most {MAX_REPORTS} of this server process"),
            format!("failure in session {session}: {cause}"),
            "the statements of the open transactions, and the last lines of the SQL log:"
                .to_string(),
        ];
        lines.extend(logged.values().map(|line| line.to_string()));
        lines.push("the statements that run at this time:".to_string());
        lines.extend(self.running.values().map(|running| running.line.clone()));
        lines.push("end of the report".to_string());
        Some(
            lines
                .iter()
                .map(|line| format!("{REPORT_PREFIX} {line}\n"))
                .collect(),
        )
    }
}

/// Give the text of a result for the log.
pub(crate) fn result_text<T>(result: &Result<T, turso::Error>) -> String {
    match result {
        Ok(_) => "OK".to_string(),
        Err(turso::Error::Busy(e)) => format!("ERROR(busy): {e}"),
        Err(turso::Error::DatabaseFull(e)) => format!("ERROR(database_full): {e}"),
        Err(turso::Error::IoError(std::io::ErrorKind::StorageFull, _)) => {
            "ERROR(io): StorageFull".to_string()
        }
        Err(turso::Error::BusySnapshot(e)) => format!("ERROR(busy_snapshot): {e}"),
        Err(turso::Error::IoError(kind, op)) => format!("ERROR(io): {op}: {kind:?}"),
        Err(turso::Error::Corrupt(e)) => format!("ERROR(corrupt): {e}"),
        Err(turso::Error::Constraint(e)) => format!("ERROR(constraint): {e}"),
        Err(e) => format!("ERROR: {e}"),
    }
}

/// Give `text` if it has at most `chars` characters. If not, give its first
/// `chars` characters and `...`.
pub(crate) fn shortened(text: &str, chars: usize) -> Cow<'_, str> {
    match text.char_indices().nth(chars) {
        Some((end, _)) => Cow::Owned(format!("{}...", &text[..end])),
        None => Cow::Borrowed(text),
    }
}

/// Give a statement as the log has it.
fn clean(sql: &str) -> &str {
    sql.trim().trim_end_matches(';')
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{shortened, SqlLogger, KEPT_CHARS, MAX_REPORTS, RECENT_LINES, TRANSACTION_LINES};

    /// Make a logger that writes to a file in `dir`.
    fn logger_in(dir: &tempfile::TempDir) -> SqlLogger {
        SqlLogger::new(dir.path().join("log.sql").to_str().unwrap(), false).unwrap()
    }

    /// Give the lines of a report without the text that starts each line.
    fn lines_of(report: &str) -> Vec<&str> {
        report
            .lines()
            .map(|line| line.strip_prefix("stress report: ").unwrap())
            .collect()
    }

    #[test]
    fn the_logger_gives_the_statements_that_run_for_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let logger = logger_in(&dir);
        let old = logger.start("1:old", "SELECT 1");
        std::thread::sleep(Duration::from_millis(400));
        let new = logger.start("2:new", "SELECT 2");
        let old_line = "SELECT 1; -- [session:1:old] started after #0";
        let new_line = "SELECT 2; -- [session:2:new] started after #0";

        let lines = |statements: Vec<(u64, String)>| -> Vec<String> {
            statements.into_iter().map(|(_, line)| line).collect()
        };
        assert_eq!(
            lines(logger.running_for(Duration::from_millis(200))),
            [old_line]
        );
        let all = logger.running_for(Duration::ZERO);
        let ids: Vec<u64> = all.iter().map(|(id, _)| *id).collect();
        assert_eq!(lines(all), [old_line, new_line]);
        assert_eq!(logger.running(), [old_line, new_line]);

        // The numbers continue to identify the statements that run.
        assert_eq!(logger.still_running(&ids), [old_line, new_line]);
        drop(old);
        assert_eq!(logger.still_running(&ids), [new_line]);
        drop(new);
        assert!(logger.still_running(&ids).is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_write_to_the_log_does_not_stop_the_server() {
        // Each write to this device fails with the error of a full disk.
        let logger = SqlLogger::new("/dev/full", true).unwrap();
        logger.log("0:test", "SELECT 1", "OK");
        logger.log("0:test", "SELECT 2", "OK");
        // The logger keeps the lines in memory.
        let report = logger.failure_report("0:test", "a cause").unwrap();
        assert!(
            report.contains("#2 SELECT 2; -- [session:0:test] OK"),
            "{report}"
        );
    }

    #[test]
    fn a_report_has_the_open_transactions_the_last_lines_and_the_statements_that_run() {
        let dir = tempfile::tempdir().unwrap();
        let logger = logger_in(&dir);
        logger.log("server", "-- the server process starts", "OK");
        logger.log_statement("1:writer conn:0", "BEGIN CONCURRENT", "OK", true);
        logger.log_statement("1:writer conn:0", "INSERT INTO t VALUES (1);", "OK", true);
        logger.log_statement("2:reader conn:1", "BEGIN", "OK", true);
        logger.log_statement("2:reader conn:1", "COMMIT", "OK", false);
        // These lines push the lines before them out of the last lines.
        for _ in 0..RECENT_LINES {
            logger.log_statement("3:other conn:2", "SELECT 1", "OK", false);
        }
        let commit = logger.start("1:writer conn:0", "COMMIT");
        let ended = logger.start("3:other conn:2", "SELECT 2");
        drop(ended);

        let report = logger
            .failure_report("4:check conn:3", "the index disagrees")
            .unwrap();
        let lines = lines_of(&report);
        let last = 5 + RECENT_LINES;
        assert_eq!(
            lines[..5],
            [
                format!("report 1 of at most {MAX_REPORTS} of this server process").as_str(),
                "failure in session 4:check conn:3: the index disagrees",
                "the statements of the open transactions, and the last lines of the SQL log:",
                "#2 BEGIN CONCURRENT; -- [session:1:writer conn:0] OK",
                "#3 INSERT INTO t VALUES (1); -- [session:1:writer conn:0] OK",
            ]
        );
        // The transaction of the reader ended, and its lines are too old.
        assert_eq!(lines[5], "#6 SELECT 1; -- [session:3:other conn:2] OK");
        assert_eq!(
            lines[4 + RECENT_LINES..],
            [
                format!("#{last} SELECT 1; -- [session:3:other conn:2] OK").as_str(),
                "the statements that run at this time:",
                format!("COMMIT; -- [session:1:writer conn:0] started after #{last}").as_str(),
                "end of the report",
            ]
        );
        drop(commit);

        // The log file has the failure, after the lines of the statements.
        let log = std::fs::read_to_string(dir.path().join("log.sql")).unwrap();
        assert_eq!(
            log.lines().last(),
            Some("-- the server found a failure; -- [session:4:check conn:3] the index disagrees")
        );
        assert_eq!(log.lines().count(), last + 1);
    }

    #[test]
    fn a_report_does_not_have_a_transaction_that_ended_or_whose_connection_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let logger = logger_in(&dir);
        let old = |session: &str| {
            logger.log_statement(session, "BEGIN", "OK", true);
        };
        old("1:ended conn:0");
        logger.log_statement("1:ended conn:0", "ROLLBACK", "OK", false);
        old("2:gone conn:1");
        logger.forget_transaction("2:gone conn:1");
        old("3:closed conn:2");
        old("4:closed conn:3");
        logger.forget_transactions();
        old("5:open conn:4");
        for _ in 0..RECENT_LINES {
            logger.log("server", "-- a line", "OK");
        }

        let report = logger.failure_report("server", "a cause").unwrap();
        let begins: Vec<&str> = lines_of(&report)
            .into_iter()
            .filter(|line| line.contains(" BEGIN; "))
            .collect();
        assert_eq!(begins, ["#6 BEGIN; -- [session:5:open conn:4] OK"]);
    }

    #[test]
    fn a_report_has_the_first_line_and_the_last_lines_of_a_long_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let logger = logger_in(&dir);
        let statements = TRANSACTION_LINES + RECENT_LINES + 10;
        logger.log_statement("1:long conn:0", "BEGIN", "OK", true);
        for number in 2..=statements {
            let sql = format!("INSERT INTO t VALUES ({number})");
            logger.log_statement("1:long conn:0", &sql, "OK", true);
        }
        for _ in 0..RECENT_LINES {
            logger.log("server", "-- a line", "OK");
        }

        let report = logger.failure_report("server", "a cause").unwrap();
        let of_transaction: Vec<&str> = lines_of(&report)
            .into_iter()
            .filter(|line| line.contains("[session:1:long conn:0]"))
            .collect();
        assert_eq!(of_transaction.len(), TRANSACTION_LINES);
        assert_eq!(of_transaction[0], "#1 BEGIN; -- [session:1:long conn:0] OK");
        let first_kept = statements - (TRANSACTION_LINES - 1) + 1;
        assert!(
            of_transaction[1].starts_with(&format!("#{first_kept} INSERT")),
            "{of_transaction:?}"
        );
        assert!(
            of_transaction[TRANSACTION_LINES - 1].starts_with(&format!("#{statements} INSERT")),
            "{of_transaction:?}"
        );
    }

    #[test]
    fn a_server_process_gives_a_limited_number_of_reports_of_limited_size() {
        const SESSIONS: usize = 16;
        let dir = tempfile::tempdir().unwrap();
        let logger = logger_in(&dir);
        // A statement and a result of the workload can be very long, and a
        // character can have more than one byte.
        let long = "é".repeat(10 * KEPT_CHARS);
        for session in 0..SESSIONS {
            let session = format!("{session}:large-values conn:{session}");
            for _ in 0..TRANSACTION_LINES + 1 {
                logger.log_statement(&session, &long, &long, true);
            }
        }
        let running: Vec<_> = (0..SESSIONS)
            .map(|_| logger.start("0:large-values conn:0", &long))
            .collect();

        for _ in 0..MAX_REPORTS {
            let report = logger.failure_report("server", &long).unwrap();
            let lines = lines_of(&report);
            let most = SESSIONS * TRANSACTION_LINES + RECENT_LINES + SESSIONS + 5;
            assert!(lines.len() <= most, "{} lines", lines.len());
            let longest = lines.iter().map(|line| line.chars().count()).max();
            assert!(longest < Some(2 * KEPT_CHARS + 100), "{longest:?}");
        }
        assert_eq!(logger.failure_report("server", "a cause"), None);
        drop(running);
    }

    #[test]
    fn a_shortened_text_has_a_limited_number_of_characters() {
        assert_eq!(shortened("abc", 3), "abc");
        assert_eq!(shortened("abcd", 3), "abc...");
        assert_eq!(shortened("ééé", 2), "éé...");
    }
}
