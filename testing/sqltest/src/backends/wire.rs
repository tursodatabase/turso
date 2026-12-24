//! Runs a `@wire` test: sends its frontend messages to a server that speaks the
//! PostgreSQL wire protocol and shows each backend message as one line.

use super::{BackendError, MAIN_CONNECTION, QueryResult};
use crate::parser::ast::{WireStep, WireTest};
use std::collections::{HashMap, VecDeque};
use std::fmt::Write;
use std::time::Duration;
use turso_pg_client::{ConnParams, PgConn};

/// Runs `test` on new connections to the server of `params`. Each line of the
/// output is a row with one column.
pub(super) async fn run(
    params: &ConnParams,
    timeout: Duration,
    test: &WireTest,
) -> Result<QueryResult, BackendError> {
    let params = params.clone();
    let test = test.clone();
    let lines = tokio::task::spawn_blocking(move || run_blocking(&params, timeout, &test))
        .await
        .expect("wire test task panicked")
        .map_err(|e| match e {
            turso_pg_client::Error::Io(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                BackendError::Timeout(timeout)
            }
            e => BackendError::Execute(e.to_string()),
        })?;
    Ok(QueryResult::success(
        lines.into_iter().map(|line| vec![line]).collect(),
    ))
}

/// One connection of a `@wire` test.
struct Session {
    conn: PgConn,
    /// True after a CopyInResponse, until the server answers CopyDone or
    /// CopyFail
    in_copy: bool,
    /// The result format codes of each Bind that the server did not answer yet
    pending_binds: VecDeque<Vec<i16>>,
    /// The format codes of the columns of the next DataRow messages. One code
    /// applies to all columns.
    formats: Vec<i16>,
}

fn run_blocking(
    params: &ConnParams,
    timeout: Duration,
    test: &WireTest,
) -> turso_pg_client::Result<Vec<String>> {
    let mut lines = Vec::new();
    let mut sessions: HashMap<String, Session> = HashMap::new();
    let mut current = MAIN_CONNECTION.to_string();
    for step in &test.steps {
        let (tag, body) = match step {
            WireStep::Conn(name) => {
                current = name.clone();
                continue;
            }
            WireStep::Message { tag, body } => (*tag, body),
        };
        if !sessions.contains_key(&current) {
            match open(params, timeout, test, &mut lines)? {
                Some(session) => sessions.insert(current.clone(), session),
                // The server refused the connection. The ErrorResponse is the
                // last line, because no later message can reach the server.
                None => return Ok(lines),
            };
        }
        let session = sessions.get_mut(&current).expect("opened above");
        if tag == b'B' {
            session.pending_binds.push_back(result_formats(body));
        }
        session.conn.write_message(tag, body)?;
        // The server answers a Query or a Sync with messages up to
        // ReadyForQuery. In COPY IN mode it ignores Sync and Flush.
        let reads = if session.in_copy {
            !matches!(tag, b'd' | b'S' | b'H')
        } else {
            matches!(tag, b'Q' | b'S')
        };
        if reads {
            read_until_ready(session, test, &mut lines)?;
        }
    }
    Ok(lines)
}

/// Opens a connection and shows the messages of its startup. Returns `None`
/// when the server refuses the startup.
fn open(
    params: &ConnParams,
    timeout: Duration,
    test: &WireTest,
    lines: &mut Vec<String>,
) -> turso_pg_client::Result<Option<Session>> {
    let mut startup: Vec<(&str, &str)> = test
        .startup
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    if !startup.iter().any(|(key, _)| *key == "application_name") {
        startup.push(("application_name", "sqltest"));
    }
    let mut log = Vec::new();
    let result = PgConn::connect_with_log(params, &startup, &mut log);
    for (tag, body) in &log {
        if let Some(line) = render(*tag, body, test, &[]) {
            lines.push(line);
        }
    }
    let conn = match result {
        Ok(conn) => conn,
        Err(turso_pg_client::Error::Rejected(_)) => return Ok(None),
        Err(e) => return Err(e),
    };
    conn.set_read_timeout(Some(timeout))?;
    Ok(Some(Session {
        conn,
        in_copy: false,
        pending_binds: VecDeque::new(),
        formats: Vec::new(),
    }))
}

/// Reads and shows messages up to ReadyForQuery, or up to CopyInResponse.
fn read_until_ready(
    session: &mut Session,
    test: &WireTest,
    lines: &mut Vec<String>,
) -> turso_pg_client::Result<()> {
    loop {
        let (tag, body) = session.conn.read_message()?;
        match tag {
            b'2' => session.formats = session.pending_binds.pop_front().unwrap_or_default(),
            b'T' => session.formats = row_description_formats(&body),
            _ => {}
        }
        if let Some(line) = render(tag, &body, test, &session.formats) {
            lines.push(line);
        }
        match tag {
            b'Z' => {
                session.in_copy = false;
                session.pending_binds.clear();
                return Ok(());
            }
            b'G' => {
                session.in_copy = true;
                return Ok(());
            }
            _ => {}
        }
    }
}

/// The line of one backend message, or `None` for a message that the output
/// does not show.
fn render(tag: u8, body: &[u8], test: &WireTest, formats: &[i16]) -> Option<String> {
    let mut r = BodyReader(body);
    let line = match tag {
        b'T' => {
            let mut line = "T".to_string();
            for _ in 0..r.i16() {
                let name = r.cstr();
                r.skip(6); // table OID and column number
                let oid = r.u32();
                r.skip(6); // type size and type modifier
                let format = r.i16();
                write!(line, " {name}:{oid}").unwrap();
                if format != 0 {
                    write!(line, "/{format}").unwrap();
                }
            }
            line
        }
        b'D' => {
            let values: Vec<String> = (0..r.i16())
                .map(|i| {
                    let len = r.i32();
                    if len < 0 {
                        return String::new();
                    }
                    let value = r.take(len as usize);
                    let format = formats
                        .get(i as usize)
                        .or(formats.first().filter(|_| formats.len() == 1))
                        .copied()
                        .unwrap_or(0);
                    if format == 1 {
                        format!("\\x{}", hex(value))
                    } else {
                        String::from_utf8_lossy(value).into_owned()
                    }
                })
                .collect();
            format!("D {}", values.join("|"))
        }
        b'C' => format!("C {}", r.cstr()),
        b'Z' => format!("Z {}", char::from(r.take(1)[0])),
        b't' => {
            let mut line = "t".to_string();
            for _ in 0..r.i16() {
                write!(line, " {}", r.u32()).unwrap();
            }
            line
        }
        b'n' | b'1' | b'2' | b'3' | b's' | b'I' | b'c' => char::from(tag).to_string(),
        b'G' | b'H' => char::from(tag).to_string(),
        b'E' | b'N' => {
            let mut sqlstate = String::new();
            let mut message = String::new();
            loop {
                let field = r.take(1)[0];
                if field == 0 {
                    break;
                }
                let value = r.cstr();
                match field {
                    b'C' => sqlstate = value,
                    b'M' => message = value,
                    _ => {}
                }
            }
            let mut line = format!("{} {sqlstate}", char::from(tag));
            if test.show_messages {
                write!(line, " {message}").unwrap();
            }
            line
        }
        b'S' => {
            let name = r.cstr();
            let value = r.cstr();
            if !test.params.contains(&name) {
                return None;
            }
            format!("S {name}={value}")
        }
        b'd' => format!("d {}", escape(body)),
        // The key changes on each run.
        b'K' => return None,
        _ => format!("? {} {}", char::from(tag), hex(body)),
    };
    Some(line.trim_end().to_string())
}

/// The result format codes of a Bind message body.
fn result_formats(body: &[u8]) -> Vec<i16> {
    let mut r = BodyReader(body);
    r.cstr(); // portal
    r.cstr(); // statement
    let param_formats = r.i16();
    r.skip(2 * param_formats as usize);
    for _ in 0..r.i16() {
        let len = r.i32();
        if len > 0 {
            r.skip(len as usize);
        }
    }
    (0..r.i16()).map(|_| r.i16()).collect()
}

/// The format codes of the columns of a RowDescription message body.
fn row_description_formats(body: &[u8]) -> Vec<i16> {
    let mut r = BodyReader(body);
    (0..r.i16())
        .map(|_| {
            r.cstr();
            r.skip(16);
            r.i16()
        })
        .collect()
}

/// COPY data as text: tabs, newlines, backslashes and other control
/// characters are escaped, so that the data fits on one line.
fn escape(data: &[u8]) -> String {
    let mut text = String::new();
    for c in String::from_utf8_lossy(data).chars() {
        match c {
            '\\' => text.push_str("\\\\"),
            '\t' => text.push_str("\\t"),
            '\n' => text.push_str("\\n"),
            '\r' => text.push_str("\\r"),
            c if c.is_control() => write!(text, "\\x{:02x}", c as u32).unwrap(),
            c => text.push(c),
        }
    }
    text
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        write!(s, "{b:02x}").unwrap();
        s
    })
}

/// Reads the fields of a message body. A body that is too short reads as
/// zeros, so that a malformed message shows as a wrong line, not a panic.
struct BodyReader<'a>(&'a [u8]);

impl<'a> BodyReader<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        const ZEROS: [u8; 4] = [0; 4];
        if self.0.len() < n {
            self.0 = &[];
            return &ZEROS[..n.min(ZEROS.len())];
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        head
    }

    fn skip(&mut self, n: usize) {
        self.take(n);
    }

    fn i16(&mut self) -> i16 {
        i16::from_be_bytes(self.take(2).try_into().unwrap())
    }

    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().unwrap())
    }

    fn u32(&mut self) -> u32 {
        u32::from_be_bytes(self.take(4).try_into().unwrap())
    }

    fn cstr(&mut self) -> String {
        let end = self.0.iter().position(|&b| b == 0).unwrap_or(self.0.len());
        let text = String::from_utf8_lossy(&self.0[..end]).into_owned();
        self.0 = self.0.get(end + 1..).unwrap_or(&[]);
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test() -> WireTest {
        WireTest {
            steps: Vec::new(),
            show_messages: false,
            params: vec!["TimeZone".to_string()],
            startup: Vec::new(),
        }
    }

    #[test]
    fn renders_rows_and_descriptions() {
        let mut t = b"\0\x02a\0".to_vec();
        t.extend_from_slice(&[
            0, 0, 0, 0, 0, 0, 0, 0, 0, 23, 0, 4, 0xff, 0xff, 0xff, 0xff, 0, 0,
        ]);
        t.extend_from_slice(b"b\0");
        t.extend_from_slice(&[
            0, 0, 0, 0, 0, 0, 0, 0, 0, 25, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 1,
        ]);
        assert_eq!(render(b'T', &t, &test(), &[]).unwrap(), "T a:23 b:25/1");
        assert_eq!(row_description_formats(&t), [0, 1]);

        let d = [0, 2, 0, 0, 0, 1, b'7', 0xff, 0xff, 0xff, 0xff];
        assert_eq!(render(b'D', &d, &test(), &[]).unwrap(), "D 7|");
        assert_eq!(render(b'D', &d, &test(), &[1]).unwrap(), "D \\x37|");
        assert_eq!(render(b'D', &d, &test(), &[0, 1]).unwrap(), "D 7|");
    }

    #[test]
    fn renders_status_errors_and_params() {
        assert_eq!(render(b'Z', b"I", &test(), &[]).unwrap(), "Z I");
        assert_eq!(
            render(b'C', b"SELECT 1\0", &test(), &[]).unwrap(),
            "C SELECT 1"
        );
        let error = b"SERROR\0C42601\0Msyntax error\0\0";
        assert_eq!(render(b'E', error, &test(), &[]).unwrap(), "E 42601");
        let verbose = WireTest {
            show_messages: true,
            ..test()
        };
        assert_eq!(
            render(b'E', error, &verbose, &[]).unwrap(),
            "E 42601 syntax error"
        );
        assert_eq!(
            render(b'S', b"TimeZone\0UTC\0", &test(), &[]).unwrap(),
            "S TimeZone=UTC"
        );
        assert_eq!(render(b'S', b"DateStyle\0ISO\0", &test(), &[]), None);
        assert_eq!(render(b'K', &[0; 8], &test(), &[]), None);
        assert_eq!(render(b'd', b"1\ta\n", &test(), &[]).unwrap(), "d 1\\ta\\n");
        assert_eq!(render(b'W', &[1, 2], &test(), &[]).unwrap(), "? W 0102");
    }

    #[test]
    fn reads_result_formats_of_a_bind() {
        let mut bind = b"\0s\0".to_vec();
        bind.extend_from_slice(&[0, 1, 0, 1, 0, 1, 0, 0, 0, 2, 1, 2, 0, 1, 0, 1]);
        assert_eq!(result_formats(&bind), [1]);
    }
}
