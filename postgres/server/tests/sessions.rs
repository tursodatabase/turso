use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use tempfile::TempDir;
use turso_core::{ConnectOpts, SessionRole};
use turso_pg_client::{error_message, BackendEvent, ConnParams, PgConn};
use turso_pg_server::TursoPgServer;

#[test]
fn transaction_of_one_client_is_not_visible_to_another() {
    let server = TestServer::start();
    let mut client1 = server.connect();
    let mut client2 = server.connect();
    query(&mut client1, "CREATE TABLE t (x int)");

    query(&mut client1, "BEGIN");
    query(&mut client1, "INSERT INTO t VALUES (1)");

    assert_eq!(query(&mut client2, "SELECT count(*) FROM t"), vec!["0"]);
    // COMMIT outside a transaction block succeeds like in PostgreSQL, and
    // must not end the other client's open transaction.
    query(&mut client2, "COMMIT");
    assert_eq!(query(&mut client2, "SELECT count(*) FROM t"), vec!["0"]);
    query(&mut client1, "COMMIT");
    assert_eq!(query(&mut client2, "SELECT count(*) FROM t"), vec!["1"]);
}

#[test]
fn search_path_of_one_client_does_not_change_another() {
    let server = TestServer::start();
    let mut client1 = server.connect();
    let mut client2 = server.connect();
    query(&mut client1, "CREATE TABLE t (x text)");
    query(&mut client1, "INSERT INTO t VALUES ('public')");
    query(&mut client1, "CREATE SCHEMA s");
    query(&mut client1, "CREATE TABLE s.t (x text)");
    query(&mut client1, "INSERT INTO s.t VALUES ('s')");

    query(&mut client1, "SET search_path TO s");

    assert_eq!(query(&mut client1, "SELECT x FROM t"), vec!["s"]);
    assert_eq!(query(&mut client2, "SELECT x FROM t"), vec!["public"]);
}

#[test]
fn backend_pid_is_the_number_that_the_server_sent_at_connection() {
    let server = TestServer::start();
    let mut client1 = server.connect();
    let mut client2 = server.connect();

    for client in [&mut client1, &mut client2] {
        let sent = client.backend_pid().to_string();
        assert_eq!(query(client, "SELECT pg_backend_pid()"), vec![sent]);
    }
    assert_ne!(client1.backend_pid(), client2.backend_pid());
}

#[test]
fn parameter_of_a_domain_type_is_checked_by_the_domain() {
    let server = TestServer::start();
    let mut client = server.connect();
    for sql in [
        "CREATE DOMAIN pos AS int CHECK (VALUE > 0)",
        "CREATE DOMAIN need AS int NOT NULL",
        "CREATE DOMAIN filled AS int CHECK (VALUE IS NOT NULL)",
        "CREATE DOMAIN past AS timestamptz CHECK (VALUE <= now())",
        "CREATE TABLE t (id int, p pos, ps pos[], n need DEFAULT 0, f filled DEFAULT 0, w past)",
    ] {
        query(&mut client, sql);
    }
    let text = |value: &'static str| Some((0, value.as_bytes().to_vec()));
    let binary = |value: i32| Some((1, value.to_be_bytes().to_vec()));
    // A one-element array of the domain in binary format. The element type oid in it is not a
    // built-in one, so array_recv uses the expected element type.
    let binary_array = |value: i32| {
        let words = [1, 0, 16384, 1, 1, 4, value];
        Some((
            1,
            words.iter().flat_map(|word| word.to_be_bytes()).collect(),
        ))
    };
    let not_positive = r#"23514 value for domain pos violates check constraint "pos_check""#;
    let not_filled = r#"23514 value for domain filled violates check constraint "filled_check""#;
    let no_null = "23502 domain need does not allow null values";
    // (column, parameter, expected RETURNING value or error)
    let cases: [(&str, Option<Parameter>, &str); 16] = [
        ("p", text("5"), "5"),
        ("p", text("0"), not_positive),
        (
            "p",
            text("x"),
            r#"22P02 invalid input syntax for type integer: "x""#,
        ),
        ("p", binary(6), "6"),
        ("p", binary(-6), not_positive),
        ("p", None, "NULL"),
        ("ps", text("{1,2}"), "{1,2}"),
        ("ps", text("{1,-2}"), not_positive),
        ("ps", binary_array(7), "{7}"),
        ("ps", binary_array(-7), not_positive),
        ("n", text("-1"), "-1"),
        ("n", None, no_null),
        ("f", None, not_filled),
        ("f", binary(0), "0"),
        // 'now' and `now()` are the same timestamp.
        ("w = now()", text("now"), "t"),
        (
            "w = now()",
            text("tomorrow"),
            r#"23514 value for domain past violates check constraint "past_check""#,
        ),
    ];
    for (returning, parameter, expected) in cases {
        let column = returning.split(' ').next().unwrap();
        let sql = format!("INSERT INTO t ({column}) VALUES ($1) RETURNING {returning}");
        let answer = answer_with_parameter(&mut client, &sql, parameter.clone());
        assert_eq!(answer, expected, "{sql} with {parameter:?}");
    }
}

#[test]
fn check_of_a_domain_follows_a_change_by_another_client() {
    let server = TestServer::start();
    let mut client1 = server.connect();
    let mut client2 = server.connect();
    let function = |limit: i32| {
        format!("CREATE OR REPLACE FUNCTION public.lower_limit() RETURNS int LANGUAGE sql AS 'SELECT {limit}'")
    };
    query(&mut client1, &function(0));
    query(
        &mut client1,
        "CREATE DOMAIN above AS int CHECK (VALUE > public.lower_limit())",
    );
    query(&mut client1, "CREATE TABLE t (a above)");
    let mut insert_5 = || {
        let sql = "INSERT INTO t VALUES ($1) RETURNING a";
        answer_with_parameter(&mut client1, sql, Some((0, b"5".to_vec())))
    };

    assert_eq!(insert_5(), "5");
    query(&mut client2, &function(10));
    assert_eq!(
        insert_5(),
        r#"23514 value for domain above violates check constraint "above_check""#
    );
    query(&mut client2, &function(1));
    assert_eq!(insert_5(), "5");
}

#[test]
fn schema_created_by_one_client_is_visible_to_another() {
    let server = TestServer::start();
    let mut client1 = server.connect();
    let mut client2 = server.connect();
    query(&mut client2, "SELECT 1");

    query(&mut client1, "CREATE SCHEMA s");
    query(&mut client1, "CREATE TABLE s.t (x int)");
    query(&mut client1, "INSERT INTO s.t VALUES (1)");

    assert_eq!(query(&mut client2, "SELECT x FROM s.t"), vec!["1"]);
}

#[test]
fn schema_dropped_by_one_client_is_gone_for_another() {
    let server = TestServer::start();
    let mut client1 = server.connect();
    let mut client2 = server.connect();
    query(&mut client1, "CREATE SCHEMA s");
    query(&mut client1, "CREATE TABLE s.t (x int)");
    assert_eq!(query(&mut client2, "SELECT count(*) FROM s.t"), vec!["0"]);

    query(&mut client1, "DROP SCHEMA s CASCADE");

    query_error(&mut client2, "SELECT count(*) FROM s.t");
}

#[test]
fn time_zone_other_than_utc_is_refused_at_connection() {
    let server = TestServer::start();
    for startup in [
        vec![("TimeZone", "America/New_York")],
        vec![("options", "-c TimeZone=America/New_York")],
        vec![("options", "--TimeZone=America/New_York")],
        // PostgreSQL would run this one in New York.
        vec![
            ("TimeZone", "America/New_York"),
            ("options", "-c TimeZone=UTC"),
        ],
    ] {
        let error = server.connect_error(&startup);
        assert!(error.contains("0A000"), "{startup:?}: {error}");
        assert!(error.contains("America/New_York"), "{startup:?}: {error}");
    }
    for startup in [
        ("TimeZone", "UTC"),
        ("options", "-c TimeZone=Etc/UTC"),
        ("TimeZone", "UTC0"),
        ("TimeZone", "GMT0"),
        ("TimeZone", "Greenwich"),
    ] {
        let mut client = server.connect_with(&[startup]);
        assert_eq!(query(&mut client, "SELECT 1"), ["1"]);
    }
}

#[test]
fn time_zone_that_does_not_exist_is_refused_at_connection() {
    let server = TestServer::start();
    for startup in [
        vec![("TimeZone", "Nowhere/Land")],
        vec![("options", "-c TimeZone=Nowhere/Land")],
    ] {
        let error = server.connect_error(&startup);
        assert!(error.contains("22023"), "{startup:?}: {error}");
    }
}

/// The client gets the HINT of a refusal from the translator or from the typer.
#[test]
fn refusal_hint_reaches_the_client() {
    let server = TestServer::start();
    let mut client = server.connect();
    for (sql, hint) in [
        (
            // Refused by the translator. FIXME(pg-views): PostgreSQL 18.7 creates the view.
            "CREATE VIEW v AS SELECT 1 AS a",
            "Write the query out where you would use the view.",
        ),
        (
            // Refused by the typer, with PostgreSQL 18.7's SQLSTATE and hint.
            "SELECT ROW('a', 'b') ~~ ROW('a', 'b')",
            "Row comparison operators must be associated with btree operator families.",
        ),
    ] {
        let fields = error_fields(&mut client, sql);
        assert_eq!(
            fields.get(&b'C').map(String::as_str),
            Some("0A000"),
            "{sql}"
        );
        let sent = fields
            .get(&b'H')
            .unwrap_or_else(|| panic!("{sql}: no hint"));
        assert!(sent.starts_with(hint), "{sql}: {sent}");
    }
}

/// A computed bytea value is described as bytea, at the top level and when
/// an outer query reads it from a subquery.
#[test]
fn computed_bytea_is_described_as_bytea() {
    const BYTEA_OID: u32 = 17;
    let server = TestServer::start();
    let mut client = server.connect();
    query(
        &mut client,
        "CREATE TABLE t1 (id int PRIMARY KEY, v varchar(5))",
    );
    assert_eq!(
        column_type_oids(&mut client, "SELECT v::bytea AS x FROM t1"),
        vec![BYTEA_OID]
    );
    assert_eq!(
        column_type_oids(
            &mut client,
            "SELECT x FROM (SELECT v::bytea AS x FROM t1) s"
        ),
        vec![BYTEA_OID]
    );
    assert_eq!(
        column_type_oids(&mut client, "SELECT v::bytea || v::bytea AS x FROM t1"),
        vec![BYTEA_OID]
    );
    assert_eq!(
        column_type_oids(
            &mut client,
            "SELECT x FROM (SELECT v::bytea || v::bytea AS x FROM t1) s"
        ),
        vec![BYTEA_OID]
    );
}

/// A parameter that the client declares as integer does not choose a
/// function: the engine does not know the type that the client declared.
#[test]
fn declared_parameter_does_not_choose_a_function_of_two_schemas() {
    const INT4_OID: u32 = 23;
    let server = TestServer::start();
    let mut client = server.connect();
    for sql in [
        "CREATE SCHEMA s",
        "CREATE FUNCTION public.f(x int) RETURNS text LANGUAGE sql AS $$ SELECT 'public' $$",
        "CREATE FUNCTION s.f(x text) RETURNS text LANGUAGE sql AS $$ SELECT 's' $$",
        "SET search_path = s, public",
    ] {
        query(&mut client, sql);
    }
    let events = query_with_parameter(&mut client, "SELECT f($1)", INT4_OID, "5");
    let sqlstate = events.iter().find_map(|event| match event {
        BackendEvent::ErrorResponse(fields) => fields.get(&b'C').cloned(),
        _ => None,
    });
    assert_eq!(sqlstate.as_deref(), Some("0A000"), "{events:?}");
}

/// A "char" value is described as "char", whether it is a column, a cast or a
/// column of a catalog, and is sent as its character.
#[test]
fn char_values_are_described_as_char() {
    const CHAR_OID: u32 = 18;
    let server = TestServer::start();
    let mut client = server.connect();
    query(&mut client, "CREATE TABLE t1 (c \"char\")");
    query(&mut client, "INSERT INTO t1 VALUES ('r')");
    assert_eq!(
        column_type_oids(&mut client, "SELECT c, 'a'::\"char\" FROM t1"),
        vec![CHAR_OID, CHAR_OID]
    );
    assert_eq!(
        column_type_oids(
            &mut client,
            "SELECT relkind FROM pg_class WHERE relname = 't1'"
        ),
        vec![CHAR_OID]
    );
    assert_eq!(
        column_type_oids(&mut client, "SELECT c FROM (SELECT c FROM t1) s"),
        vec![CHAR_OID]
    );
}

/// Each RowDescription column has typlen and the type modifier (-1 for none), as in
/// PostgreSQL 18.7. Query, Describe statement and Describe portal agree.
#[test]
fn row_description_has_the_length_and_the_modifier_of_each_column() {
    let server = TestServer::start();
    let mut client = server.connect();
    query(&mut client, "CREATE TABLE t (v varchar(5))");
    let cases: [(&str, &[Column]); 7] = [
        (
            "SELECT '2020-01-01'::date AS z, 'a'::text AS t",
            &[(1082, 4, -1), (25, -1, -1)],
        ),
        ("SELECT '1 day'::interval", &[(1186, 16, -1)]),
        // varchar: the length + 4.
        ("SELECT 'abc'::varchar(3)", &[(1043, -1, 7)]),
        // numeric: ((precision << 16) | scale) + 4.
        (
            "SELECT 1.5::numeric(10,2), 1.5::numeric",
            &[(1700, -1, 655366), (1700, -1, -1)],
        ),
        (
            "SELECT '2020-01-01 01:02:03.4567'::timestamp(3)",
            &[(1114, 8, 3)],
        ),
        ("SELECT v FROM t", &[(1043, -1, 9)]),
        ("SELECT 1", &[(23, 4, -1)]),
    ];
    for (sql, expected) in cases {
        client.send_query(sql).unwrap();
        let simple = row_descriptions(&mut client);
        assert_eq!(simple, [expected.to_vec()], "simple query: {sql}");

        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(b"\0\0\0");
        for (tag, body) in [
            (b'P', parse),
            (b'D', b"S\0".to_vec()),
            (b'B', b"\0\0\0\0\0\0\0\0".to_vec()),
            (b'D', b"P\0".to_vec()),
            (b'E', b"\0\0\0\0\0".to_vec()),
            (b'S', Vec::new()),
        ] {
            client.write_message(tag, &body).unwrap();
        }
        let extended = row_descriptions(&mut client);
        assert_eq!(
            extended,
            [expected.to_vec(), expected.to_vec()],
            "Describe of the statement and of the portal: {sql}"
        );
    }
}

/// Describe of a statement without rows sends its parameters and then NoData.
#[test]
fn describe_of_a_statement_without_rows_sends_no_data() {
    let server = TestServer::start();
    let mut client = server.connect();
    query(&mut client, "CREATE TABLE t (v varchar(5))");
    // ParameterDescription: the number of parameters and the oid of each.
    let cases: [(&str, &[u8]); 2] = [
        ("insert into t values($1)", &[0, 1, 0, 0, 0x04, 0x13]),
        ("", &[0, 0]),
    ];
    for (sql, parameters) in cases {
        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(b"\0\0\0");
        for (tag, body) in [(b'P', parse), (b'D', b"S\0".to_vec()), (b'S', Vec::new())] {
            client.write_message(tag, &body).unwrap();
        }
        let messages = messages_up_to_ready(&mut client);
        let tags: Vec<u8> = messages.iter().map(|(tag, _)| *tag).collect();
        assert_eq!(tags, b"1tnZ", "{sql}: {messages:?}");
        assert_eq!(messages[1].1, parameters, "{sql}");
    }
}

/// The row of a FROM item has the name of the item, also when the row of a function is the value
/// of its column `n`. The names and the types are those of `\gdesc` of PostgreSQL 18.7.
#[test]
fn row_of_a_from_item_is_described_with_the_name_of_the_item() {
    const INT4_OID: u32 = 23;
    const JSON_OID: u32 = 114;
    const RECORD_OID: u32 = 2249;
    let server = TestServer::start();
    let mut client = server.connect();
    let sql =
        "SELECT s, s.*, g, to_json(g), (s) FROM (SELECT 1 AS a) s, generate_series(1, 1) g(n)";
    let events = client.simple_query(sql).unwrap();
    let columns = events.iter().find_map(|event| match event {
        BackendEvent::RowDescription(columns) => Some(columns),
        _ => None,
    });
    let columns: Vec<_> = columns
        .unwrap_or_else(|| panic!("{events:?}"))
        .iter()
        .map(|column| (column.name.as_str(), column.type_oid))
        .collect();
    assert_eq!(
        columns,
        [
            ("s", RECORD_OID),
            ("a", INT4_OID),
            ("g", INT4_OID),
            ("to_json", JSON_OID),
            ("s", RECORD_OID),
        ]
    );
}

#[test]
fn slow_statement_does_not_stall_other_clients() {
    // With one worker thread, a statement that holds the worker stops all
    // other connections until it ends.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let server = TestServer::start_on(runtime);
    let mut slow = server.connect();
    let mut fast = server.connect();
    let slow_done = Arc::new(AtomicBool::new(false));
    let slow_thread = std::thread::spawn({
        let slow_done = slow_done.clone();
        move || {
            let count = query(
                &mut slow,
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 1000000) \
                 SELECT count(*) FROM c",
            );
            slow_done.store(true, Ordering::SeqCst);
            count
        }
    });
    // Give the slow statement time to start on the server.
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(query(&mut fast, "SELECT 1"), vec!["1"]);
    assert!(
        !slow_done.load(Ordering::SeqCst),
        "SELECT 1 waited for the slow statement to end"
    );
    assert_eq!(slow_thread.join().unwrap(), vec!["1000000"]);
}

#[test]
fn current_thread_runtime_serves_queries() {
    // An embedder can run the server on a current-thread runtime, where
    // tokio::task::block_in_place panics.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let server = TestServer::start_on(runtime);
    let mut client = server.connect();
    assert_eq!(query(&mut client, "SELECT 1"), vec!["1"]);
}

/// A client writes rows, gets their row ids from RETURNING, and binds these row ids as the text of
/// one array to read and to delete the same rows.
#[test]
fn returned_row_ids_find_the_same_rows_when_they_are_bound() {
    let server = TestServer::start();
    let mut client = server.connect();
    check_row_id_round_trip(&mut client, "id bigint PRIMARY KEY");
    check_row_id_round_trip(&mut client, "id bigint");
}

/// - `id`: the definition of the column id of the table.
fn check_row_id_round_trip(client: &mut PgConn, id: &str) {
    let read_back = "SELECT json_build_object('id', p.id, 'name', p.name) FROM projects AS p, \
                     unnest($1::bigint[]) WITH ORDINALITY AS ids(value, key) \
                     WHERE ids.value = p.__turso_rowid ORDER BY ids.key";
    query(client, "BEGIN");
    query(
        client,
        &format!("CREATE TABLE projects ({id}, name text, client_id int)"),
    );
    query(
        client,
        "INSERT INTO projects VALUES (1, 'Windows', 1), (2, 'Office', 1), (3, 'macOS', 2)",
    );

    let mut ids = query(
        client,
        "INSERT INTO projects VALUES (4, 'iOS', 2), (5, 'Azure', 1) RETURNING __turso_rowid",
    );
    let inserted = [
        r#"{"id" : 4, "name" : "iOS"}"#,
        r#"{"id" : 5, "name" : "Azure"}"#,
    ];
    assert_eq!(query_with_row_ids(client, read_back, &ids), inserted);
    ids.reverse();
    assert_eq!(
        query_with_row_ids(client, read_back, &ids),
        [inserted[1], inserted[0]]
    );

    let ids = query(
        client,
        "UPDATE projects SET name = 'x' WHERE id < 3 RETURNING __turso_rowid",
    );
    assert_eq!(
        query_with_row_ids(client, read_back, &ids),
        [r#"{"id" : 1, "name" : "x"}"#, r#"{"id" : 2, "name" : "x"}"#]
    );

    let ids = query(
        client,
        "UPDATE projects SET id = 9 WHERE id = 3 RETURNING __turso_rowid",
    );
    assert_eq!(
        query_with_row_ids(client, read_back, &ids),
        [r#"{"id" : 9, "name" : "macOS"}"#]
    );

    let ids = query(
        client,
        "SELECT __turso_rowid FROM projects WHERE client_id = 1",
    );
    assert_eq!(ids.len(), 3);
    let delete = "DELETE FROM projects WHERE __turso_rowid IN (SELECT ids.value \
                  FROM unnest($1::bigint[]) WITH ORDINALITY AS ids(value, key))";
    query_with_row_ids(client, delete, &ids);
    assert_eq!(
        query(client, "SELECT id FROM projects ORDER BY id"),
        ["4", "9"]
    );
    query(client, "ROLLBACK");
}

/// Runs `sql` with `row_ids` as the text of the array `$1`, and returns the first column of each row.
fn query_with_row_ids(client: &mut PgConn, sql: &str, row_ids: &[String]) -> Vec<String> {
    // The server infers the parameter type from its cast.
    const UNSPECIFIED_OID: u32 = 0;
    let array = format!("{{{}}}", row_ids.join(","));
    query_with_parameter(client, sql, UNSPECIFIED_OID, &array)
        .into_iter()
        .filter_map(|event| match event {
            BackendEvent::DataRow(columns) => Some(columns[0].clone().unwrap()),
            BackendEvent::ErrorResponse(fields) => panic!("{sql}: {}", error_message(&fields)),
            _ => None,
        })
        .collect()
}

struct TestServer {
    port: u16,
    _dir: TempDir,
}

impl TestServer {
    fn start() -> Self {
        Self::start_on(tokio::runtime::Runtime::new().unwrap())
    }

    fn start_on(runtime: tokio::runtime::Runtime) -> Self {
        let dir = TempDir::new().unwrap();
        let db_file = dir.path().join("test.db").to_string_lossy().to_string();
        let (_io, db) = turso_pg::open_database(
            &db_file,
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let server = TursoPgServer::new(
            "127.0.0.1:0".to_string(),
            db_file,
            db,
            ConnectOpts::new(SessionRole::Superuser),
            Arc::new(AtomicUsize::new(0)),
        );
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || runtime.block_on(server.serve(listener)));
        Self { port, _dir: dir }
    }

    fn connect(&self) -> PgConn {
        self.connect_with(&[])
    }

    fn connect_with(&self, startup: &[(&str, &str)]) -> PgConn {
        self.try_connect(startup).unwrap()
    }

    /// The error of a connection that the server refuses, with its SQLSTATE.
    fn connect_error(&self, startup: &[(&str, &str)]) -> String {
        format!(
            "{:?}",
            self.try_connect(startup).err().expect("expected a refusal")
        )
    }

    fn try_connect(&self, startup: &[(&str, &str)]) -> turso_pg_client::Result<PgConn> {
        let params = ConnParams {
            host: "127.0.0.1".to_string(),
            port: self.port,
            user: "postgres".to_string(),
            password: None,
            database: "main".to_string(),
        };
        PgConn::connect(&params, startup)
    }
}

/// Runs `sql` and returns the first column of each row.
fn query(client: &mut PgConn, sql: &str) -> Vec<String> {
    let mut values = Vec::new();
    for event in client.simple_query(sql).unwrap() {
        match event {
            BackendEvent::DataRow(columns) => {
                values.push(columns[0].clone().unwrap_or_default());
            }
            BackendEvent::ErrorResponse(fields) => {
                panic!("{sql}: {}", error_message(&fields));
            }
            _ => {}
        }
    }
    values
}

/// Runs `sql` with the extended protocol and one parameter that has the type
/// `type_oid` and the text `value`. Returns every event up to ReadyForQuery.
fn query_with_parameter(
    client: &mut PgConn,
    sql: &str,
    type_oid: u32,
    value: &str,
) -> Vec<BackendEvent> {
    let mut parse = vec![0];
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&1u16.to_be_bytes());
    parse.extend_from_slice(&type_oid.to_be_bytes());
    let mut bind = vec![0, 0];
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&1u16.to_be_bytes());
    bind.extend_from_slice(&(value.len() as u32).to_be_bytes());
    bind.extend_from_slice(value.as_bytes());
    bind.extend_from_slice(&0u16.to_be_bytes());
    let mut execute = vec![0];
    execute.extend_from_slice(&0u32.to_be_bytes());
    for (tag, body) in [
        (b'P', parse),
        (b'B', bind),
        (b'E', execute),
        (b'S', Vec::new()),
    ] {
        client.write_message(tag, &body).unwrap();
    }
    let mut events = Vec::new();
    loop {
        let event = client.read_event().unwrap();
        let done = matches!(event, BackendEvent::ReadyForQuery(_));
        events.push(event);
        if done {
            return events;
        }
    }
}

/// The format code of a parameter, 0 for text and 1 for binary, and its bytes.
type Parameter = (u16, Vec<u8>);

/// Runs `sql` with one parameter, or NULL for None. Returns the
/// value of the first row, or the SQLSTATE and the message of the error.
fn answer_with_parameter(client: &mut PgConn, sql: &str, parameter: Option<Parameter>) -> String {
    let parse = [b"\0", sql.as_bytes(), b"\0\0\0"].concat();
    let (format, value) = parameter.unzip();
    let mut bind = vec![0, 0];
    bind.extend_from_slice(&1u16.to_be_bytes());
    bind.extend_from_slice(&format.unwrap_or(0).to_be_bytes());
    bind.extend_from_slice(&1u16.to_be_bytes());
    let length = value.as_ref().map_or(-1, |value| value.len() as i32);
    bind.extend_from_slice(&length.to_be_bytes());
    bind.extend_from_slice(&value.unwrap_or_default());
    bind.extend_from_slice(&0u16.to_be_bytes());
    let messages = [
        (b'P', parse),
        (b'B', bind),
        (b'E', vec![0; 5]),
        (b'S', vec![]),
    ];
    for (tag, body) in messages {
        client.write_message(tag, &body).unwrap();
    }
    let mut answer = None;
    loop {
        match client.read_event().unwrap() {
            BackendEvent::DataRow(columns) => {
                answer = Some(columns[0].clone().unwrap_or_else(|| "NULL".to_string()));
            }
            BackendEvent::ErrorResponse(fields) => {
                answer = Some(format!("{} {}", fields[&b'C'], error_message(&fields)));
            }
            BackendEvent::ReadyForQuery(_) => return answer.unwrap(),
            _ => {}
        }
    }
}

/// Runs `sql`, which must fail, and returns the error message.
fn query_error(client: &mut PgConn, sql: &str) -> String {
    for event in client.simple_query(sql).unwrap() {
        if let BackendEvent::ErrorResponse(fields) = event {
            return error_message(&fields).to_string();
        }
    }
    panic!("{sql}: expected an error");
}

/// Runs `sql`, which must fail, and returns the fields of its ErrorResponse.
fn error_fields(client: &mut PgConn, sql: &str) -> turso_pg_client::ErrorFields {
    for event in client.simple_query(sql).unwrap() {
        if let BackendEvent::ErrorResponse(fields) = event {
            return fields;
        }
    }
    panic!("{sql}: expected an error");
}

/// Runs `sql` and returns the type OIDs of its RowDescription.
fn column_type_oids(client: &mut PgConn, sql: &str) -> Vec<u32> {
    for event in client.simple_query(sql).unwrap() {
        match event {
            BackendEvent::RowDescription(columns) => {
                return columns.iter().map(|column| column.type_oid).collect();
            }
            BackendEvent::ErrorResponse(fields) => {
                panic!("{sql}: {}", error_message(&fields));
            }
            _ => {}
        }
    }
    panic!("{sql}: no RowDescription");
}

/// The type oid, typlen and type modifier of a RowDescription column.
type Column = (u32, i16, i32);

/// Reads messages up to ReadyForQuery and returns the columns of each RowDescription.
fn row_descriptions(client: &mut PgConn) -> Vec<Vec<Column>> {
    let mut descriptions = Vec::new();
    for (tag, body) in messages_up_to_ready(client) {
        match tag {
            b'T' => {
                let count = u16::from_be_bytes([body[0], body[1]]);
                let mut at = 2;
                let mut columns = Vec::new();
                for _ in 0..count {
                    // The name, then the table oid and the column number.
                    at += body[at..].iter().position(|&b| b == 0).unwrap() + 1 + 4 + 2;
                    let oid = u32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    let length = i16::from_be_bytes(body[at + 4..at + 6].try_into().unwrap());
                    let modifier = i32::from_be_bytes(body[at + 6..at + 10].try_into().unwrap());
                    // The format code.
                    at += 12;
                    columns.push((oid, length, modifier));
                }
                descriptions.push(columns);
            }
            b'E' => panic!("{:?}", turso_pg_client::parse_error_fields(&body).unwrap()),
            _ => {}
        }
    }
    descriptions
}

/// Reads the messages up to and with ReadyForQuery.
fn messages_up_to_ready(client: &mut PgConn) -> Vec<(u8, Vec<u8>)> {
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
