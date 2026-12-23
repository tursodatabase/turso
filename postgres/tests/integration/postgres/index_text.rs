//! An index with an expression key or a predicate is stored as its PostgreSQL statement,
//! which the schema load parses again.

use super::cross_schema_foreign_keys::switch_to_mvcc_journal_mode;
use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_pg::Connection;

/// Expressions that the SQLite parser reads differently (an operator, a cast, `greatest`)
/// survive a reopen and stay correct after UPDATE and DELETE, in both journal modes.
#[test]
fn expression_and_partial_indexes_are_kept_after_reopening() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder().build();
        let conn = connect(&db, mvcc);
        for sql in [
            "CREATE TABLE t (id int, a int, b int, name text)",
            "INSERT INTO t VALUES (1, 1, 1, 'A'), (2, 2, 3, 'b'), (3, 4, 1, 'C'), (4, NULL, 2, 'd')",
            "CREATE INDEX t_sum ON t ((a + b))",
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS t_low ON public.t (lower(name))",
            "CREATE UNIQUE INDEX t_part ON t (a) WHERE b > 1",
            "CREATE INDEX t_cast ON t ((id::text), greatest(a, b)) WHERE public.t.name <> 'd'",
        ] {
            conn.execute(sql).unwrap();
        }
        // The planner uses the expression index for ORDER BY and the partial index for its key.
        let ordered = "SELECT id FROM t ORDER BY lower(name)";
        let partial = "SELECT id FROM t WHERE a = 2 AND b > 1";
        let check = |conn: &Connection, when: &str| {
            assert_eq!(
                rows(conn, ordered),
                ["1", "2", "3", "4"],
                "mvcc {mvcc}, {when}"
            );
            assert!(reads_index(conn, ordered, "t_low"), "mvcc {mvcc}, {when}");
            assert_eq!(rows(conn, partial), ["2"], "mvcc {mvcc}, {when}");
            assert!(reads_index(conn, partial, "t_part"), "mvcc {mvcc}, {when}");
            assert_eq!(
                rows(conn, "SELECT id FROM t WHERE a + b = 5 ORDER BY id"),
                ["2", "3"],
                "mvcc {mvcc}, {when}"
            );
        };
        check(&conn, "in the session of CREATE INDEX");
        conn.close().unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = connect(&db, mvcc);
        check(&conn, "after the reopen");
        // CREATE INDEX IF NOT EXISTS finds the index that the reopen read.
        conn.execute("CREATE INDEX IF NOT EXISTS t_sum ON t ((a - b))")
            .unwrap();
        for sql in [
            "UPDATE t SET a = a + 10, name = 'Z' WHERE id = 2",
            "DELETE FROM t WHERE id = 3",
            "INSERT INTO t VALUES (5, 12, 1, 'E')",
        ] {
            conn.execute(sql).unwrap();
        }
        // Row 2 has a = 12 and b > 1, so the partial unique index has 12.
        let error = conn
            .execute("INSERT INTO t VALUES (6, 12, 2, 'f')")
            .unwrap_err();
        assert_eq!(
            (error.sqlstate, error.message.as_str()),
            (
                "23505",
                "duplicate key value violates unique constraint \"t_part\""
            ),
            "mvcc {mvcc}"
        );
        assert_eq!(rows(&conn, ordered), ["1", "4", "5", "2"], "mvcc {mvcc}");
        assert_eq!(
            rows(&conn, "SELECT id FROM t WHERE a = 12 AND b > 1"),
            ["2"],
            "mvcc {mvcc}"
        );
        // The check compares each index with the rows of its table.
        assert_eq!(engine_rows(&conn, "PRAGMA integrity_check"), ["ok"]);
        assert_eq!(
            engine_rows(
                &conn,
                "SELECT sql FROM sqlite_schema WHERE type = 'index' AND tbl_name = '__turso_ns2200_t' ORDER BY rowid"
            ),
            [
                "/* turso_frontend:postgres */ CREATE INDEX __turso_ns2200_t_sum ON __turso_ns2200_t ((a + b))",
                "/* turso_frontend:postgres */ CREATE INDEX CONCURRENTLY IF NOT EXISTS __turso_ns2200_t_low ON __turso_ns2200_t (lower(name))",
                "/* turso_frontend:postgres */ CREATE UNIQUE INDEX __turso_ns2200_t_part ON __turso_ns2200_t (a) WHERE b > 1",
                "/* turso_frontend:postgres */ CREATE INDEX __turso_ns2200_t_cast ON __turso_ns2200_t ((id::text), greatest(a, b)) WHERE public.t.name <> 'd'",
            ],
            "mvcc {mvcc}"
        );
    }
}

/// The stored index text is read with no search path, so it names the schema of each user
/// type, and the oid of each regclass string.
#[test]
fn index_expression_keeps_the_type_that_the_search_path_found() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder().build();
        let conn = connect(&db, mvcc);
        for sql in [
            "CREATE SCHEMA app",
            "CREATE DOMAIN app.small AS int",
            "CREATE TABLE t (id int, a int)",
            "INSERT INTO t VALUES (1, 3), (2, 1), (3, 2)",
            "SET search_path = app, public",
            "CREATE INDEX t_twice ON t ((a * 2)) WHERE a::small > 0",
            "CREATE INDEX t_send ON t ((regclasssend('t')))",
            "SET search_path = public",
        ] {
            conn.execute(sql).unwrap();
        }
        let ordered = "SELECT id FROM t WHERE a::app.small > 0 ORDER BY a * 2";
        assert_eq!(rows(&conn, ordered), ["2", "3", "1"], "mvcc {mvcc}");
        conn.close().unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = connect(&db, mvcc);
        conn.execute("INSERT INTO t VALUES (4, 0)").unwrap();
        assert_eq!(rows(&conn, ordered), ["2", "3", "1"], "mvcc {mvcc}");
        assert!(reads_index(&conn, ordered, "t_twice"), "mvcc {mvcc}");
        assert_eq!(engine_rows(&conn, "PRAGMA integrity_check"), ["ok"]);
        assert_eq!(
            engine_rows(
                &conn,
                "SELECT sql FROM sqlite_schema WHERE name = '__turso_ns2200_t_twice'"
            ),
            [
                "/* turso_frontend:postgres */ CREATE INDEX __turso_ns2200_t_twice ON \
              __turso_ns2200_t ((a * 2)) WHERE a::app.small > 0"
            ],
            "mvcc {mvcc}"
        );
        let send = engine_rows(
            &conn,
            "SELECT sql FROM sqlite_schema WHERE name = '__turso_ns2200_t_send'",
        );
        let (start, end) = send[0]
            .split_once("regclasssend('")
            .and_then(|(_, rest)| rest.split_once('\''))
            .unwrap();
        assert!(start.parse::<u32>().is_ok(), "mvcc {mvcc}: {send:?}");
        assert_eq!(end, "::regclass)))", "mvcc {mvcc}: {send:?}");
    }
}

/// A key with a COLLATE keeps the order of its collation after a reopen, and a unique index
/// on such a key still refuses a duplicate.
#[test]
fn index_key_with_collate_is_kept_after_reopening() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder().build();
        let conn = connect(&db, mvcc);
        for sql in [
            "CREATE TABLE t (id int, s text)",
            "INSERT INTO t VALUES (1, 'b'), (2, 'B'), (3, 'a'), (4, 'A')",
            "CREATE INDEX t_c ON t (s COLLATE \"C\" DESC)",
            "CREATE UNIQUE INDEX t_posix ON t ((lower(s)) COLLATE \"POSIX\", id)",
        ] {
            conn.execute(sql).unwrap();
        }
        let ordered = "SELECT id FROM t ORDER BY s COLLATE \"C\" DESC";
        let classes = "SELECT indexrelid::regclass::text, indcollation::text FROM pg_index \
                       WHERE indrelid = 't'::regclass ORDER BY 1";
        let check = |conn: &Connection, when: &str| {
            assert_eq!(
                rows(conn, ordered),
                ["1", "3", "2", "4"],
                "mvcc {mvcc}, {when}"
            );
            assert_eq!(
                rows(conn, classes),
                ["t_c|950", "t_posix|951 0"],
                "mvcc {mvcc}, {when}"
            );
            let error = conn.execute("INSERT INTO t VALUES (1, 'B')").unwrap_err();
            assert_eq!(error.sqlstate, "23505", "mvcc {mvcc}, {when}");
        };
        check(&conn, "in the session of CREATE INDEX");
        conn.close().unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = connect(&db, mvcc);
        check(&conn, "after the reopen");
        conn.execute("INSERT INTO t VALUES (5, 'Z')").unwrap();
        assert_eq!(
            rows(&conn, ordered),
            ["1", "3", "5", "2", "4"],
            "mvcc {mvcc}"
        );
        if mvcc {
            // The check reads the database file, which gets the keys at a checkpoint.
            conn.inner()
                .checkpoint(turso_core::CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                })
                .unwrap();
        }
        assert_eq!(integrity_check(&conn), ["ok"], "mvcc {mvcc}");
    }
}

/// The stored index text names the schema of each user function that the search path found,
/// so the index still works after the search path changes and after a reopen.
#[test]
fn index_expression_keeps_the_function_that_the_search_path_found() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder().build();
        let conn = connect(&db, mvcc);
        for sql in [
            "CREATE SCHEMA app",
            "CREATE FUNCTION app.twice(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x * 2'",
            "CREATE TABLE t (a int)",
            "SET search_path = app, public",
            "CREATE UNIQUE INDEX t_twice ON t (twice(a), abs(twice(a))) WHERE twice(a) > 2",
            "SET search_path = public",
            // The predicate is false for 1, so 1 can be there two times.
            "INSERT INTO t VALUES (1), (2), (1)",
        ] {
            conn.execute(sql).unwrap();
        }
        let duplicate = |conn: &Connection| {
            let error = conn.execute("INSERT INTO t VALUES (2)").unwrap_err();
            assert_eq!(error.sqlstate, "23505", "mvcc {mvcc}: {}", error.message);
        };
        duplicate(&conn);
        conn.close().unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = connect(&db, mvcc);
        duplicate(&conn);
        conn.execute("UPDATE t SET a = 3 WHERE a = 2").unwrap();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        assert_eq!(
            rows(&conn, "SELECT a FROM t ORDER BY a"),
            ["1", "1", "2", "3"],
            "mvcc {mvcc}"
        );
        assert_eq!(engine_rows(&conn, "PRAGMA integrity_check"), ["ok"]);
        assert_eq!(
            engine_rows(
                &conn,
                "SELECT sql FROM sqlite_schema WHERE name = '__turso_ns2200_t_twice'"
            ),
            [
                "/* turso_frontend:postgres */ CREATE UNIQUE INDEX __turso_ns2200_t_twice ON \
                 __turso_ns2200_t (app.twice(a), abs(app.twice(a))) WHERE app.twice(a) > 2"
            ],
            "mvcc {mvcc}"
        );
    }
}

/// PostgreSQL refuses a string index key with 42704. SQLite would read it as a column name.
#[test]
fn string_constant_in_an_index_key_is_not_the_name_of_a_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    let error = conn.execute("CREATE INDEX t_a ON t (('a'))").unwrap_err();
    assert_eq!(
        (error.sqlstate, error.message.as_str()),
        (
            "42704",
            "data type unknown has no default operator class for access method \"btree\""
        )
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_index WHERE indrelid = 't'::regclass"
        ),
        ["0"]
    );
}

#[test]
fn index_text_follows_a_rename_of_its_table_and_of_a_column() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder().build();
        let conn = connect(&db, mvcc);
        for sql in [
            "CREATE TABLE t (id int, a int, b int)",
            "CREATE TABLE other (a int)",
            "INSERT INTO t VALUES (1, 3, 1), (2, 1, 5), (3, 2, 0)",
            "CREATE INDEX t_sum ON t ((t.a + b)) WHERE public.t.b >= 1",
            "CREATE INDEX other_a ON other ((a + 1))",
            "ALTER TABLE t RENAME COLUMN a TO n",
            "ALTER TABLE t RENAME TO u",
            "INSERT INTO u VALUES (4, 0, 2)",
        ] {
            conn.execute(sql).unwrap();
        }
        let ordered = "SELECT id FROM u WHERE b >= 1 ORDER BY n + b";
        let check = |conn: &Connection, when: &str| {
            assert_eq!(rows(conn, ordered), ["4", "1", "2"], "mvcc {mvcc}, {when}");
            assert!(reads_index(conn, ordered, "t_sum"), "mvcc {mvcc}, {when}");
        };
        check(&conn, "in the session of the renames");
        conn.close().unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = connect(&db, mvcc);
        check(&conn, "after the reopen");
        conn.execute("UPDATE u SET n = 9 WHERE id = 4").unwrap();
        assert_eq!(rows(&conn, ordered), ["1", "2", "4"], "mvcc {mvcc}");
        assert_eq!(engine_rows(&conn, "PRAGMA integrity_check"), ["ok"]);
        assert_eq!(
            engine_rows(
                &conn,
                "SELECT sql FROM sqlite_schema WHERE type = 'index' AND tbl_name IN ('__turso_ns2200_u', '__turso_ns2200_other') ORDER BY rowid"
            ),
            [
                "/* turso_frontend:postgres */ CREATE INDEX __turso_ns2200_t_sum ON __turso_ns2200_u USING btree ((u.n + b)) WHERE public.u.b >= 1",
                "/* turso_frontend:postgres */ CREATE INDEX __turso_ns2200_other_a ON __turso_ns2200_other ((a + 1))",
            ],
            "mvcc {mvcc}"
        );
    }
}

/// `pg_index` keeps the collation and the operator class of an expression key as text,
/// as for a column key, so the check of the database finds no wrong type. In MVCC mode
/// the rows reach the database file at a checkpoint.
#[test]
fn integrity_check_is_ok_with_an_expression_index() {
    for mvcc in [true, false] {
        let db = TempDatabase::builder().build();
        let conn = connect(&db, mvcc);
        for sql in [
            "CREATE TABLE t (m int, n text)",
            "CREATE INDEX i ON t ((m + 1))",
            "CREATE INDEX j ON t (lower(n), m)",
        ] {
            conn.execute(sql).unwrap();
        }
        if mvcc {
            conn.inner()
                .checkpoint(turso_core::CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                })
                .unwrap();
        }
        assert_eq!(integrity_check(&conn), ["ok"], "mvcc {mvcc}");
        assert_eq!(
            rows(
                &conn,
                "SELECT indexrelid::regclass::text, indcollation::text, indclass::text \
                 FROM pg_index WHERE indrelid = 't'::regclass ORDER BY 1"
            ),
            ["i|0|1978", "j|100 0|3126 1978"],
            "mvcc {mvcc}"
        );
    }
}

fn connect(db: &TempDatabase, mvcc: bool) -> Connection {
    if mvcc {
        switch_to_mvcc_journal_mode(db);
    }
    db.connect_postgres()
}

/// The rows of `sql`, with `|` between the values of a row.
fn rows(conn: &Connection, sql: &str) -> Vec<String> {
    joined(
        conn.query(sql)
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap(),
    )
}

/// Whether the program of `sql` opens a cursor on `index`.
fn reads_index(conn: &Connection, sql: &str, index: &str) -> bool {
    let stmt = conn.inner().prepare(sql).unwrap();
    stmt.get_program().cursor_ref.iter().any(|(key, _)| {
        key.as_ref()
            .and_then(|key| key.index.as_ref())
            .is_some_and(|key_index| key_index.name.as_str() == index)
    })
}

/// The rows of an engine statement `sql`. Later session statements can fail, so call it last.
fn engine_rows(conn: &Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.inner().prepare_internal(sql).unwrap();
    joined(stmt.run_collect_rows().unwrap())
}

fn joined(rows: Vec<Vec<turso_core::Value>>) -> Vec<String> {
    rows.into_iter()
        .map(|row| {
            let values: Vec<String> = row.iter().map(|value| value.to_string()).collect();
            values.join("|")
        })
        .collect()
}
