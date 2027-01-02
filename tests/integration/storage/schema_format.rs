//! SQLite ignores DESC in an index definition when the schema format of the file is below 4,
//! so the index is in ascending order. In these tests SQLite makes such a file, and checks it
//! after Turso changes it.

use crate::common::{
    limbo_exec_rows, rusqlite_integrity_check, sqlite_exec_rows, ExecRows, TempDatabase,
};
use rusqlite::config::DbConfig;
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::Connection;

const SCHEMA_AND_ROWS: &str = "
    CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, b TEXT);
    CREATE INDEX t_a ON t (a DESC);
    CREATE INDEX t_b_a ON t (b, a DESC);
    CREATE INDEX t_expr ON t (a + 1 DESC) WHERE a > 15;
    INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'x'), (4, 40, 'y');
    CREATE TABLE u (id INTEGER PRIMARY KEY, a INT, b INT, UNIQUE (a DESC), UNIQUE (b DESC, a));
    INSERT INTO u VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2), (4, 40, 2);
    CREATE TABLE p (a INT, b INT, PRIMARY KEY (a DESC, b));
    INSERT INTO p VALUES (10, 1), (20, 2), (30, 3), (40, 4);
    CREATE TABLE i (id INTEGER PRIMARY KEY DESC, a INT);
    INSERT INTO i VALUES (10, 1), (20, 2), (30, 3), (40, 4);";

const WITHOUT_ROWID_SCHEMA_AND_ROWS: &str = "
    CREATE TABLE w (a INT, b INT, PRIMARY KEY (a DESC)) WITHOUT ROWID;
    INSERT INTO w VALUES (10, 1), (20, 2), (30, 3), (40, 4);
    CREATE TABLE w2 (a TEXT, b INT, PRIMARY KEY (a, b DESC)) WITHOUT ROWID;
    INSERT INTO w2 VALUES ('x', 1), ('x', 2), ('y', 1), ('y', 3);";

const QUERIES: &[&str] = &[
    "SELECT id FROM t WHERE a = 40",
    "SELECT id FROM t WHERE a > 15 AND a < 35 ORDER BY a",
    "SELECT id FROM t ORDER BY a DESC",
    "SELECT id FROM t WHERE b = 'x' ORDER BY a",
    "SELECT id FROM t WHERE b = 'y' AND a >= 40",
    "SELECT id FROM t WHERE a > 15 AND a + 1 = 31",
    "SELECT min(a), max(a) FROM t",
    "SELECT id FROM u WHERE a = 40",
    "SELECT id FROM u WHERE b = 2 AND a = 30",
    "SELECT id FROM u ORDER BY b DESC, a",
    "SELECT b FROM p WHERE a = 40",
    "SELECT a FROM p ORDER BY a DESC, b",
    "SELECT a FROM i WHERE id = 40",
    "SELECT \"desc\" FROM pragma_index_xinfo('t_a')",
];

const WITHOUT_ROWID_QUERIES: &[&str] = &[
    "SELECT b FROM w WHERE a = 40",
    "SELECT b FROM w WHERE a > 15 AND a < 35 ORDER BY a",
    "SELECT a FROM w ORDER BY a DESC",
    "SELECT a FROM w2 WHERE b = 3 AND a = 'y'",
    "SELECT b FROM w2 WHERE a = 'x' ORDER BY b DESC",
];

const WRITES: &[&str] = &[
    "INSERT INTO t VALUES (5, 25, 'x'), (6, 5, 'y'), (7, 45, 'x')",
    "UPDATE t SET a = 27 WHERE a = 40",
    "DELETE FROM t WHERE a = 20",
    "INSERT INTO u VALUES (5, 25, 1), (6, 5, 2)",
    "INSERT INTO u VALUES (7, 40, 9) ON CONFLICT (a) DO UPDATE SET b = 7",
    "INSERT INTO p VALUES (25, 5), (5, 6)",
    "INSERT INTO i VALUES (25, 5), (5, 6)",
];

const WITHOUT_ROWID_WRITES: &[&str] = &[
    "INSERT INTO w VALUES (25, 5), (5, 6)",
    "INSERT OR IGNORE INTO w2 VALUES ('y', 2), ('x', 2)",
];

#[test]
fn queries_read_desc_keys_as_ascending() {
    for format in 1..=3 {
        for (sql, queries) in [
            (SCHEMA_AND_ROWS, QUERIES),
            (WITHOUT_ROWID_SCHEMA_AND_ROWS, WITHOUT_ROWID_QUERIES),
        ] {
            let file = LegacyFile::new(format, sql);
            let db = file.open();
            assert_same_rows_as_sqlite(&db.connect_limbo(), &db, queries);
        }
    }
}

#[test]
fn writes_keep_desc_keys_ascending() {
    for (sql, writes, queries) in [
        (SCHEMA_AND_ROWS, WRITES, QUERIES),
        (
            WITHOUT_ROWID_SCHEMA_AND_ROWS,
            WITHOUT_ROWID_WRITES,
            WITHOUT_ROWID_QUERIES,
        ),
    ] {
        let file = LegacyFile::new(1, sql);
        let db = file.open();
        let conn = db.connect_limbo();
        execute_all(&conn, writes);
        assert_ok_in_both(&conn, &db);
        assert_same_rows_as_sqlite(&conn, &db, queries);
    }
}

#[test]
fn schema_changes_keep_desc_keys_ascending() {
    let file = LegacyFile::new(1, SCHEMA_AND_ROWS);
    let db = file.open();
    let conn = db.connect_limbo();
    execute_all(
        &conn,
        &[
            "CREATE INDEX t_new ON t (a DESC, id)",
            "CREATE TABLE n (a INT UNIQUE, b INT, UNIQUE (b DESC))",
            "INSERT INTO n VALUES (1, 10), (2, 20), (3, 30)",
            "CREATE TABLE nw (a INT, b INT, PRIMARY KEY (a DESC)) WITHOUT ROWID",
            "INSERT INTO nw VALUES (1, 10), (2, 20), (3, 30)",
            "REINDEX",
            "ALTER TABLE t ADD COLUMN c INT",
            "ALTER TABLE u RENAME COLUMN a TO aa",
            "ALTER TABLE p RENAME TO pp",
            "INSERT INTO t VALUES (5, 25, 'x', 1)",
            "INSERT INTO u VALUES (5, 25, 1)",
            "INSERT INTO pp VALUES (25, 5)",
        ],
    );
    assert_ok_in_both(&conn, &db);
    assert_same_rows_as_sqlite(
        &conn,
        &db,
        &[
            "SELECT id FROM t INDEXED BY t_new WHERE a = 40",
            "SELECT a FROM n WHERE b = 30",
            "SELECT b FROM nw WHERE a = 3",
            "SELECT id FROM u WHERE aa = 25",
            "SELECT b FROM pp WHERE a = 40",
        ],
    );
}

/// `id INTEGER PRIMARY KEY DESC` is not an alias of the rowid, so ALTER TABLE must not write
/// the table back without DESC.
#[test]
fn alter_table_keeps_desc_in_the_stored_sql() {
    let file = LegacyFile::new(1, SCHEMA_AND_ROWS);
    let db = file.open();
    let conn = db.connect_limbo();
    execute_all(&conn, &["ALTER TABLE i RENAME COLUMN a TO aa"]);
    let sql: Vec<(String,)> = conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'i'");
    assert!(sql[0].0.contains("DESC"), "{sql:?}");
    assert_ok_in_both(&conn, &db);
}

/// The schema that a connection reads again after another program changes the file.
#[test]
fn a_reparsed_schema_reads_desc_keys_as_ascending() {
    let file = LegacyFile::new(1, SCHEMA_AND_ROWS);
    let db = file.open();
    let conn = db.connect_limbo();
    conn.force_reparse_schema_without_publish().unwrap();
    assert_same_rows_as_sqlite(&conn, &db, QUERIES);
    execute_all(&conn, WRITES);
    assert_ok_in_both(&conn, &db);
}

#[test]
fn an_attached_file_keeps_its_own_order() {
    let legacy = LegacyFile::new(1, SCHEMA_AND_ROWS);
    let db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_attach(true))
        .build();
    let conn = db.connect_limbo();
    execute_all(
        &conn,
        &[
            "CREATE TABLE m (a INT)",
            "CREATE INDEX m_a ON m (a DESC)",
            "INSERT INTO m VALUES (10), (20), (30)",
            &format!("ATTACH '{}' AS old", legacy.path.display()),
            "INSERT INTO old.t VALUES (5, 25, 'x')",
            "INSERT INTO m VALUES (25)",
        ],
    );
    let ids: Vec<(i64,)> = conn.exec_rows("SELECT id FROM old.t WHERE a = 40");
    assert_eq!(ids, [(4,)]);
    let values: Vec<(i64,)> = conn.exec_rows("SELECT a FROM m WHERE a = 30");
    assert_eq!(values, [(30,)]);
    rusqlite_integrity_check(&legacy.path).unwrap();
    rusqlite_integrity_check(&db.path).unwrap();
}

/// VACUUM writes the file again with schema format 4, where DESC has its meaning.
#[test]
fn vacuum_makes_desc_keys_descending() {
    let file = LegacyFile::new(1, SCHEMA_AND_ROWS);
    let db = file.open();
    let conn = db.connect_limbo();
    execute_all(&conn, &["VACUUM"]);
    execute_all(&conn, WRITES);
    assert_ok_in_both(&conn, &db);
    let desc: Vec<(i64,)> =
        conn.exec_rows("SELECT \"desc\" FROM pragma_index_xinfo('t_a') WHERE key");
    assert_eq!(desc, [(1,)]);
    assert_same_rows_as_sqlite(&conn, &db, QUERIES);
}

/// MVCC builds the schema and the order of the index keys again when it reads its log.
#[test]
fn mvcc_keeps_desc_keys_ascending() {
    let legacy = LegacyFile::new(1, SCHEMA_AND_ROWS);
    {
        let db = legacy.open();
        let conn = db.connect_limbo();
        execute_all(
            &conn,
            &[
                "PRAGMA journal_mode = 'mvcc'",
                "PRAGMA mvcc_checkpoint_threshold = -1",
                "CREATE INDEX t_new ON t (a DESC, id)",
            ],
        );
        execute_all(&conn, WRITES);
    }
    let db = legacy.open();
    let conn = db.connect_limbo();
    let ids: Vec<(i64,)> = conn.exec_rows("SELECT id FROM t WHERE a = 45");
    assert_eq!(ids, [(7,)]);
    let ids: Vec<(i64,)> = conn.exec_rows("SELECT id FROM t INDEXED BY t_new ORDER BY a DESC");
    assert_eq!(ids, [(7,), (3,), (4,), (5,), (1,), (6,)]);
    execute_all(
        &conn,
        &[
            "INSERT INTO t VALUES (8, 26, 'x')",
            "PRAGMA journal_mode = 'wal'",
        ],
    );
    assert_ok_in_both(&conn, &db);
    assert_same_rows_as_sqlite(&conn, &db, QUERIES);
}

/// A concurrent transaction keeps the order of the index keys, also after a rollback and a
/// checkpoint, and another connection reads only committed rows.
#[test]
fn concurrent_transactions_keep_desc_keys_ascending() {
    let legacy = LegacyFile::new(1, SCHEMA_AND_ROWS);
    let db = legacy.open();
    let writer = db.connect_limbo();
    execute_all(&writer, &["PRAGMA journal_mode = 'mvcc'"]);
    let reader = db.connect_limbo();
    let ids_in_index_order = |conn: &Arc<Connection>| -> Vec<(i64,)> {
        conn.exec_rows("SELECT id FROM t INDEXED BY t_a WHERE a > 15 ORDER BY a")
    };

    execute_all(
        &writer,
        &[
            "BEGIN CONCURRENT",
            "INSERT INTO t VALUES (5, 25, 'x')",
            "DELETE FROM t WHERE a = 20",
        ],
    );
    assert_eq!(ids_in_index_order(&writer), [(5,), (3,), (4,)]);
    assert_eq!(ids_in_index_order(&reader), [(2,), (3,), (4,)]);
    execute_all(&writer, &["ROLLBACK"]);
    assert_eq!(ids_in_index_order(&writer), [(2,), (3,), (4,)]);

    execute_all(&writer, &["BEGIN CONCURRENT"]);
    execute_all(&reader, &["BEGIN CONCURRENT"]);
    execute_all(&writer, &["INSERT INTO t VALUES (6, 35, 'x')"]);
    execute_all(&reader, &["INSERT INTO t VALUES (7, 22, 'y')"]);
    execute_all(&writer, &["COMMIT"]);
    assert_eq!(ids_in_index_order(&reader), [(2,), (7,), (3,), (4,)]);
    execute_all(&reader, &["COMMIT"]);
    for conn in [&writer, &reader] {
        assert_eq!(ids_in_index_order(conn), [(2,), (7,), (3,), (6,), (4,)]);
    }

    execute_all(
        &writer,
        &[
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "INSERT INTO t VALUES (8, 26, 'x')",
            "PRAGMA journal_mode = 'wal'",
        ],
    );
    assert_ok_in_both(&writer, &db);
    assert_same_rows_as_sqlite(&writer, &db, QUERIES);
}

/// A file without a schema can have schema format 0. The first CREATE TABLE makes it 4.
#[test]
fn a_file_with_schema_format_0_gets_descending_keys() {
    let file = LegacyFile::new(0, "PRAGMA user_version = 1");
    let db = file.open();
    let conn = db.connect_limbo();
    execute_all(
        &conn,
        &[
            "CREATE TABLE n (a INT, UNIQUE (a DESC))",
            "INSERT INTO n VALUES (10), (30), (20)",
        ],
    );
    assert_ok_in_both(&conn, &db);
    assert_same_rows_as_sqlite(&conn, &db, &["SELECT a FROM n WHERE a = 30"]);
}

/// A database file that SQLite wrote with a schema format below 4.
struct LegacyFile {
    path: PathBuf,
    _dir: TempDir,
}

impl LegacyFile {
    fn new(format: u8, sql: &str) -> Self {
        const FORMAT_OFFSET: usize = 44;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("legacy.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.set_db_config(DbConfig::SQLITE_DBCONFIG_LEGACY_FILE_FORMAT, true)
            .unwrap();
        conn.execute_batch(sql).unwrap();
        conn.close().unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        let written = &mut bytes[FORMAT_OFFSET..FORMAT_OFFSET + 4];
        assert_eq!(written, [0, 0, 0, format.min(1)]);
        // SQLite writes format 1 here. Formats 2 and 3 store indexes in the same way.
        written[3] = format;
        std::fs::write(&path, bytes).unwrap();
        Self { path, _dir: dir }
    }

    fn open(&self) -> TempDatabase {
        TempDatabase::new_with_existent(&self.path)
    }
}

fn execute_all(conn: &Arc<Connection>, statements: &[&str]) {
    for sql in statements {
        limbo_exec_rows(conn, sql);
    }
}

fn assert_ok_in_both(conn: &Arc<Connection>, db: &TempDatabase) {
    let turso: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(turso, [("ok".to_string(),)]);
    rusqlite_integrity_check(&db.path).unwrap();
}

fn assert_same_rows_as_sqlite(conn: &Arc<Connection>, db: &TempDatabase, queries: &[&str]) {
    let sqlite = rusqlite::Connection::open(&db.path).unwrap();
    for sql in queries {
        assert_eq!(
            limbo_exec_rows(conn, sql),
            sqlite_exec_rows(&sqlite, sql),
            "{sql}"
        );
    }
}
