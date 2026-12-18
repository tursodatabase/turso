use crate::assertions::{AssertColumn, AssertProgram, AssertQueryPlan, Cell};
use crate::common::{limbo_exec_rows, sqlite_exec_rows, ExecRows, TempDatabase};
use asserting::prelude::*;
use rusqlite::Connection as SqliteConnection;
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::vdbe::insn::{HaltAction, Insn};
use turso_core::{ConnectOpts, LimboError, SessionRole, StepResult, Value};
use turso_core::{Database, DatabaseOpts, MemoryIO, OpenFlags, IO};
use turso_sqlite::SqliteDialect;

#[turso_macros::test(mvcc, init_sql = "create table test (i integer);")]
fn test_statement_reset_bind(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    let mut stmt = conn.prepare("select ?")?;

    stmt.bind_at(1.try_into()?, Value::from_i64(1))?;
    stmt.run_with_row_callback(|row| {
        assert_eq!(
            *row.get::<&Value>(0).unwrap(),
            turso_core::Value::from_i64(1)
        );
        Ok(())
    })
    .unwrap();

    stmt.reset()?;

    stmt.bind_at(1.try_into()?, Value::from_i64(2))?;

    stmt.run_with_row_callback(|row| {
        assert_eq!(
            *row.get::<&Value>(0).unwrap(),
            turso_core::Value::from_i64(2)
        );
        Ok(())
    })
    .unwrap();

    Ok(())
}

#[turso_macros::test]
fn recursive_cte_with_bound_termination_predicate(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let mut stmt = conn.prepare(
        "SELECT (
            WITH RECURSIVE seq(x) AS (
                VALUES(1)
                UNION ALL
                SELECT x + 1 FROM seq WHERE x < ?
            )
            SELECT count(*) FROM seq
        )",
    )?;
    stmt.bind_at(1.try_into()?, Value::from_i64(100))?;
    stmt.run_with_row_callback(|row| {
        assert_eq!(*row.get::<&Value>(0).unwrap(), Value::from_i64(100));
        Ok(())
    })?;
    Ok(())
}

#[turso_macros::test]
fn recursive_cte_explain_query_plan_shows_setup_and_recursive_step(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let eqp_rows = limbo_exec_rows(
        &conn,
        "EXPLAIN QUERY PLAN
         WITH RECURSIVE t(a) AS (SELECT 1 UNION ALL SELECT a + 1 FROM t WHERE a < 3)
         SELECT * FROM t",
    );
    let plan = eqp_rows
        .iter()
        .filter_map(|row| match row.get(3) {
            Some(rusqlite::types::Value::Text(detail)) => Some(detail.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert_that!(plan)
        .contains("SETUP")
        .contains("RECURSIVE STEP");
    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "create table test (i integer);")]
fn test_statement_bind(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    let mut stmt = conn.prepare("select ?, ?1, :named, ?3, ?4")?;

    stmt.bind_at(1.try_into()?, Value::build_text("hello"))?;

    let i = stmt.parameters().index(":named").unwrap();
    stmt.bind_at(i, Value::from_i64(42))?;

    stmt.bind_at(3.try_into()?, Value::from_blob(vec![0x1, 0x2, 0x3]))?;

    stmt.bind_at(4.try_into()?, Value::from_f64(0.5))?;

    assert_eq!(stmt.parameters().count(), 4);

    stmt.run_with_row_callback(|row| {
        assert_that!(row.get_values().cloned().collect::<Vec<_>>()).is_equal_to(row![
            "hello",
            "hello",
            42,
            vec![0x1_u8, 0x2, 0x3],
            0.5
        ]);
        Ok(())
    })
    .unwrap();

    Ok(())
}

#[turso_macros::test]
fn test_open_existing_without_rowid_database(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let temp_dir = TempDir::new()?;
    let db_path = temp_dir.path().join("without_rowid.db");
    let query = "SELECT key, value FROM config ORDER BY key";
    let schema_query = "SELECT sql FROM sqlite_schema WHERE name = 'config'";

    let (sqlite_rows, sqlite_schema) = {
        let sqlite = SqliteConnection::open(&db_path)?;
        sqlite.pragma_update(None, "journal_mode", "wal")?;
        sqlite.execute_batch(
            "CREATE TABLE config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            ) WITHOUT ROWID;
            INSERT INTO config VALUES ('language', 'en');
            INSERT INTO config VALUES ('theme', 'dark');
            PRAGMA wal_checkpoint(TRUNCATE);",
        )?;

        (
            sqlite_exec_rows(&sqlite, query),
            sqlite_exec_rows(&sqlite, schema_query),
        )
    };

    let db = TempDatabase::new_with_existent(&db_path);
    let conn = db.connect_limbo();

    assert_eq!(limbo_exec_rows(&conn, query), sqlite_rows);
    assert_eq!(limbo_exec_rows(&conn, schema_query), sqlite_schema);

    assert_that!(conn.prepare("SELECT rowid FROM config"))
        .err()
        .display_string()
        .contains("no such column: rowid");

    Ok(())
}

#[turso_macros::test]
fn test_without_rowid_table_with_secondary_index(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let temp_dir = TempDir::new()?;
    let db_path = temp_dir.path().join("without_rowid_index.db");
    let queries = [
        "SELECT count(*) FROM t0 FULL JOIN t1 ON NULL",
        "SELECT count(*) FROM t0 RIGHT JOIN t1 ON NULL",
        "SELECT NULL FROM t0 FULL JOIN t1 ON NULL",
        "SELECT count(*) FROM t2 FULL JOIN t3 ON NULL",
        "SELECT count(*) FROM t2 RIGHT JOIN t3 ON NULL",
        "SELECT NULL FROM t2 FULL JOIN t3 ON NULL",
        "SELECT count(*) FROM t2 RIGHT JOIN t3 ON t2.c0 = t3.c0",
        "SELECT count(*) FROM t2 RIGHT JOIN t3 ON t3.c1 = t2.c0 + 1",
        "SELECT c0, c1 FROM t3 ORDER BY c1",
        "SELECT c0 FROM t3 WHERE c1 = 4",
        "SELECT t2.c0, t3.c0 FROM t2 JOIN t3 ON t3.c1 = t2.c0 + 1 ORDER BY t2.c0",
    ];

    let sqlite_rows = {
        let sqlite = SqliteConnection::open(&db_path)?;
        sqlite.pragma_update(None, "journal_mode", "wal")?;
        sqlite.execute_batch(
            "CREATE TABLE t0(c0);
            CREATE TABLE t1(c0 PRIMARY KEY, c1) WITHOUT ROWID;
            CREATE INDEX t1_i0 ON t1(c1);
            CREATE TABLE t2(c0);
            CREATE TABLE t3(c0 PRIMARY KEY, c1) WITHOUT ROWID;
            CREATE INDEX t3_i0 ON t3(c1);
            INSERT INTO t2 VALUES (1), (3), (7);
            INSERT INTO t3 VALUES (1, 2), (3, 4), (5, 6);
            PRAGMA wal_checkpoint(TRUNCATE);",
        )?;
        queries
            .iter()
            .map(|query| sqlite_exec_rows(&sqlite, query))
            .collect::<Vec<_>>()
    };

    let db = TempDatabase::new_with_existent(&db_path);
    let conn = db.connect_limbo();
    for (query, sqlite_rows) in queries.iter().zip(sqlite_rows) {
        assert_eq!(limbo_exec_rows(&conn, query), sqlite_rows, "{query}");
    }

    assert_that!(conn.prepare("SELECT c0 FROM t3 INDEXED BY t3_i0 WHERE c1 = 4"))
        .err()
        .display_string()
        .contains("INDEXED BY is not supported on WITHOUT ROWID tables");

    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "create table test (a integer, b integer, c integer, d integer);"
)]
fn test_insert_parameter_remap(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // ───────────────────────  schema  ──────────────────────────────
    // Table             a     b     c     d
    // INSERT lists:     d ,   c ,   a ,   b
    // VALUES list:    22 ,   ?1 ,   7 ,   ?2
    //
    // Expected row on disk:  a = 7 , b = ?2 , c = ?1 , d = 22
    //
    // We bind ?1 = 111 and ?2 = 222 and expect (7,222,111,22).
    // ───────────────────────────────────────────────────────────────

    let conn = tmp_db.connect_limbo();

    // prepare INSERT with re-ordered columns and constants
    let mut ins = conn.prepare("insert into test (d, c, a, b) values (22, ?, 7, ?);")?;
    let args = [Value::from_i64(111), Value::from_i64(222)];
    for (i, arg) in args.iter().enumerate() {
        let idx = i + 1;
        ins.bind_at(idx.try_into()?, arg.clone())?;
    }
    ins.run_with_row_callback(|_| panic!("Unexpected row"))?;

    let mut sel = conn.prepare("select a, b, c, d from test;")?;
    sel.run_with_row_callback(|row| {
        // insert_index = 3
        // A = 7
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(7));
        // insert_index = 4
        // B = 222
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::from_i64(222));
        // insert_index = 2
        // C = 111
        assert_eq!(row.get::<&Value>(2).unwrap(), &Value::from_i64(111));
        // insert_index = 1
        // D = 22
        assert_eq!(row.get::<&Value>(3).unwrap(), &Value::from_i64(22));
        Ok(())
    })?;

    // exactly two distinct parameters were used
    assert_eq!(ins.parameters().count(), 2);

    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "create table test (a integer, b integer, c integer, d integer);"
)]
fn test_insert_parameter_remap_all_params(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // ───────────────────────  schema  ──────────────────────────────
    // Table             a     b     c     d
    // INSERT lists:     d ,   a ,   c ,   b
    // VALUES list:     ?1 ,  ?2 ,  ?3 ,  ?4
    //
    // Expected row on disk:  a = ?2 , b = ?4 , c = ?3 , d = ?1
    //
    // We bind ?1 = 999, ?2 = 111, ?3 = 333, ?4 = 444.
    // The row should be (111, 444, 333, 999).
    // ───────────────────────────────────────────────────────────────

    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (d, a, c, b) values (?, ?, ?, ?);")?;

    let values = [
        Value::from_i64(999), // ?1 → d
        Value::from_i64(111), // ?2 → a
        Value::from_i64(333), // ?3 → c
        Value::from_i64(444), // ?4 → b
    ];
    for (i, value) in values.iter().enumerate() {
        let idx = i + 1;
        ins.bind_at(idx.try_into()?, value.clone())?;
    }

    // execute the insert (no rows returned)
    ins.run_with_row_callback(|_| panic!("Unexpected row"))?;

    let mut sel = conn.prepare("select a, b, c, d from test;")?;
    sel.run_with_row_callback(|row| {
        // insert_index = 2
        // A = 111
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(111));
        // insert_index = 4
        // B = 444
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::from_i64(444));
        // insert_index = 3
        // C = 333
        assert_eq!(row.get::<&Value>(2).unwrap(), &Value::from_i64(333));
        // insert_index = 1
        // D = 999
        assert_eq!(row.get::<&Value>(3).unwrap(), &Value::from_i64(999));
        Ok(())
    })?;

    assert_eq!(ins.parameters().count(), 4);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "create table test (a integer, b integer, c integer, d integer);"
)]
fn test_insert_parameter_multiple_remap_backwards(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // ───────────────────────  schema  ──────────────────────────────
    // Table             a     b     c     d
    // INSERT lists:     d ,   c ,   b ,   a
    // VALUES list:     ?1 ,  ?2 ,  ?3 ,  ?4
    //
    // Expected row on disk:  a = ?1 , b = ?2 , c = ?3 , d = ?4
    //
    // The row should be (111, 222, 333, 444)
    // ───────────────────────────────────────────────────────────────

    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (d,c,b,a) values (?, ?, ?, ?);")?;

    let values = [
        Value::from_i64(444), // ?1 → d
        Value::from_i64(333), // ?2 → c
        Value::from_i64(222), // ?3 → b
        Value::from_i64(111), // ?4 → a
    ];
    for (i, value) in values.iter().enumerate() {
        let idx = i + 1;
        ins.bind_at(idx.try_into()?, value.clone())?;
    }

    // execute the insert (no rows returned)
    ins.run_with_row_callback(|_| panic!("Unexpected row"))?;

    let mut sel = conn.prepare("select a, b, c, d from test;")?;
    sel.run_with_row_callback(|row| {
        // insert_index = 2
        // A = 111
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(111));
        // insert_index = 4
        // B = 444
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::from_i64(222));
        // insert_index = 3
        // C = 333
        assert_eq!(row.get::<&Value>(2).unwrap(), &Value::from_i64(333));
        // insert_index = 1
        // D = 999
        assert_eq!(row.get::<&Value>(3).unwrap(), &Value::from_i64(444));
        Ok(())
    })?;

    assert_eq!(ins.parameters().count(), 4);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "create table test (a integer, b integer, c integer, d integer);"
)]
fn test_insert_parameter_multiple_no_remap(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // ───────────────────────  schema  ──────────────────────────────
    // Table             a     b     c     d
    // INSERT lists:     a ,   b ,   c ,   d
    // VALUES list:     ?1 ,  ?2 ,  ?3 ,  ?4
    //
    // Expected row on disk:  a = ?1 , b = ?2 , c = ?3 , d = ?4
    //
    // The row should be (111, 222, 333, 444)
    // ───────────────────────────────────────────────────────────────

    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (a,b,c,d) values (?, ?, ?, ?);")?;

    let values = [
        Value::from_i64(111), // ?1 → a
        Value::from_i64(222), // ?2 → b
        Value::from_i64(333), // ?3 → c
        Value::from_i64(444), // ?4 → d
    ];
    for (i, value) in values.iter().enumerate() {
        let idx = i + 1;
        ins.bind_at(idx.try_into()?, value.clone())?;
    }

    // execute the insert (no rows returned)
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select a, b, c, d from test;")?;
    sel.run_with_row_callback(|row| {
        // insert_index = 2
        // A = 111
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(111));
        // insert_index = 4
        // B = 444
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::from_i64(222));
        // insert_index = 3
        // C = 333
        assert_eq!(row.get::<&Value>(2).unwrap(), &Value::from_i64(333));
        // insert_index = 1
        // D = 999
        assert_eq!(row.get::<&Value>(3).unwrap(), &Value::from_i64(444));
        Ok(())
    })?;
    assert_eq!(ins.parameters().count(), 4);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "create table test (a integer, b integer, c integer, d integer);"
)]
fn test_insert_parameter_multiple_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // ───────────────────────  schema  ──────────────────────────────
    // Table             a     b     c     d
    // INSERT lists:     b ,   a ,   d ,   c
    // VALUES list:     (?1 ,  ?2 ,  ?3 ,  ?4),
    //                  (?5,   ?6,   ?7,   ?8);
    //
    // The row should be (111, 222, 333, 444), (555, 666, 777, 888)
    // ───────────────────────────────────────────────────────────────

    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (b,a,d,c) values (?, ?, ?, ?), (?, ?, ?, ?);")?;

    let values = [
        Value::from_i64(222), // ?1 → b
        Value::from_i64(111), // ?2 → a
        Value::from_i64(444), // ?3 → d
        Value::from_i64(333), // ?4 → c
        Value::from_i64(666), // ?1 → b
        Value::from_i64(555), // ?2 → a
        Value::from_i64(888), // ?3 → d
        Value::from_i64(777), // ?4 → c
    ];
    for (i, value) in values.iter().enumerate() {
        let idx = i + 1;
        ins.bind_at(idx.try_into()?, value.clone())?;
    }

    // execute the insert (no rows returned)
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select a, b, c, d from test;")?;
    let mut i = 0;
    sel.run_with_row_callback(|row| {
        assert_eq!(
            row.get::<&Value>(0).unwrap(),
            &Value::from_i64(if i == 0 { 111 } else { 555 })
        );
        assert_eq!(
            row.get::<&Value>(1).unwrap(),
            &Value::from_i64(if i == 0 { 222 } else { 666 })
        );
        assert_eq!(
            row.get::<&Value>(2).unwrap(),
            &Value::from_i64(if i == 0 { 333 } else { 777 })
        );
        assert_eq!(
            row.get::<&Value>(3).unwrap(),
            &Value::from_i64(if i == 0 { 444 } else { 888 })
        );
        i += 1;
        Ok(())
    })?;
    assert_eq!(ins.parameters().count(), 8);
    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "create table test (a integer, b text);")]
fn test_bind_parameters_update_query(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (a, b) values (3, 'test1');")?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut ins = conn.prepare("update test set a = ? where b = ?;")?;
    ins.bind_at(1.try_into()?, Value::from_i64(222))?;
    ins.bind_at(2.try_into()?, Value::build_text("test1"))?;

    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select a, b from test;")?;
    sel.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(222));
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::build_text("test1"),);
        Ok(())
    })?;
    assert_eq!(ins.parameters().count(), 2);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "create table test (a integer, b text, c integer, d integer);"
)]
fn test_bind_parameters_update_query_multiple_where(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (a, b, c, d) values (3, 'test1', 4, 5);")?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut ins = conn.prepare("update test set a = ? where b = ? and c = 4 and d = ?;")?;
    ins.bind_at(1.try_into()?, Value::from_i64(222))?;
    ins.bind_at(2.try_into()?, Value::build_text("test1"))?;
    ins.bind_at(3.try_into()?, Value::from_i64(5))?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select a, b, c, d from test;")?;
    sel.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(222));
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::build_text("test1"),);
        assert_eq!(row.get::<&Value>(2).unwrap(), &Value::from_i64(4));
        assert_eq!(row.get::<&Value>(3).unwrap(), &Value::from_i64(5));
        Ok(())
    })?;
    assert_eq!(ins.parameters().count(), 3);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT);"
)]
fn test_bind_parameters_update_rowid_alias(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let mut ins = conn.prepare("insert into test (id, name) values (1, 'test');")?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select id, name from test;")?;
    sel.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(1));
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::build_text("test"),);
        Ok(())
    })?;

    let mut ins = conn.prepare("update test set name = ? where id = ?;")?;
    ins.bind_at(1.try_into()?, Value::build_text("updated"))?;
    ins.bind_at(2.try_into()?, Value::from_i64(1))?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select id, name from test;")?;
    sel.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(1));
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::build_text("updated"),);
        Ok(())
    })?;
    assert_eq!(ins.parameters().count(), 2);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT, age integer);"
)]
fn test_bind_parameters_update_rowid_alias_seek_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("insert into test (id, name, age) values (1, 'test', 4);")?;
    conn.execute("insert into test (id, name, age) values (2, 'test', 11);")?;

    let mut sel = conn.prepare("select id, name, age from test;")?;
    let mut i = 0;
    sel.run_with_row_callback(|row| {
        assert_eq!(
            row.get::<&Value>(0).unwrap(),
            &Value::from_i64(if i == 0 { 1 } else { 2 })
        );
        assert_eq!(row.get::<&Value>(1).unwrap(), &Value::build_text("test"),);
        assert_eq!(
            row.get::<&Value>(2).unwrap(),
            &Value::from_i64(if i == 0 { 4 } else { 11 })
        );
        i += 1;
        Ok(())
    })?;

    let mut ins = conn.prepare("update test set name = ? where id < ? AND age between ? and ?;")?;
    ins.bind_at(1.try_into()?, Value::build_text("updated"))?;
    ins.bind_at(2.try_into()?, Value::from_i64(2))?;
    ins.bind_at(3.try_into()?, Value::from_i64(3))?;
    ins.bind_at(4.try_into()?, Value::from_i64(5))?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select name from test;")?;
    let mut i = 0;
    sel.run_with_row_callback(|row| {
        assert_eq!(
            row.get::<&Value>(0).unwrap(),
            &Value::build_text(if i == 0 { "updated" } else { "test" }),
        );
        i += 1;
        Ok(())
    })?;

    assert_eq!(ins.parameters().count(), 4);
    Ok(())
}

// TODO: mvcc fails with `BTree should have returned rowid after next`
#[turso_macros::test(
    init_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT, age integer);"
)]
fn test_bind_parameters_delete_rowid_alias_seek_out_of_order(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("insert into test (id, name, age) values (1, 'correct', 4);")?;
    conn.execute("insert into test (id, name, age) values (5, 'test', 11);")?;

    let mut ins =
        conn.prepare("delete from test where age between ? and ? AND id > ? AND name = ?;")?;
    ins.bind_at(1.try_into()?, Value::from_i64(10))?;
    ins.bind_at(2.try_into()?, Value::from_i64(12))?;
    ins.bind_at(3.try_into()?, Value::from_i64(4))?;
    ins.bind_at(4.try_into()?, Value::build_text("test"))?;
    ins.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut sel = conn.prepare("select name from test;")?;
    let mut i = 0;
    sel.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::build_text("correct"),);
        i += 1;
        Ok(())
    })?;

    assert_eq!(i, 1);
    assert_eq!(ins.parameters().count(), 4);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT);"
)]
fn test_cte_alias(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO test (id, name) VALUES (1, 'Limbo');")?;
    conn.execute("INSERT INTO test (id, name) VALUES (2, 'Turso');")?;

    let mut stmt1 = conn.prepare(
        "WITH a1 AS (SELECT id FROM test WHERE name = 'Limbo') SELECT a2.id FROM a1 AS a2",
    )?;
    stmt1.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(1));
        Ok(())
    })?;

    let mut stmt2 = conn
        .prepare("WITH a1 AS (SELECT id FROM test WHERE name = 'Turso') SELECT a2.id FROM a1 a2")?;
    stmt2.run_with_row_callback(|row| {
        assert_eq!(row.get::<&Value>(0).unwrap(), &Value::from_i64(2));
        Ok(())
    })?;
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT);"
)]
fn test_cte_with_union(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO test (id, name) VALUES (1, 'Alice');")?;
    conn.execute("INSERT INTO test (id, name) VALUES (2, 'Bob');")?;

    // Test 1: CTE with UNION ALL - CTE used in first SELECT
    let mut stmt = conn.prepare(
        "WITH t AS (SELECT id, name FROM test WHERE id = 1) SELECT * FROM t UNION ALL SELECT 99, 'Extra'",
    )?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;

    assert_that!(rows)
        .column(0)
        .is_equal_to(vec![Cell::from(1), Cell::from(99)]);

    // Test 2: CTE with UNION (not UNION ALL)
    let mut stmt = conn.prepare("WITH t AS (SELECT 1 as x) SELECT * FROM t UNION SELECT 2 as x")?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;

    assert_eq!(rows.len(), 2);

    // Test 3: Multiple CTEs with UNION ALL - both CTEs used in different branches
    let mut stmt = conn.prepare(
        "WITH t1 AS (SELECT id FROM test WHERE id = 1), t2 AS (SELECT id FROM test WHERE id = 2) \
         SELECT * FROM t1 UNION ALL SELECT * FROM t2",
    )?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;

    assert_that!(rows)
        .column(0)
        .is_equal_to(vec![Cell::from(1), Cell::from(2)]);

    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "create table t (x, y);")]
fn test_avg_agg(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("insert into t values (1, null), (2, null), (3, null), (null, null), (4, null)")?;
    let mut rows = Vec::new();
    let mut stmt = conn.prepare("select avg(x), avg(y) from t")?;
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;

    assert_eq!(stmt.num_columns(), 2);
    assert_eq!(stmt.get_column_name(0), "avg(x)");
    assert_eq!(stmt.get_column_name(1), "avg(y)");

    assert_eq!(
        rows,
        vec![vec![
            turso_core::Value::from_f64((1.0 + 2.0 + 3.0 + 4.0) / (4.0)),
            turso_core::Value::Null
        ]]
    );

    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE test (i INTEGER);")]
fn test_offset_limit_bind(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("INSERT INTO test VALUES (5), (4), (3), (2), (1)")?;

    for (limit, offset, expected) in [
        (
            2,
            1,
            vec![
                vec![turso_core::Value::from_i64(4)],
                vec![turso_core::Value::from_i64(3)],
            ],
        ),
        (0, 0, vec![]),
        (1, 0, vec![vec![turso_core::Value::from_i64(5)]]),
        (0, 1, vec![]),
        (1, 1, vec![vec![turso_core::Value::from_i64(4)]]),
    ] {
        let mut stmt = conn.prepare("SELECT * FROM test LIMIT ? OFFSET ?")?;
        stmt.bind_at(1.try_into()?, Value::from_i64(limit))?;
        stmt.bind_at(2.try_into()?, Value::from_i64(offset))?;

        let mut rows = Vec::new();
        stmt.run_with_row_callback(|row| {
            rows.push(row.get_values().cloned().collect::<Vec<_>>());
            Ok(())
        })?;

        assert_eq!(rows, expected);
    }

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_scalar_subquery_limit_bind(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    for (limit, expected) in [
        (Value::from_i64(0), Value::Null),
        (Value::build_text("0"), Value::Null),
        (Value::from_i64(1), Value::from_i64(5)),
        (Value::from_i64(2), Value::from_i64(5)),
        (Value::from_i64(-1), Value::from_i64(5)),
    ] {
        let mut stmt = conn.prepare("SELECT (SELECT 5 LIMIT ?)")?;
        assert_eq!(stmt.parameters().count(), 1);
        stmt.bind_at(1.try_into()?, limit)?;

        let mut rows = Vec::new();
        stmt.run_with_row_callback(|row| {
            rows.push(row.get_values().cloned().collect::<Vec<_>>());
            Ok(())
        })?;

        assert_eq!(rows, vec![vec![expected]]);
    }

    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_correlated_scalar_subquery_limit_offset_bind(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;

    let mut stmt = conn.prepare(
        "SELECT o.a, (SELECT i.a FROM t i WHERE i.a >= o.a ORDER BY i.a LIMIT ? OFFSET ?) FROM t o ORDER BY o.a",
    )?;
    stmt.bind_at(1.try_into()?, Value::from_i64(1))?;
    stmt.bind_at(2.try_into()?, Value::from_i64(1))?;

    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;

    assert_eq!(
        rows,
        vec![
            vec![Value::from_i64(1), Value::from_i64(2)],
            vec![Value::from_i64(2), Value::from_i64(3)],
            vec![Value::from_i64(3), Value::Null],
        ]
    );

    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE pf_job_queue (id INTEGER PRIMARY KEY, queue TEXT, available_at INTEGER, locked_until INTEGER, claim_receipt TEXT, job_attempts INTEGER, job_retry_limit INTEGER, _deleted INTEGER);"
)]
fn test_update_where_scalar_subquery_limit_bind(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "INSERT INTO pf_job_queue VALUES (1, 'q', 10, NULL, NULL, 0, 3, 0), (2, 'q', 5, NULL, NULL, 0, 3, 0)",
    )?;

    let mut stmt = conn.prepare(
        "UPDATE \"pf_job_queue\"
         SET \"job_attempts\" = \"job_attempts\" + 1,
             \"locked_until\" = ?,
             \"claim_receipt\" = ?
         WHERE \"id\" = (
           SELECT \"id\"
           FROM \"pf_job_queue\"
           WHERE \"queue\" = ?
             AND \"available_at\" <= ?
             AND (\"locked_until\" IS NULL OR \"locked_until\" <= ?)
             AND \"job_attempts\" < \"job_retry_limit\"
             AND \"_deleted\" = 0
           ORDER BY \"job_attempts\", \"available_at\", \"id\"
           LIMIT ?
         )
         RETURNING \"id\"",
    )?;
    assert_eq!(stmt.parameters().count(), 6);
    stmt.bind_at(1.try_into()?, Value::from_i64(100))?;
    stmt.bind_at(2.try_into()?, Value::build_text("receipt"))?;
    stmt.bind_at(3.try_into()?, Value::build_text("q"))?;
    stmt.bind_at(4.try_into()?, Value::from_i64(20))?;
    stmt.bind_at(5.try_into()?, Value::from_i64(20))?;
    stmt.bind_at(6.try_into()?, Value::from_i64(1))?;

    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;
    assert_eq!(rows, vec![vec![Value::from_i64(2)]]);

    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE test (k INTEGER PRIMARY KEY, v INTEGER);"
)]
fn test_upsert_parameters_order(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("INSERT INTO test VALUES (1, 2), (3, 4)")?;
    let mut stmt =
        conn.prepare("INSERT INTO test VALUES (?, ?), (?, ?) ON CONFLICT DO UPDATE SET v = ?")?;
    stmt.bind_at(1.try_into()?, Value::from_i64(1))?;
    stmt.bind_at(2.try_into()?, Value::from_i64(20))?;
    stmt.bind_at(3.try_into()?, Value::from_i64(3))?;
    stmt.bind_at(4.try_into()?, Value::from_i64(40))?;
    stmt.bind_at(5.try_into()?, Value::from_i64(66))?;
    stmt.run_with_row_callback(|_| panic!("unexpected row"))?;

    let mut rows = Vec::new();
    let mut stmt = conn.prepare("SELECT * FROM test")?;
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })?;

    assert_eq!(
        rows,
        vec![
            vec![
                turso_core::Value::from_i64(1),
                turso_core::Value::from_i64(66)
            ],
            vec![
                turso_core::Value::from_i64(3),
                turso_core::Value::from_i64(66)
            ]
        ]
    );
    Ok(())
}

// TODO: mvcc fails with:
// tests/integration/query_processing/test_read_path.rs:883:5:
// assertion `left == right` failed
//   left: [[Integer(0)]]
//  right: [[Integer(2)]]
#[turso_macros::test(init_sql = "CREATE TABLE test (k INTEGER PRIMARY KEY, v INTEGER);")]
fn test_multiple_connections_visibility(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();
    conn1.execute("BEGIN")?;
    conn1.execute("INSERT INTO test VALUES (1, 2), (3, 4)")?;
    let mut stmt = conn2.prepare("SELECT COUNT(*) FROM test").unwrap();
    let _ = stmt.step().unwrap();
    // intentionally drop not-fully-consumed statement in order to check that on Drop statement will execute reset with proper cleanup
    drop(stmt);
    conn1.execute("COMMIT")?;

    let rows: Vec<(i64,)> = conn2.exec_rows("SELECT COUNT(*) FROM test");
    assert_eq!(rows, vec![(2,)]);
    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE test (x);")]
fn test_stmt_reset(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn1 = tmp_db.connect_limbo();
    let mut stmt1 = conn1.prepare("INSERT INTO test VALUES (?)").unwrap();
    for _ in 0..3 {
        stmt1.reset()?;
        stmt1.bind_at(1.try_into().unwrap(), Value::Blob(vec![0u8; 1024]))?;
        loop {
            match stmt1.step().unwrap() {
                StepResult::Done => break,
                _ => tmp_db.io.step().unwrap(),
            }
        }
    }

    // force btree-page split which will be "unnoticed" by stmt1 if it will cache something in between of calls
    conn1
        .execute("INSERT INTO test VALUES (randomblob(1024))")
        .unwrap();

    stmt1.reset()?;
    stmt1.bind_at(1.try_into().unwrap(), Value::Blob(vec![0u8; 1024]))?;
    loop {
        match stmt1.step().unwrap() {
            StepResult::Done => break,
            _ => tmp_db.io.step().unwrap(),
        }
    }
    let rows: Vec<(i64,)> = conn1.exec_rows("SELECT rowid FROM test");
    assert_eq!(rows, vec![(1,), (2,), (3,), (4,), (5,)]);
    Ok(())
}

#[turso_macros::test]
fn test_prepare_rejects_empty_statements(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    let empty_inputs = [
        ";",
        ";;;",
        "   ",
        "\n\t",
        "-- comment",
        "/* comment */",
        "/**/",
    ];

    for sql in empty_inputs {
        let Err(LimboError::InvalidArgument(msg)) = conn.prepare(sql) else {
            panic!("Expected an invalid argument error for input: {sql}");
        };
        assert_that!(msg).contains("contains no statements");
    }

    let invalid_syntax_inputs = ["/* outer /* inner */ still outer */"];
    for sql in invalid_syntax_inputs {
        let Err(err) = conn.prepare(sql) else {
            panic!("Expected parse error for input: {sql}");
        };
        match err {
            LimboError::ParseError(_) | LimboError::LexerError(_) => {}
            other => panic!("Unexpected error for input {sql}: {other}"),
        }
    }
}

#[turso_macros::test]
/// Test that we can join up to 64 tables, and trying to join more should fail with an error instead of panicing.
fn test_max_joined_tables_limit(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    // Create 65 tables
    for i in 0..65 {
        conn.execute(format!("CREATE TABLE t{i} (id INTEGER)"))
            .unwrap();
    }

    // Join 64 tables - should succeed
    let mut sql = String::from("SELECT * FROM t0");
    for i in 1..64 {
        sql.push_str(&format!(" JOIN t{i} ON t{i}.id = t0.id"));
    }
    conn.prepare(&sql).unwrap();

    // Try to join 65 tables - should fail
    sql.push_str(" JOIN t64 ON t64.id = t0.id");
    let Err(LimboError::ParseError(result)) = conn.prepare(&sql) else {
        panic!("Expected an error but got no error");
    };
    assert_that!(result).contains("at most 64 tables in a join");
}

#[turso_macros::test]
/// Test that we can create and select from a table with 1000 columns.
fn test_many_columns(tmp_db: TempDatabase) {
    let mut create_sql = String::from("CREATE TABLE test (");
    for i in 0..1000 {
        if i > 0 {
            create_sql.push_str(", ");
        }
        create_sql.push_str(&format!("col{i} INTEGER"));
    }
    create_sql.push(')');

    let conn = tmp_db.connect_limbo();
    conn.execute(&create_sql).unwrap();

    // Insert a row with values 0-999
    let mut insert_sql = String::from("INSERT INTO test VALUES (");
    for i in 0..1000 {
        if i > 0 {
            insert_sql.push_str(", ");
        }
        insert_sql.push_str(&i.to_string());
    }
    insert_sql.push(')');
    conn.execute(&insert_sql).unwrap();

    // Select every 100th column
    let mut select_sql = String::from("SELECT ");
    let mut first = true;
    for i in (0..1000).step_by(100) {
        if !first {
            select_sql.push_str(", ");
        }
        select_sql.push_str(&format!("col{i}"));
        first = false;
    }
    select_sql.push_str(" FROM test");

    let mut rows = Vec::new();
    let mut stmt = conn.prepare(&select_sql).unwrap();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })
    .unwrap();

    // Verify we got values 0,100,200,...,900
    assert_eq!(
        rows,
        vec![vec![
            turso_core::Value::from_i64(0),
            turso_core::Value::from_i64(100),
            turso_core::Value::from_i64(200),
            turso_core::Value::from_i64(300),
            turso_core::Value::from_i64(400),
            turso_core::Value::from_i64(500),
            turso_core::Value::from_i64(600),
            turso_core::Value::from_i64(700),
            turso_core::Value::from_i64(800),
            turso_core::Value::from_i64(900),
        ]]
    );
}

/// Regression test for https://github.com/tursodatabase/turso/issues/5232
/// SELECT with more than SQLITE_MAX_COLUMN (2000) columns should return an error,
/// not panic from u16 overflow.
#[turso_macros::test]
fn test_too_many_columns_in_select(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    // 2001 columns should exceed the SQLITE_MAX_COLUMN limit of 2000
    let columns = std::iter::repeat_n("1", 2001).collect::<Vec<_>>().join(",");
    let query = format!("SELECT {columns}");
    let result = conn.prepare(&query);
    assert!(
        result.is_err(),
        "Expected error for SELECT with 2001 columns"
    );
    let err = result.unwrap_err();
    assert!(
        matches!(err, LimboError::ParseError(ref msg) if msg.contains("too many columns")),
        "Expected 'too many columns' error, got: {err}"
    );

    // 2000 columns should be fine
    let columns = std::iter::repeat_n("1", 2000).collect::<Vec<_>>().join(",");
    let query = format!("SELECT {columns}");
    let result = conn.prepare(&query);
    assert!(result.is_ok(), "SELECT with 2000 columns should succeed");

    // UNION with too many columns should also error
    let columns = std::iter::repeat_n("1", 2001).collect::<Vec<_>>().join(",");
    let query = format!("SELECT {columns} UNION SELECT {columns}");
    let result = conn.prepare(&query);
    assert!(
        result.is_err(),
        "Expected error for UNION with 2001 columns"
    );
}

#[turso_macros::test(
    init_sql = "CREATE TABLE profiles (id INTEGER PRIMARY KEY, bio TEXT, user_id INTEGER NOT NULL)"
)]
fn test_bind_in_exists_subquery(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let query = "SELECT id, bio, user_id FROM profiles WHERE EXISTS (SELECT ?2 AS column1 FROM (VALUES (?1)) AS tbl_1_0 WHERE tbl_1_0.column1 = profiles.user_id)";

    // Verify expected behavior against sqlite (rusqlite) first.
    // init_sql already created the table via rusqlite; insert test data and
    // checkpoint so the row is visible to both engines.
    {
        let sqlite_conn = rusqlite::Connection::open(&tmp_db.path)?;
        sqlite_conn.execute(
            "INSERT INTO profiles (bio, user_id) VALUES ('Hello', 42)",
            [],
        )?;
        sqlite_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;

        let mut stmt = sqlite_conn.prepare(query)?;
        let sqlite_rows: Vec<(i64, String, i64)> = stmt
            .query_map(rusqlite::params![42, 1], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(sqlite_rows.len(), 1);
        assert_eq!(sqlite_rows[0].2, 42);
    }

    // Now verify turso matches sqlite with the same bound parameters.
    // Use has_slot() assertions to validate parameter registration — this is
    // the same check that bind_positional() performs in the Rust binding.
    // bind_at() alone silently succeeds even when parameters are unregistered,
    // which masked the bug this test is meant to catch.
    let conn = tmp_db.connect_limbo();
    let mut stmt = conn.prepare(query)?;
    assert!(
        stmt.parameters().has_slot(1.try_into().unwrap()),
        "parameter ?1 should be registered"
    );
    assert!(
        stmt.parameters().has_slot(2.try_into().unwrap()),
        "parameter ?2 should be registered"
    );
    stmt.bind_at(1.try_into()?, Value::from_i64(42))?;
    stmt.bind_at(2.try_into()?, Value::from_i64(1))?;
    let mut turso_rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        turso_rows.push(row.get::<&Value>(2).unwrap().clone());
        Ok(())
    })?;
    assert_that!(turso_rows)
        .single_element()
        .is_equal_to(Cell::from(42));
    Ok(())
}

/// Column names for bound parameters must match SQLite:
///   bare `?` → "?", explicit `?NNN` → "?NNN", named → verbatim text.
#[turso_macros::test(mvcc)]
fn test_parameter_column_names(tmp_db: TempDatabase) {
    let cases: &[(&str, &[&str])] = &[
        ("SELECT ?, ?", &["?", "?"]),
        ("SELECT ?1, ?2", &["?1", "?2"]),
        ("SELECT ?999", &["?999"]),
        ("SELECT :foo", &[":foo"]),
        ("SELECT @bar", &["@bar"]),
        ("SELECT $baz", &["$baz"]),
        (
            "SELECT ?, ?1, :foo, @bar, $baz",
            &["?", "?1", ":foo", "@bar", "$baz"],
        ),
        ("SELECT ? AS alias", &["alias"]),
    ];

    // Verify expected values against rusqlite (bundled SQLite)
    let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
    for (sql, expected) in cases {
        let stmt = sqlite_conn.prepare(sql).unwrap();
        let names: Vec<&str> = stmt.column_names();
        assert_eq!(names, *expected, "SQLite column names mismatch for: {sql}");
    }

    // Verify Turso matches
    let conn = tmp_db.connect_limbo();
    for (sql, expected) in cases {
        let stmt = conn.prepare(sql).unwrap();
        let names: Vec<String> = (0..stmt.num_columns())
            .map(|i| stmt.get_column_name(i).to_string())
            .collect();
        let expected: Vec<String> = expected.iter().map(|s| s.to_string()).collect();
        assert_eq!(names, expected, "Turso column names mismatch for: {sql}");
    }
}

/// The planner replaces some result columns with a column of a subquery: the
/// window rewrite and the unnesting of a correlated subquery do this. A
/// result column keeps the name that SQLite gives it before such a rewrite.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t(a, c);")]
fn test_rewritten_result_column_names(tmp_db: TempDatabase) {
    let queries = [
        "SELECT a, (SELECT max(c) FROM t u WHERE u.a = t.a) FROM t",
        "SELECT lead(c) OVER (), SUM(c) OVER (ORDER BY c), sum(c) OVER (ORDER BY c) FROM t",
        "SELECT a, max(c), lead(max(c)) OVER (), sum(max(c)) OVER (ORDER BY a) FROM t GROUP BY a",
        "SELECT (SELECT 1), lead(c) OVER (), (lag(c) OVER (ORDER BY a)) FROM t",
        "SELECT t.a, u.a, max(t.c) OVER () FROM t, t AS u",
        "SELECT sum(a), max(a) OVER (), column1 FROM s GROUP BY column1",
        "SELECT rowid, max(c) OVER () FROM t",
    ];

    let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
    sqlite_conn
        .execute_batch("CREATE TABLE t(a, c); CREATE TABLE s(a, column1);")
        .unwrap();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE s(a, column1)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30)")
        .unwrap();
    let assert_sqlite_names = |sql: &str| {
        let sqlite_stmt = sqlite_conn.prepare(sql).unwrap();
        let expected: Vec<String> = sqlite_stmt
            .column_names()
            .into_iter()
            .map(String::from)
            .collect();
        let stmt = conn.prepare(sql).unwrap();
        let names: Vec<String> = (0..stmt.num_columns())
            .map(|i| stmt.get_column_name(i).to_string())
            .collect();
        assert_eq!(names, expected, "Turso column names mismatch for: {sql}");
    };
    for sql in queries {
        assert_sqlite_names(sql);
    }

    // full_column_names names a column reference `table.column`, after the
    // table that it read before a rewrite moved it.
    sqlite_conn
        .execute_batch("PRAGMA full_column_names = ON")
        .unwrap();
    conn.execute("PRAGMA full_column_names = ON").unwrap();
    for sql in queries {
        assert_sqlite_names(sql);
    }
}

/// Parameters in expressions that produce no bytecode must still be counted,
/// as SQLite counts every parameter in the SQL text.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (x INTEGER);")]
fn test_parameters_count_includes_parameters_without_bytecode(tmp_db: TempDatabase) {
    let cases = [
        "SELECT x FROM t WHERE x = ?",
        "SELECT x FROM t WHERE 0 AND x = ?",
        "SELECT x FROM t WHERE 1 OR x = ?",
        "SELECT x FROM t WHERE x = ? AND 0 AND x = ?",
        "SELECT x FROM t WHERE 0 AND x = :a AND x = ?",
        "DELETE FROM t WHERE 0 AND x = ?",
        "DELETE FROM t WHERE 1 OR x = ?",
        "UPDATE t SET x = 1 WHERE 0 AND x = ?",
        "UPDATE t SET x = ? WHERE 1 OR x = ?",
        "UPDATE t SET x = t2.x FROM t AS t2 WHERE 0 AND t2.x = ?",
        "SELECT x FROM t WHERE x IN (SELECT x FROM t WHERE 0 AND x = ?)",
        "SELECT x FROM t WHERE 0 AND x IN (SELECT ?)",
        "SELECT x FROM t WHERE 0 AND EXISTS (SELECT 1 FROM t WHERE x = ?)",
        "SELECT x FROM t UNION SELECT x FROM t WHERE 0 AND x = ?",
        "WITH c AS (SELECT ?) SELECT 1",
        "WITH c AS (SELECT ?) SELECT x FROM t WHERE x = ?",
        "SELECT EXISTS (SELECT x FROM u ORDER BY ?)",
        "SELECT x FROM t WHERE EXISTS (SELECT ? FROM t)",
        "INSERT INTO u VALUES (1, 2) ON CONFLICT(x) WHERE 0 AND ? DO NOTHING",
        "INSERT INTO u VALUES (1, 2) ON CONFLICT(x) DO UPDATE SET y = ? WHERE 0 AND ?",
        "CREATE TABLE z AS SELECT 1 WHERE 0 AND ?",
    ];

    let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
    sqlite_conn
        .execute_batch(
            "CREATE TABLE t (x INTEGER); CREATE TABLE u (x INTEGER PRIMARY KEY, y UNIQUE);",
        )
        .unwrap();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE u (x INTEGER PRIMARY KEY, y UNIQUE)")
        .unwrap();
    for sql in cases {
        let sqlite_stmt = sqlite_conn.prepare(sql).unwrap();
        let stmt = conn.prepare(sql).unwrap();
        assert_eq!(
            stmt.parameters_count(),
            sqlite_stmt.parameter_count(),
            "{sql}"
        );
        assert_eq!(
            stmt.parameter_index(":a").map(|index| index.get()),
            sqlite_stmt.parameter_index(":a").unwrap(),
            "{sql}"
        );
    }
}

/// A fused column-range read (Insn::ColumnRange) must stay correct when
/// `cursor.record()` yields IO mid-instruction. Records spanning many
/// overflow pages are scanned through a reopened database whose IO only
/// completes one queued operation per yield, so the instruction is
/// re-entered repeatedly while filling its destination registers.
#[test]
fn test_column_range_reentry_after_io_yield() -> anyhow::Result<()> {
    use crate::queued_io::QueuedIo;
    use std::sync::Arc;
    use turso_core::{Database, DatabaseOpts};
    use turso_sqlite::SqliteDialect;

    const ROWS: i64 = 4;
    // ~100KB of TEXT per row spans dozens of overflow pages, so reading one
    // record requires many page fetches.
    const BIG_LEN: i64 = 100_000;

    let io = Arc::new(QueuedIo::new());
    let path = "column-range-io-reentry.db";
    let open = |io: Arc<QueuedIo>| -> anyhow::Result<Arc<Database>> {
        Ok(Database::open_file_with_flags(
            io,
            path,
            Default::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )?)
    };

    {
        let db = open(io.clone())?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        conn.execute("CREATE TABLE t(a INTEGER, b TEXT, c TEXT, d INTEGER, e TEXT)")?;
        for i in 0..ROWS {
            conn.execute(
                format!(
                    "INSERT INTO t VALUES ({i}, printf('%0{BIG_LEN}d', {i}), 'tail{i}', {}, 'end{i}')",
                    i * 7
                )
                .as_str(),
            )?;
        }
        conn.close()?;
    }

    // A fresh Database over the same backing file starts with a cold page
    // cache, so every record (and its overflow chain) must be read back.
    let db = open(io.clone())?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let mut stmt = conn.prepare("SELECT a, b, c, d, e FROM t")?;
    let mut io_yields = 0usize;
    let mut rows: Vec<(i64, usize, String, i64, String)> = Vec::new();
    loop {
        match stmt.step()? {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                rows.push((
                    row.get::<i64>(0)?,
                    row.get::<&str>(1)?.len(),
                    row.get::<&str>(2)?.to_string(),
                    row.get::<i64>(3)?,
                    row.get::<&str>(4)?.to_string(),
                ));
            }
            StepResult::IO | StepResult::Yield => {
                io_yields += 1;
                // Complete a single queued operation per yield to maximize
                // the number of times the column fetch is re-entered.
                io.step_one()?;
            }
            StepResult::Done => break,
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    assert!(
        io_yields > 0,
        "cold-cache overflow scan must yield IO so the column fetch is re-entered"
    );
    let expected: Vec<(i64, usize, String, i64, String)> = (0..ROWS)
        .map(|i| {
            (
                i,
                BIG_LEN as usize,
                format!("tail{i}"),
                i * 7,
                format!("end{i}"),
            )
        })
        .collect();
    assert_eq!(rows, expected);
    Ok(())
}

/// Like SQLite, reading the columns that come before a large value must not
/// read the overflow pages that hold that value. Each query scans a table
/// with a cold page cache and counts the pages it reads.
#[test]
fn test_columns_before_overflow_value_do_not_read_overflow_pages() -> anyhow::Result<()> {
    use crate::queued_io::{QueuedIo, QueuedIoOpKind};
    use std::sync::Arc;
    use turso_core::{Database, DatabaseOpts};
    use turso_sqlite::SqliteDialect;

    const ROWS: i64 = 8;
    // A 100KB value fills about 25 overflow pages of 4096 bytes.
    const BIG_LEN: i64 = 100_000;
    const OVERFLOW_PAGES_PER_ROW: usize = BIG_LEN as usize / 4096;

    let io = Arc::new(QueuedIo::new());
    let path = "columns-before-overflow-value.db";
    let open = |io: Arc<QueuedIo>| -> anyhow::Result<Arc<Database>> {
        Ok(Database::open_file_with_flags(
            io,
            path,
            Default::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )?)
    };

    {
        let db = open(io.clone())?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        conn.execute(
            "CREATE TABLE revisions(doc_id TEXT, rev INTEGER, saved_at INTEGER, body TEXT, tail TEXT)",
        )?;
        for i in 0..ROWS {
            conn.execute(
                format!(
                    "INSERT INTO revisions VALUES ('doc{i}', {i}, {}, printf('%0{BIG_LEN}d', {i}), 'tail{i}')",
                    i * 100
                )
                .as_str(),
            )?;
        }
        conn.close()?;
    }

    // A fresh Database over the same backing file starts with a cold page
    // cache, so every page the query needs is read again.
    let scan = |sql: &str| -> anyhow::Result<(Vec<Vec<Value>>, usize)> {
        let db = open(io.clone())?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        let mut stmt = conn.prepare(sql)?;
        let mut rows = Vec::new();
        let mut page_reads = 0;
        loop {
            match stmt.step()? {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    rows.push(row.get_values().cloned().collect::<Vec<_>>());
                }
                StepResult::IO | StepResult::Yield => {
                    while let Some(event) = io.step_one()? {
                        if event.kind == QueuedIoOpKind::Pread {
                            page_reads += 1;
                        }
                    }
                }
                StepResult::Done => break,
                r => panic!("unexpected step result: {r:?}"),
            }
        }
        Ok((rows, page_reads))
    };

    // Three leading columns (a fused column range) and a single column.
    for (sql, expected) in [
        (
            "SELECT doc_id, rev, saved_at FROM revisions",
            (0..ROWS)
                .map(|i| {
                    vec![
                        Value::build_text(format!("doc{i}")),
                        Value::from_i64(i),
                        Value::from_i64(i * 100),
                    ]
                })
                .collect::<Vec<_>>(),
        ),
        (
            "SELECT saved_at FROM revisions",
            (0..ROWS).map(|i| vec![Value::from_i64(i * 100)]).collect(),
        ),
    ] {
        let (rows, page_reads) = scan(sql)?;
        assert_eq!(rows, expected, "{sql}");
        // Reading one overflow page of each row would already take ROWS reads.
        assert!(
            page_reads < ROWS as usize,
            "{sql} read {page_reads} pages, as many as one overflow page per row"
        );
    }

    // A column after the large value still needs the overflow pages.
    let (rows, page_reads) = scan("SELECT rev, tail FROM revisions")?;
    let expected: Vec<Vec<Value>> = (0..ROWS)
        .map(|i| vec![Value::from_i64(i), Value::build_text(format!("tail{i}"))])
        .collect();
    assert_eq!(rows, expected);
    assert!(
        page_reads >= ROWS as usize * OVERFLOW_PAGES_PER_ROW,
        "reading the column after the large value read only {page_reads} pages"
    );
    Ok(())
}

/// A column read must not use bytes read for an earlier version of the row.
/// The inner table of the join is scanned once per outer row. After the first
/// outer row, an UPDATE on the same connection rewrites the large value, and
/// the next scan reads the row again from the same place on the same page.
#[turso_macros::test]
fn test_overflow_value_read_again_after_row_is_rewritten(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT, tail TEXT)")?;
    conn.execute(
        "INSERT INTO t VALUES (1, replace(hex(zeroblob(10000)), '0', 'a') || 'END1', 'tail')",
    )?;
    conn.execute("CREATE TABLE a(x INTEGER PRIMARY KEY, want TEXT)")?;
    conn.execute("INSERT INTO a VALUES (1, 'nomatch'), (2, 'zzzzEND1')")?;

    let mut stmt = conn.prepare(
        "SELECT a.x, substr(t.b, 19995, 10), t.tail FROM a LEFT JOIN t ON instr(t.b, a.want) > 0",
    )?;
    let next_row = |stmt: &mut turso_core::Statement| -> anyhow::Result<Vec<Value>> {
        loop {
            match stmt.step()? {
                StepResult::Row => {
                    return Ok(stmt.row().unwrap().get_values().cloned().collect());
                }
                StepResult::IO => stmt._io().step()?,
                r => panic!("unexpected step result: {r:?}"),
            }
        }
    };
    assert_eq!(
        next_row(&mut stmt)?,
        vec![Value::from_i64(1), Value::Null, Value::Null]
    );
    conn.execute("UPDATE t SET b = replace(b, 'a', 'z'), tail = 'new tail'")?;
    assert_eq!(
        next_row(&mut stmt)?,
        vec![
            Value::from_i64(2),
            Value::build_text("zzzzzzEND1"),
            Value::build_text("new tail"),
        ]
    );
    Ok(())
}

#[test]
fn test_negate_blob_subscript_invalid_utf8_no_panic() {
    // Reproduces fuzzer bug at seed 27035.
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:",
        OpenFlags::Create,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        conn.execute("SELECT -X'18530E218A8D2D8D8F7456733370E68357745AFE13FC1B94751B77FCB00D0CAD971017936278BFF49BB4C8BD47F874ECA5226D3A433B7DFCD18661673598CED1FDB30A795F6F25'[2]")
    }));
    assert!(
        result.is_ok(),
        "Negating a blob subscript with invalid UTF-8 text should not panic"
    );
}

#[test]
fn nth_value_reads_from_saved_rows_without_an_accumulator() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE items(value)").unwrap();

    let statement = conn
        .prepare("SELECT nth_value(value, 2) OVER (ORDER BY value) FROM items")
        .unwrap();
    let instructions = &statement.get_program().insns;

    let missing_row_target = instructions
        .iter()
        .find_map(|instruction| match instruction {
            Insn::SeekRowid { target_pc, .. } => Some(target_pc.as_offset_int() as usize),
            _ => None,
        })
        .expect("nth_value must read its answer from the saved window rows");
    assert!(
        matches!(
            &instructions[missing_row_target],
            Insn::Halt {
                on_error: HaltAction::ABORT,
                ..
            }
        ),
        "a missing saved row must stop execution instead of returning NULL"
    );
    assert!(
        instructions.iter().all(|instruction| !matches!(
            instruction,
            Insn::AggStep { .. } | Insn::AggValue { .. }
        )),
        "nth_value must not keep another copy of saved values in an accumulator"
    );
}

/// If two terms of a clause compare the same expression, the program computes it one time.
#[turso_macros::test]
fn terms_of_a_clause_compute_a_shared_operand_one_time(db: TempDatabase) {
    let conn = db.connect_limbo();
    for sql in [
        "CREATE TABLE a(x, y)",
        "CREATE TABLE b(x, y)",
        "CREATE TABLE c(x, y, z)",
        "CREATE INDEX c_x ON c(x)",
        "CREATE INDEX c_y ON c(y)",
        "INSERT INTO a SELECT value, value FROM generate_series(1, 1000)",
        "INSERT INTO b SELECT value, value FROM generate_series(1, 1000)",
        "ANALYZE",
    ] {
        conn.execute(sql).unwrap();
    }
    for (query, step, calls) in [
        (
            "SELECT * FROM a WHERE length(y) > 1 AND length(y) < 3",
            "SCAN a",
            1,
        ),
        // The filter of b runs while the hash table is filled, and the filter of a after it.
        (
            "SELECT a.y, b.y FROM a JOIN b ON a.x = b.x \
             WHERE length(a.y) > 1 AND length(a.y) < 3 AND length(b.y) > 1 AND length(b.y) < 3",
            "HASH JOIN b",
            2,
        ),
        // The search of each index has its own remaining terms.
        (
            "SELECT * FROM c WHERE (x = 1 AND length(z) > 1 AND length(z) < 3) \
             OR (y = 2 AND length(z) > 4 AND length(z) < 9)",
            "MULTI-INDEX OR c",
            2,
        ),
        (
            "SELECT x FROM a GROUP BY x HAVING length(max(y)) > 1 AND length(max(y)) < 3",
            "SCAN a",
            1,
        ),
        (
            "SELECT max(y) FROM a HAVING length(max(y)) > 1 AND length(max(y)) < 3",
            "SCAN a",
            1,
        ),
    ] {
        assert_that!(limbo_exec_rows(
            &conn,
            &format!("EXPLAIN QUERY PLAN {query}")
        ))
        .named(query)
        .has_step_containing(step);
        assert_that!(limbo_exec_rows(&conn, &format!("EXPLAIN {query}")))
            .named(query)
            .has_calls_of_function("length", calls);
    }
}

/// A constant bound on the rowid of the inner table limits the rows that the
/// build of its temporary index reads. With `e.id > 10`, the build seeks to the
/// first rowid after 10 instead of reading the table from its first row.
#[test]
fn temporary_index_build_seeks_to_constant_rowid_bound() {
    let first_read = temporary_index_build_first_read(
        &[],
        "SELECT count(e.id) FROM customers c
         LEFT JOIN events e ON e.region = c.region AND e.id > 10",
    );
    assert!(
        matches!(first_read, Insn::SeekGT { is_index: false, .. }),
        "the build must seek to the rowid bound, not read events from its first row: {first_read:?}"
    );
}

/// A constant bound on an indexed column of the inner table limits the rows
/// that the build of its temporary index reads. With `e.created_at > 10`, the
/// build seeks in the index on `(created_at, region)`, which has each column
/// that the temporary index needs.
#[test]
fn temporary_index_build_seeks_to_constant_bound_in_index() {
    let first_read = temporary_index_build_first_read(
        &["CREATE INDEX events_created_at ON events(created_at, region)"],
        "SELECT count(e.id) FROM customers c
         LEFT JOIN events e ON e.region = c.region AND e.created_at > 10",
    );
    assert!(
        matches!(first_read, Insn::SeekGT { is_index: true, .. }),
        "the build must seek in the index to the bound, not read events from its first row: {first_read:?}"
    );
}

/// An index that does not have `region` would make the build seek each row
/// of the range in the table. For a wide range that costs more than one read
/// of the whole table, so the build reads the table.
#[test]
fn temporary_index_build_reads_table_when_index_lacks_a_column() {
    let first_read = temporary_index_build_first_read(
        &["CREATE INDEX events_created_at ON events(created_at)"],
        "SELECT count(e.id) FROM customers c
         LEFT JOIN events e ON e.region = c.region AND e.created_at > 10",
    );
    assert!(
        matches!(first_read, Insn::Rewind { .. }),
        "the build must read events from its first row: {first_read:?}"
    );
}

/// The first instruction that positions a cursor in the build of the
/// temporary index of `sql`, on the tables `customers` and `events` and the
/// extra `schema`.
fn temporary_index_build_first_read(schema: &[&str], sql: &str) -> Insn {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE customers(id INTEGER PRIMARY KEY, region INT)")
        .unwrap();
    conn.execute("CREATE TABLE events(id INTEGER PRIMARY KEY, region INT, created_at INT)")
        .unwrap();
    for statement in schema {
        conn.execute(statement).unwrap();
    }

    let statement = conn.prepare(sql).unwrap();
    let instructions = &statement.get_program().insns;
    let build_start = instructions
        .iter()
        .position(|instruction| matches!(instruction, Insn::OpenAutoindex { .. }))
        .expect("the join must build a temporary index on events");
    instructions[build_start..]
        .iter()
        .find(|instruction| {
            matches!(
                instruction,
                Insn::Rewind { .. } | Insn::SeekGT { .. } | Insn::SeekGE { .. }
            )
        })
        .expect("the build must read events")
        .clone()
}
