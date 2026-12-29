//! The `pg_class` relation catalog: created by the
//! PostgreSQL frontend when it opens a database writable, maintained by
//! every dialect in the same transaction as `sqlite_schema`.

use std::sync::Arc;

use crate::common::TempDatabase;
use turso_core::{Connection, SessionRole, Value};

/// The stored rows of `pg_class` as `(oid, relname, relnamespace, relkind,
/// engine owner)`, ordered by oid. The statement is one of the engine, so it
/// reads the stored table and not the built-in rows.
fn class_rows(conn: &Arc<Connection>) -> Vec<(i64, String, i64, String, i64)> {
    let rows = conn
        .prepare_engine_schema_statement(
            "SELECT oid, relname, relnamespace, relkind, relowner FROM pg_class ORDER BY oid",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    rows.into_iter()
        .map(|row| {
            let text = |value: &Value| match value {
                Value::Text(text) => text.as_str().to_string(),
                other => panic!("expected text, got {other:?}"),
            };
            (
                row[0].as_int().unwrap(),
                text(&row[1]),
                row[2].as_int().unwrap(),
                // The stored table keeps a "char" as its letter.
                text(&row[3]),
                // The bootstrap superuser has oid 10 and engine role 0.
                match row[4].as_int().unwrap() {
                    10 => 0,
                    oid => oid - 16384,
                },
            )
        })
        .collect()
}

fn class_row(conn: &Arc<Connection>, relname: &str) -> Option<(i64, String, i64, String, i64)> {
    class_rows(conn).into_iter().find(|row| row.1 == relname)
}

#[test]
fn postgres_async_open_initializes_the_postgres_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server-open.db");
    let db = open_like_server(path.to_str().unwrap());
    let pg = turso_pg::PgConnection::connect(&db).unwrap();
    pg.execute("CREATE TABLE a (id integer PRIMARY KEY, name text)")
        .unwrap();
    pg.execute("CREATE TABLE b (value text)").unwrap();
    assert_catalog_columns(&pg, "public");
    let rows = class_rows(pg.inner());
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows.iter().all(|row| row.0 >= 16384));
    assert_ne!(rows[0].0, rows[1].0);
}

/// Byte 4 of the MVCC logical log header is its format version. Version 2
/// (LML2) logs cannot hold portable logical-change frames, so a PostgreSQL
/// log that starts as LML2 must later rewrite its header in place. A copy of
/// the log built only from appended bytes never sees that rewrite.
#[test]
fn postgres_async_open_starts_the_logical_log_as_version_3() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server-open.db");
    let db = open_like_server(path.to_str().unwrap());
    let log_path = dir.path().join("server-open.db-log");
    let header = std::fs::read(&log_path).unwrap();
    assert_eq!(header[4], 3, "log header version after catalog init");
    drop(db);
}

#[cfg(feature = "io_memory_yield")]
#[test]
fn postgres_async_open_initializes_catalog_across_io_yields() {
    let db = open_like_server_with_io("yielded.db", Arc::new(turso_core::MemoryYieldIO::new()));
    let pg = turso_pg::PgConnection::connect(&db).unwrap();
    pg.execute("CREATE TABLE a (id integer PRIMARY KEY, name text)")
        .unwrap();
    pg.execute("CREATE TABLE b (value text)").unwrap();
    assert_catalog_columns(&pg, "public");
    assert_eq!(class_rows(pg.inner()).len(), 3);
}

#[cfg(feature = "io_memory_yield")]
#[test]
fn cancelled_catalog_initialization_can_be_reopened_at_every_io_boundary() {
    for cancel_after in 0..100 {
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::MemoryYieldIO::new());
        let path = "cancelled-catalog.db";
        let file = io
            .open_file(path, turso_core::OpenFlags::default(), true)
            .unwrap();
        let options = turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect))
            .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
                file,
            )))
            .db_opts(turso_core::DatabaseOpts::new().with_mvcc(true));
        drop(turso_core::Database::open(io.clone(), path, options.clone()).unwrap());
        let mut state = turso_pg::OpenDatabaseState::default();
        let mut yields = 0;
        let completed = loop {
            match turso_pg::open_database_async(
                &mut state,
                io.clone(),
                path,
                &options,
                turso_core::ConnectOpts::new(SessionRole::Superuser),
            )
            .unwrap()
            {
                turso_core::IOResult::Done(_) => break true,
                turso_core::IOResult::IO(completions) => {
                    completions.wait(io.as_ref()).unwrap();
                    if yields == cancel_after {
                        break false;
                    }
                    yields += 1;
                }
            }
        };
        drop(state);
        let db = open_like_server_with_io(path, io);
        let pg = turso_pg::PgConnection::connect(&db).unwrap();
        assert!(
            class_rows(pg.inner()).is_empty(),
            "cancel_after={cancel_after}"
        );
        pg.execute("CREATE TABLE t (x integer)").unwrap();
        assert_eq!(class_row(pg.inner(), "t").unwrap().0, 16384);
        if completed {
            return;
        }
    }
    panic!("opening exceeded the cancellation test's I/O bound");
}

fn assert_catalog_columns(pg: &turso_pg::PgConnection, namespace: &str) {
    let rows = pg
        .query(format!(
            "SELECT c.relname, a.attnum, a.attname
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
        WHERE n.nspname='{namespace}' AND c.relname IN ('a', 'b') AND a.attnum > 0
        ORDER BY c.relname, a.attnum"
        ))
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                Value::from_text("a"),
                Value::from_i64(1),
                Value::from_text("id")
            ],
            vec![
                Value::from_text("a"),
                Value::from_i64(2),
                Value::from_text("name")
            ],
            vec![
                Value::from_text("b"),
                Value::from_i64(1),
                Value::from_text("value")
            ],
        ]
    );
}

fn open_like_server(path: &str) -> Arc<turso_core::Database> {
    open_like_server_with_io(path, Arc::new(turso_core::PlatformIO::new().unwrap()))
}

fn open_like_server_with_io(path: &str, io: Arc<dyn turso_core::IO>) -> Arc<turso_core::Database> {
    let file = io
        .open_file(path, turso_core::OpenFlags::default(), true)
        .unwrap();
    let options = turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect))
        .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
            file,
        )))
        .db_opts(turso_core::DatabaseOpts::new().with_mvcc(true));
    let mut state = turso_pg::OpenDatabaseState::default();
    loop {
        match turso_pg::open_database_async(
            &mut state,
            io.clone(),
            path,
            &options,
            turso_core::ConnectOpts::new(SessionRole::Superuser),
        )
        .unwrap()
        {
            turso_core::IOResult::Done(db) => return db,
            turso_core::IOResult::IO(completions) => completions.wait(io.as_ref()).unwrap(),
        }
    }
}

#[test]
fn a_new_database_has_the_classes_table_and_ddl_maintains_it() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();

    assert_eq!(class_rows(&conn), vec![]);

    pg.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        .unwrap();
    let rows = class_rows(&conn);
    // The table, the index of its primary key, and the index of its UNIQUE
    // constraint, named as PostgreSQL names them. The table takes three oids, as in
    // PostgreSQL: its own, its array type's and its row type's.
    assert_eq!(rows.len(), 3, "{rows:?}");
    let (t_oid, _, t_namespace, t_kind, t_owner) = class_row(&conn, "t").unwrap();
    assert_eq!(t_oid, 16384);
    assert_eq!(t_namespace, 2200, "public is namespace 2200");
    assert_eq!(t_kind, "r");
    assert_eq!(t_owner, 0, "owned by the bootstrap superuser");
    // The NOT NULL constraint of id takes the oid after the table and its
    // types. The constraint of each index takes the oid after the index.
    assert_eq!(class_row(&conn, "t_pkey").unwrap().0, 16388);
    assert_eq!(class_row(&conn, "t_name_key").unwrap().0, 16390);

    pg.execute("CREATE INDEX t_name ON t (name)").unwrap();
    assert_eq!(
        class_row(&conn, "t_name").unwrap(),
        (16392, "t_name".to_string(), 2200, "i".to_string(), 0)
    );

    pg.execute("CREATE SEQUENCE s").unwrap();
    let (_, _, _, s_kind, _) = class_row(&conn, "s").unwrap();
    assert_eq!(s_kind, "S");

    pg.execute("DROP SEQUENCE s").unwrap();
    assert_eq!(class_row(&conn, "s"), None);
    pg.execute("DROP INDEX t_name").unwrap();
    assert_eq!(class_row(&conn, "t_name"), None);
    pg.execute("DROP TABLE t").unwrap();
    assert_eq!(
        class_rows(&conn),
        vec![],
        "indexes are dropped with their table"
    );
}

#[turso_macros::test(mvcc)]
fn the_index_of_a_constraint_is_named_after_the_constraint(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE TABLE t (a TEXT PRIMARY KEY, b INT, c INT, UNIQUE (b, c), UNIQUE (c))")
        .unwrap();
    pg.execute("CREATE TABLE named (id INTEGER CONSTRAINT my_key PRIMARY KEY)")
        .unwrap();

    let names: Vec<String> = class_rows(&conn).into_iter().map(|row| row.1).collect();
    assert!(names.contains(&"t_pkey".to_string()), "{names:?}");
    assert!(names.contains(&"t_b_c_key".to_string()), "{names:?}");
    assert!(names.contains(&"t_c_key".to_string()), "{names:?}");
    assert!(names.contains(&"my_key".to_string()), "{names:?}");
    assert!(names
        .iter()
        .all(|name| !name.starts_with("sqlite_autoindex")));
}

#[turso_macros::test(mvcc)]
fn a_table_with_an_integer_primary_key_has_a_row_for_the_index_of_its_key(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INT)")
        .unwrap();
    let (table_oid, ..) = class_row(&conn, "t").unwrap();
    let (index_oid, _, _, kind, _) = class_row(&conn, "t_pkey").unwrap();
    assert_eq!(kind, "i");
    assert!(index_oid > table_oid);

    pg.execute("ALTER TABLE t RENAME TO u").unwrap();
    assert!(
        class_row(&conn, "t_pkey").is_some(),
        "{:?}",
        class_rows(&conn)
    );

    pg.execute("DROP TABLE u").unwrap();
    assert_eq!(class_rows(&conn), vec![]);
}

#[turso_macros::test(mvcc)]
fn a_constraint_index_takes_the_next_free_name_when_its_name_is_used(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE TABLE t_pkey (x INT)").unwrap();
    pg.execute("CREATE INDEX t_pkey1 ON t_pkey (x)").unwrap();
    pg.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();

    assert!(
        class_row(&conn, "t_pkey2").is_some(),
        "{:?}",
        class_rows(&conn)
    );
    assert!(class_row(&conn, "t_pkey").unwrap().3 == "r");
}

#[test]
fn oids_are_never_reused_even_across_a_reopen() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();

    pg.execute("CREATE TABLE a (x INTEGER)").unwrap();
    pg.execute("CREATE TABLE b (x INTEGER)").unwrap();
    let (a_oid, ..) = class_row(&conn, "a").unwrap();
    let (b_oid, ..) = class_row(&conn, "b").unwrap();
    assert_eq!((a_oid, b_oid), (16384, 16387));

    // Drop the relation with the highest oid, so only the stored watermark
    // remembers it was used.
    pg.execute("DROP TABLE b").unwrap();
    pg.execute("CREATE TABLE c (x INTEGER)").unwrap();
    let (c_oid, ..) = class_row(&conn, "c").unwrap();
    assert_eq!(c_oid, 16390, "the dropped table's oid is not reused");

    drop(pg);
    drop(conn);
    let db = db.reopen();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("DROP TABLE c").unwrap();
    pg.execute("CREATE TABLE d (x INTEGER)").unwrap();
    let (d_oid, ..) = class_row(&conn, "d").unwrap();
    assert_eq!(d_oid, 16393, "oids survive a reopen");
}

/// The rows of the stored table of `pg_attribute` of the user relations,
/// each as `relation.number name type oid acl`.
fn stored_attributes(conn: &Arc<Connection>) -> Vec<String> {
    conn.prepare_engine_schema_statement(
        "SELECT c.relname, a.attnum, a.attname, a.atttypid, a.attacl \
         FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid ORDER BY 1, 2",
    )
    .unwrap()
    .run_collect_rows()
    .unwrap()
    .iter()
    .map(|row| format!("{}.{} {} {} {}", row[0], row[1], row[2], row[3], row[4]))
    .collect()
}

/// The stored table has a row for each column of each user relation and
/// no row of a built-in relation, and the rows survive a reopen.
#[test]
fn pg_attribute_stores_the_rows_of_the_user_relations_across_a_reopen() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();

    pg.execute("CREATE ROLE reader").unwrap();
    pg.execute("CREATE TABLE t (id int PRIMARY KEY, name text, n bigint)")
        .unwrap();
    pg.execute("CREATE INDEX t_name ON t (name)").unwrap();
    pg.execute("GRANT SELECT (name) ON t TO reader").unwrap();
    let rows = [
        "t.1 id 23 ",
        "t.2 name 25 {reader=r/postgres}",
        "t.3 n 20 ",
        "t_name.1 name 25 ",
        "t_pkey.1 id 23 ",
    ];
    assert_eq!(stored_attributes(&conn), rows);

    drop(pg);
    drop(conn);
    let db = db.reopen();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    assert_eq!(stored_attributes(&conn), rows);

    // The privilege on the column is in force after the reopen.
    pg.execute("SET ROLE reader").unwrap();
    pg.execute("SELECT name FROM t").unwrap();
    let error = pg.execute("SELECT n FROM t").unwrap_err();
    assert_eq!(error.sqlstate, "42501", "{error}");
    pg.execute("RESET ROLE").unwrap();

    pg.execute("ALTER TABLE t RENAME COLUMN name TO title")
        .unwrap();
    pg.execute("ALTER TABLE t DROP COLUMN n").unwrap();
    pg.execute("DROP INDEX t_name").unwrap();
    assert_eq!(
        stored_attributes(&conn),
        [
            "t.1 id 23 ",
            "t.2 title 25 {reader=r/postgres}",
            // The row of the dropped column stays.
            "t.3 ........pg.dropped.3........ 0 ",
            "t_pkey.1 id 23 "
        ]
    );
    pg.execute("DROP TABLE t").unwrap();
    assert!(stored_attributes(&conn).is_empty());
}

#[test]
fn a_rename_keeps_the_oid_and_owner() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();

    pg.execute("CREATE TABLE t (id TEXT PRIMARY KEY)").unwrap();
    let (t_oid, ..) = class_row(&conn, "t").unwrap();
    let autoindex_before = class_rows(&conn)
        .into_iter()
        .find(|row| row.3 == "i")
        .unwrap();

    pg.execute("ALTER TABLE t RENAME TO u").unwrap();

    assert_eq!(class_row(&conn, "t"), None);
    let (u_oid, ..) = class_row(&conn, "u").unwrap();
    assert_eq!(u_oid, t_oid);
    // PostgreSQL keeps the name of the index of a constraint when its table
    // is renamed, and the index keeps working under the schema's new name.
    let autoindex_after = class_rows(&conn)
        .into_iter()
        .find(|row| row.3 == "i")
        .unwrap();
    assert_eq!(autoindex_after, autoindex_before);
    pg.execute("INSERT INTO u VALUES ('a')").unwrap();
    pg.execute("DROP TABLE u").unwrap();
    assert_eq!(class_rows(&conn), vec![]);
}

#[test]
fn opening_the_same_file_twice_does_not_create_the_table_twice_or_change_rows() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    let conn = db.connect_limbo();
    let rows_before = class_rows(&conn);
    drop(pg);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_limbo();
    assert_eq!(class_rows(&conn), rows_before);
}

#[test]
fn owner_to_stores_the_owner_and_lets_the_owner_drop_and_alter() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE ROLE alice").unwrap();
    pg.execute("CREATE ROLE bob").unwrap();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();

    pg.execute("ALTER TABLE t OWNER TO alice").unwrap();
    let (_, _, _, _, owner) = class_row(&conn, "t").unwrap();
    let alice_id = owner;
    assert!(alice_id > 0, "alice's stored role id");

    // bob may not drop or alter alice's table.
    pg.execute("SET ROLE bob").unwrap();
    let error = pg.execute("DROP TABLE t").unwrap_err().to_string();
    assert!(error.contains("must be owner of table t"), "{error}");
    let error = pg
        .execute("ALTER TABLE t RENAME TO u")
        .unwrap_err()
        .to_string();
    assert!(error.contains("must be owner of table t"), "{error}");
    // Nor may bob, or even alice, transfer ownership: that stays with
    // superusers for now.
    let error = pg
        .execute("ALTER TABLE t OWNER TO bob")
        .unwrap_err()
        .to_string();
    assert!(error.contains("must be owner of table t"), "{error}");

    // alice owns the table, so she may drop it. Renaming also needs CREATE
    // on the schema, which only a superuser has until GRANT exists.
    pg.execute("SET ROLE postgres").unwrap();
    pg.execute("SET ROLE alice").unwrap();
    let error = pg
        .execute("ALTER TABLE t RENAME TO u")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("permission denied for schema public"),
        "{error}"
    );
    pg.execute("SET ROLE postgres").unwrap();
    pg.execute("ALTER TABLE t RENAME TO u").unwrap();
    let (_, _, _, _, owner) = class_row(&conn, "u").unwrap();
    assert_eq!(owner, alice_id, "rename keeps the owner");
    pg.execute("SET ROLE alice").unwrap();
    pg.execute("DROP TABLE u").unwrap();
    assert_eq!(class_row(&conn, "u"), None);
}

#[test]
fn owner_to_resolves_role_keywords_and_reports_missing_names() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    pg.execute("CREATE SEQUENCE s").unwrap();
    pg.execute("CREATE INDEX t_x ON t (x)").unwrap();
    pg.execute("CREATE ROLE alice").unwrap();

    pg.execute("ALTER TABLE t OWNER TO CURRENT_ROLE").unwrap();
    assert_eq!(class_row(&conn, "t").unwrap().4, 0);
    pg.execute("ALTER TABLE t OWNER TO SESSION_USER").unwrap();
    assert_eq!(class_row(&conn, "t").unwrap().4, 0);
    pg.execute("ALTER SEQUENCE s OWNER TO alice").unwrap();
    let alice_id = class_row(&conn, "s").unwrap().4;
    assert!(alice_id > 0);
    // An index is owned by its table: ALTER INDEX changes nothing, and
    // ALTER TABLE moves the index with the table.
    pg.execute("ALTER INDEX t_x OWNER TO alice").unwrap();
    assert_eq!(class_row(&conn, "t_x").unwrap().4, 0);
    pg.execute("ALTER TABLE t OWNER TO alice").unwrap();
    assert_eq!(class_row(&conn, "t").unwrap().4, alice_id);
    assert_eq!(class_row(&conn, "t_x").unwrap().4, alice_id);
    pg.execute("ALTER TABLE t OWNER TO postgres").unwrap();
    assert_eq!(class_row(&conn, "t").unwrap().4, 0);
    assert_eq!(class_row(&conn, "t_x").unwrap().4, 0);

    let error = pg
        .execute("ALTER TABLE t OWNER TO nobody")
        .unwrap_err()
        .to_string();
    assert!(error.contains("role \"nobody\" does not exist"), "{error}");
    let error = pg
        .execute("ALTER TABLE missing OWNER TO alice")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("relation \"missing\" does not exist"),
        "{error}"
    );
    pg.execute("ALTER TABLE IF EXISTS missing OWNER TO alice")
        .unwrap();
}

/// Opens `path` with the PostgreSQL dialect directly, skipping the
/// frontend's catalog creation, the way files written before the catalog
/// existed were made.
fn open_without_catalog(path: &str) -> Arc<turso_core::Database> {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let file = io
        .open_file(path, turso_core::OpenFlags::default(), true)
        .unwrap();
    let db_file = Arc::new(turso_core::storage::database::DatabaseFile::new(file));
    turso_core::Database::open(
        io,
        path,
        turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect))
            .storage(db_file)
            .flags(turso_core::OpenFlags::default())
            .db_opts(turso_core::DatabaseOpts::new().with_mvcc(true)),
    )
    .unwrap()
}

#[test]
fn a_database_with_relations_but_no_catalog_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pre-catalog.db");
    let path = path.to_str().unwrap();
    {
        let db = open_without_catalog(path);
        let conn = db
            .connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.prepare("CREATE TABLE public.t (x int)")
            .unwrap()
            .run_ignore_rows()
            .unwrap();
    }

    for read_only in [false, true] {
        let mut flags = turso_core::OpenFlags::default();
        if read_only {
            flags |= turso_core::OpenFlags::ReadOnly;
        }
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let error =
            turso_pg::open_database_with_io(io, path, flags, turso_core::DatabaseOpts::new())
                .unwrap_err()
                .to_string();
        assert!(
            error.contains("has relations but no relation catalog"),
            "read_only={read_only}: {error}"
        );
    }
}

#[test]
fn a_rolled_back_create_leaves_no_class_row_behind() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();

    pg.execute("BEGIN").unwrap();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    pg.execute("ROLLBACK").unwrap();
    assert_eq!(class_rows(&conn), vec![]);

    // pg_class and sqlite_schema agree, so the same name works.
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    let (_, _, _, kind, _) = class_row(&conn, "t").unwrap();
    assert_eq!(kind, "r");
}

#[test]
fn capture_data_changes_is_refused_under_the_postgres_dialect() {
    // CDC tables are created at run time, outside the DDL that maintains
    // the relation catalog, so they would be relations without class rows.
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let error = pg
        .pragma_update("unstable_capture_data_changes_conn", "'full'")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("capture_data_changes is not supported"),
        "{error}"
    );
}

#[test]
fn dropping_a_table_drops_the_sequences_it_owned() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    pg.execute("CREATE ROLE alice").unwrap();
    pg.execute("CREATE TABLE d (x serial)").unwrap();
    let error = pg
        .execute("ALTER SEQUENCE d_x_seq OWNER TO alice")
        .unwrap_err()
        .to_string();
    assert!(error.contains("cannot change owner of sequence"), "{error}");
    pg.execute("DROP TABLE d").unwrap();
    let error = pg
        .execute("ALTER SEQUENCE d_x_seq OWNER TO alice")
        .unwrap_err()
        .to_string();
    assert!(error.contains("does not exist"), "{error}");
}

/// The stored access control list of `relname`, as `pg_class.relacl` shows
/// it, read through `conn`.
fn relacl(conn: &turso_pg::Connection, relname: &str) -> Option<String> {
    // relacl is an aclitem[]: its text is what the output function writes.
    let rows = crate::common::query_output_texts(
        conn,
        &format!("SELECT relacl FROM pg_class WHERE relname = '{relname}'"),
    );
    assert_eq!(rows.len(), 1, "{relname} has one pg_class row: {rows:?}");
    rows[0][0].clone()
}

/// The stored access control list of `relname`, read from the stored
/// table of `pg_class`, where roles are names, as `relacl` shows them.
fn stored_relacl(conn: &Arc<Connection>, relname: &str) -> Option<String> {
    let rows = conn
        .prepare_engine_schema_statement(&format!(
            "SELECT relacl FROM pg_class WHERE relname = '{relname}'"
        ))
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1, "{relname} has one class row: {rows:?}");
    match &rows[0][0] {
        Value::Null => None,
        Value::Text(text) => Some(text.as_str().to_string()),
        other => panic!("relacl is text or NULL, got {other:?}"),
    }
}

/// The rows of `pg_depend` that say which column owns the sequence
/// `relname`, each as `table.column number deptype`.
fn sequence_owners(pg: &turso_pg::PgConnection, relname: &str) -> Vec<String> {
    let rows = pg
        .prepare(format!(
            "SELECT refobjid::regclass::text || '.' || a.attname || ' ' || refobjsubid || ' ' || deptype::text
             FROM pg_depend d
             JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
             WHERE d.classid = 'pg_class'::regclass AND d.objid = '{relname}'::regclass
               AND d.refclassid = 'pg_class'::regclass AND d.objsubid = 0"
        ))
        .unwrap()
        .run_collect_rows()
        .unwrap();
    rows.iter()
        .map(|row| match &row[0] {
            Value::Text(text) => text.as_str().to_string(),
            other => panic!("the owner is text, got {other:?}"),
        })
        .collect()
}

/// The stored values of the columns of `relname`'s class row that do not
/// change when the relation is granted, renamed or given an owner, joined by
/// commas.
fn stored_pg_class_columns(conn: &turso_pg::Connection, relname: &str) -> String {
    // reltype is not in the list: its value is an oid from the oid counter.
    let columns = "reloftype, relam, relfilenode, reltablespace, relpages, reltuples, \
         relallvisible, reltoastrelid, relhasindex, relisshared, relpersistence, relkind, \
         relnatts, relchecks, relhasrules, relhastriggers, relhassubclass, relforcerowsecurity, \
         relispopulated, relreplident, relispartition, relrewrite, relfrozenxid, relminmxid, \
         reloptions, relpartbound";
    let rows = crate::common::query_output_texts(
        conn,
        &format!("SELECT {columns} FROM pg_class WHERE relname = '{relname}'"),
    );
    assert_eq!(rows.len(), 1, "{relname} has one class row: {rows:?}");
    rows[0]
        .iter()
        .map(|value| value.as_deref().unwrap_or("NULL").to_string())
        .collect::<Vec<_>>()
        .join(",")
}

#[turso_macros::test(mvcc)]
fn every_new_class_row_has_all_the_columns_of_pg_class(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE t (id serial, x int)").unwrap();
    pg.execute("CREATE INDEX t_x ON t (x)").unwrap();

    let table = "0,2,0,0,0,-1,0,0,t,f,p,r,2,0,f,f,f,f,t,d,f,0,0,0,NULL,NULL";
    let index = "0,403,0,0,1,0,0,0,f,f,p,i,1,0,f,f,f,f,t,n,f,0,0,0,NULL,NULL";
    let sequence = "0,0,0,0,1,1,0,0,f,f,p,S,3,0,f,f,f,f,t,n,f,0,0,0,NULL,NULL";
    assert_eq!(stored_pg_class_columns(&pg, "t"), table);
    assert_eq!(stored_pg_class_columns(&pg, "t_x"), index);
    assert_eq!(stored_pg_class_columns(&pg, "t_id_seq"), sequence);
}

#[turso_macros::test(mvcc)]
fn rewriting_a_class_row_keeps_the_columns_it_does_not_change(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE ROLE reader").unwrap();
    pg.execute("CREATE TABLE t (id serial, x int)").unwrap();
    let before = stored_pg_class_columns(&pg, "t");

    pg.execute("GRANT SELECT ON t TO reader").unwrap();
    pg.execute("ALTER TABLE t OWNER TO reader").unwrap();
    pg.execute("ALTER TABLE t ENABLE ROW LEVEL SECURITY")
        .unwrap();
    pg.execute("CREATE POLICY p ON t USING (true)").unwrap();
    pg.execute("ALTER TABLE t RENAME TO u").unwrap();

    assert_eq!(stored_pg_class_columns(&pg, "u"), before);
}

#[turso_macros::test(mvcc)]
fn pg_depend_stores_the_column_that_owns_a_sequence(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE t (first int, id serial, other int)")
        .unwrap();
    assert_eq!(sequence_owners(&pg, "t_id_seq"), ["t.id 2 a"]);

    // The row has the number of the column, which a new name keeps.
    pg.execute("ALTER TABLE t RENAME COLUMN id TO ident")
        .unwrap();
    assert_eq!(sequence_owners(&pg, "t_id_seq"), ["t.ident 2 a"]);

    pg.execute("ALTER SEQUENCE t_id_seq OWNED BY t.other")
        .unwrap();
    assert_eq!(sequence_owners(&pg, "t_id_seq"), ["t.other 3 a"]);

    // The columns after a dropped column keep their numbers.
    pg.execute("ALTER TABLE t DROP COLUMN first").unwrap();
    assert_eq!(sequence_owners(&pg, "t_id_seq"), ["t.other 3 a"]);

    pg.execute("ALTER SEQUENCE t_id_seq OWNED BY NONE").unwrap();
    assert!(sequence_owners(&pg, "t_id_seq").is_empty());
    // The sequence now stays when its old owner goes.
    pg.execute("ALTER TABLE t DROP COLUMN other").unwrap();
    assert!(sequence_owners(&pg, "t_id_seq").is_empty());
}

#[turso_macros::test(mvcc)]
fn the_owner_of_a_sequence_is_the_same_after_a_reopen(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE t (first int, id serial, other int)")
        .unwrap();
    pg.execute("CREATE TABLE u (id int GENERATED ALWAYS AS IDENTITY, x int)")
        .unwrap();
    pg.execute("CREATE SEQUENCE free").unwrap();
    pg.execute("CREATE SEQUENCE given").unwrap();
    pg.execute("ALTER SEQUENCE given OWNED BY u.x").unwrap();
    pg.execute("ALTER TABLE t DROP COLUMN first").unwrap();
    let owners = |pg: &turso_pg::PgConnection| {
        ["t_id_seq", "u_id_seq", "free", "given"].map(|sequence| sequence_owners(pg, sequence))
    };
    let expected = [
        vec!["t.id 2 a".to_string()],
        vec!["u.id 1 i".to_string()],
        vec![],
        vec!["u.x 2 a".to_string()],
    ];
    assert_eq!(owners(&pg), expected);

    drop(pg);
    let db = db.reopen();
    let pg = db.connect_postgres();
    assert_eq!(owners(&pg), expected);
    // The schema state that the reopened database loaded has the owners:
    // a sequence goes with the column or the table that owns it.
    pg.execute("ALTER TABLE u DROP COLUMN x").unwrap();
    pg.execute("DROP TABLE t").unwrap();
    let sequences = pg
        .prepare("SELECT relname FROM pg_class WHERE relkind = 'S' ORDER BY relname")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        sequences,
        vec![
            vec![Value::build_text("free")],
            vec![Value::build_text("u_id_seq")],
        ]
    );
    // The table u and the sequences u_id_seq and free have the row of
    // their schema, the identity sequence the row of its owner, the NOT NULL
    // constraint of u.id the row of its column, and the row type of u and
    // its array type the rows of what they are a part of.
    let stored = db
        .connect_limbo()
        .prepare_engine_schema_statement("SELECT count(*) FROM pg_depend")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(stored, vec![vec![Value::from_i64(7)]]);
}

#[turso_macros::test(mvcc)]
fn grant_select_stores_the_list_in_the_file_and_it_survives_a_reopen(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE ROLE reader").unwrap();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    assert_eq!(stored_relacl(&conn, "t"), None);

    pg.execute("GRANT SELECT ON t TO reader").unwrap();
    let stored = "{postgres=arwdDxtm/postgres,reader=r/postgres}";
    let list = "{postgres=arwdDxtm/postgres,reader=r/postgres}";
    assert_eq!(stored_relacl(&conn, "t").as_deref(), Some(stored));
    assert_eq!(relacl(&pg, "t").as_deref(), Some(list));

    drop(pg);
    drop(conn);
    let db = db.reopen();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    assert_eq!(stored_relacl(&conn, "t").as_deref(), Some(stored));
    assert_eq!(relacl(&pg, "t").as_deref(), Some(list));
    // The reopened database keeps granting on the stored list.
    pg.execute("GRANT SELECT ON t TO PUBLIC").unwrap();
    assert_eq!(
        relacl(&pg, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres,reader=r/postgres,=r/postgres}")
    );
}

#[turso_macros::test(mvcc)]
fn a_grant_is_seen_by_another_connection(db: TempDatabase) {
    let granting = db.connect_postgres();
    let watching = db.connect_postgres();
    granting.execute("CREATE ROLE reader").unwrap();
    granting.execute("CREATE TABLE t (x INTEGER)").unwrap();
    assert_eq!(relacl(&watching, "t"), None);

    granting.execute("GRANT SELECT ON t TO reader").unwrap();
    assert_eq!(
        relacl(&watching, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres,reader=r/postgres}")
    );
}

#[turso_macros::test(mvcc)]
fn a_rolled_back_grant_leaves_the_list_as_it_was(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE ROLE reader").unwrap();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();

    pg.execute("BEGIN").unwrap();
    pg.execute("GRANT SELECT ON t TO reader").unwrap();
    assert_eq!(
        relacl(&pg, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres,reader=r/postgres}"),
        "the transaction sees its own grant"
    );
    pg.execute("ROLLBACK").unwrap();
    assert_eq!(stored_relacl(&conn, "t"), None);
    assert_eq!(
        relacl(&pg, "t"),
        None,
        "the in-memory catalog forgot it too"
    );
}

#[turso_macros::test(mvcc)]
fn a_revoke_is_stored_in_the_file_and_survives_a_reopen(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE ROLE reader").unwrap();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    pg.execute("GRANT SELECT, INSERT ON t TO reader").unwrap();

    pg.execute("REVOKE INSERT ON t FROM reader").unwrap();
    let stored = "{postgres=arwdDxtm/postgres,reader=r/postgres}";
    let list = "{postgres=arwdDxtm/postgres,reader=r/postgres}";
    assert_eq!(stored_relacl(&conn, "t").as_deref(), Some(stored));
    assert_eq!(relacl(&pg, "t").as_deref(), Some(list));

    drop(pg);
    drop(conn);
    let db = db.reopen();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    assert_eq!(stored_relacl(&conn, "t").as_deref(), Some(stored));
    assert_eq!(relacl(&pg, "t").as_deref(), Some(list));
    pg.execute("SET ROLE reader").unwrap();
    assert_eq!(
        pg.execute("INSERT INTO t VALUES (1)")
            .unwrap_err()
            .to_string(),
        "permission denied for table t"
    );
    pg.execute("SELECT x FROM t").unwrap();
    // The reopened database keeps revoking on the stored list.
    pg.execute("RESET ROLE").unwrap();
    pg.execute("REVOKE SELECT ON t FROM reader").unwrap();
    assert_eq!(
        relacl(&pg, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres}")
    );
}

#[turso_macros::test(mvcc)]
fn a_revoke_is_seen_by_another_connection(db: TempDatabase) {
    let revoking = db.connect_postgres();
    let watching = db.connect_postgres();
    revoking.execute("CREATE ROLE reader").unwrap();
    revoking.execute("CREATE TABLE t (x INTEGER)").unwrap();
    revoking.execute("GRANT SELECT ON t TO reader").unwrap();
    watching.execute("SET ROLE reader").unwrap();
    watching.execute("SELECT x FROM t").unwrap();

    revoking.execute("REVOKE SELECT ON t FROM reader").unwrap();

    assert_eq!(
        watching.execute("SELECT x FROM t").unwrap_err().to_string(),
        "permission denied for table t"
    );
    watching.execute("RESET ROLE").unwrap();
    assert_eq!(
        relacl(&watching, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres}")
    );
}

#[turso_macros::test(mvcc)]
fn a_statement_prepared_before_a_revoke_is_checked_against_the_new_list(db: TempDatabase) {
    let revoking = db.connect_postgres();
    let reading = db.connect_postgres();
    revoking.execute("CREATE ROLE reader").unwrap();
    revoking.execute("CREATE ROLE owner").unwrap();
    revoking.execute("CREATE TABLE t (x INTEGER)").unwrap();
    revoking.execute("ALTER TABLE t OWNER TO owner").unwrap();
    revoking.execute("GRANT SELECT ON t TO reader").unwrap();
    reading.execute("SET ROLE reader").unwrap();
    let mut select = reading.prepare("SELECT x FROM t").unwrap();
    select.run_ignore_rows().unwrap();
    // The owner revokes on the connection it prepared the statement on.
    revoking.execute("SET ROLE owner").unwrap();
    let mut select_as_owner = revoking.prepare("SELECT x FROM t").unwrap();
    select_as_owner.run_ignore_rows().unwrap();

    revoking
        .execute("REVOKE SELECT ON t FROM reader, owner")
        .unwrap();

    for mut stmt in [select, select_as_owner] {
        stmt.reset().unwrap();
        assert_eq!(
            stmt.run_ignore_rows().unwrap_err().to_string(),
            "permission denied for table t"
        );
    }
}

#[turso_macros::test(mvcc)]
fn a_rolled_back_revoke_leaves_the_list_as_it_was(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE ROLE reader").unwrap();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    pg.execute("GRANT SELECT ON t TO reader").unwrap();
    let stored = "{postgres=arwdDxtm/postgres,reader=r/postgres}";

    pg.execute("BEGIN").unwrap();
    pg.execute("REVOKE SELECT ON t FROM reader").unwrap();
    assert_eq!(
        relacl(&pg, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres}"),
        "the transaction sees its own revoke"
    );
    pg.execute("ROLLBACK").unwrap();
    assert_eq!(stored_relacl(&conn, "t").as_deref(), Some(stored));
    assert_eq!(
        relacl(&pg, "t").as_deref(),
        Some("{postgres=arwdDxtm/postgres,reader=r/postgres}"),
        "the in-memory catalog forgot it too"
    );
    pg.execute("SET ROLE reader").unwrap();
    pg.execute("SELECT x FROM t").unwrap();
}

#[test]
fn policies_take_oids_from_the_relation_oid_counter_and_keep_them_across_a_reopen() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE TABLE t (x INTEGER)").unwrap();
    pg.execute("CREATE POLICY first ON t USING (x = 1)")
        .unwrap();
    pg.execute("CREATE POLICY second ON t USING (x = 2)")
        .unwrap();
    pg.execute("CREATE TABLE u (x INTEGER)").unwrap();
    assert_eq!(
        stored_policy_oids(&conn, "t"),
        vec![("first".to_string(), 16387), ("second".to_string(), 16388)]
    );
    assert_eq!(class_row(&conn, "u").unwrap().0, 16389);

    // The dropped policy had the highest oid, which is not used again.
    pg.execute("DROP POLICY second ON t").unwrap();
    pg.execute("CREATE POLICY third ON t USING (x = 3)")
        .unwrap();
    assert_eq!(
        stored_policy_oids(&conn, "t"),
        vec![("first".to_string(), 16387), ("third".to_string(), 16392)]
    );

    drop(pg);
    drop(conn);
    let db = db.reopen();
    let pg = db.connect_postgres();
    let conn = db.connect_limbo();
    pg.execute("CREATE POLICY fourth ON t USING (x = 4)")
        .unwrap();
    assert_eq!(
        stored_policy_oids(&conn, "t"),
        vec![
            ("first".to_string(), 16387),
            ("third".to_string(), 16392),
            ("fourth".to_string(), 16393)
        ]
    );
}

/// The policies of `relname` as `(polname, oid)`, read from the stored
/// table of pg_policy.
fn stored_policy_oids(conn: &Arc<Connection>, relname: &str) -> Vec<(String, i64)> {
    conn.prepare_engine_schema_statement(&format!(
        "SELECT p.polname, p.oid FROM pg_policy p, pg_class c \
         WHERE c.oid = p.polrelid AND c.relname = '{relname}' ORDER BY p.oid"
    ))
    .unwrap()
    .run_collect_rows()
    .unwrap()
    .into_iter()
    .map(|row| (row[0].to_string(), row[1].as_int().unwrap()))
    .collect()
}

/// A table without a pg_class row is internal to core. Users get 42P01 for it.
#[test]
fn a_table_without_a_class_row_is_not_a_relation_of_users() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.inner()
        .prepare_engine_schema_statement("CREATE TABLE engine_state (x INTEGER)")
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    conn.execute("CREATE ROLE alice").unwrap();
    let error = conn
        .execute("SELECT x FROM pg_catalog.engine_state")
        .unwrap_err();
    assert_eq!(error.sqlstate, "42P01", "{error}");

    conn.execute("SET ROLE alice").unwrap();
    let error = conn
        .execute("SELECT x FROM pg_catalog.engine_state")
        .unwrap_err();
    assert_eq!(error.sqlstate, "42P01", "{error}");
}

/// Reading the schema again scans `sqlite_schema`, which has no class row.
/// The scan is the engine's, so the role that is set does not limit it.
#[test]
fn schema_is_read_again_while_a_role_is_set() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE alice").unwrap();
    conn.execute("CREATE TABLE t (x int)").unwrap();
    conn.execute("GRANT SELECT ON t TO alice").unwrap();
    conn.execute("SET ROLE alice").unwrap();

    conn.inner().force_reparse_schema_without_publish().unwrap();

    conn.execute("SELECT x FROM t").unwrap();
}

#[turso_macros::test(mvcc)]
fn rename_cannot_take_a_constraint_index_name(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE source (id integer PRIMARY KEY, x integer UNIQUE)")
        .unwrap();
    let before = class_rows(pg.inner());
    for name in ["source_pkey", "source_x_key"] {
        let error = pg
            .execute(format!("ALTER TABLE source RENAME TO {name}"))
            .unwrap_err();
        assert_eq!(error.sqlstate, "42P07", "{error:?}");
        assert_eq!(class_rows(pg.inner()), before);
        pg.inner().force_reparse_schema_without_publish().unwrap();
    }
}

#[turso_macros::test(mvcc)]
fn an_explicit_primary_key_name_is_not_renamed_on_collision(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE t_pkey(x int)").unwrap();
    for sql in [
        "CREATE TABLE t(id int CONSTRAINT t_pkey PRIMARY KEY)",
        "CREATE TABLE t(id text, CONSTRAINT t_pkey PRIMARY KEY(id))",
    ] {
        let error = pg.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate, "42P07", "{error:?}");
        assert_eq!(class_rows(pg.inner()).len(), 1);
    }
    pg.execute("CREATE TABLE t(id int PRIMARY KEY)").unwrap();
    assert!(class_row(pg.inner(), "t_pkey1").is_some());
}

#[turso_macros::test(mvcc)]
fn constraint_names_cannot_collide_with_relations_in_the_same_statement(db: TempDatabase) {
    let pg = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (x int CONSTRAINT t PRIMARY KEY)",
        "CREATE TABLE t (x text CONSTRAINT t PRIMARY KEY)",
        "CREATE TABLE t (x int CONSTRAINT t UNIQUE)",
        "CREATE TABLE t (x int CONSTRAINT same UNIQUE, y int CONSTRAINT same UNIQUE)",
        "CREATE TABLE t (x int CONSTRAINT same PRIMARY KEY, y int CONSTRAINT same UNIQUE)",
    ] {
        let error = pg.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate, "42P07", "{sql}: {error:?}");
        assert!(class_rows(pg.inner()).is_empty(), "{sql}");
        pg.inner().force_reparse_schema_without_publish().unwrap();
    }
    pg.execute("CREATE TABLE t (x int PRIMARY KEY, y int UNIQUE)")
        .unwrap();
    assert_eq!(class_rows(pg.inner()).len(), 3);
}

#[turso_macros::test(mvcc)]
fn generated_constraint_index_names_fit_postgres_identifiers(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.inner().pragma_update("foreign_keys", "ON").unwrap();
    pg.execute("CREATE TABLE abcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcdefghij (x int PRIMARY KEY)")
        .unwrap();
    pg.execute(
        "CREATE TABLE abcdefghijabcdefghijabcdefghij (abcdefghijabcdefghijabcdefghij int UNIQUE)",
    )
    .unwrap();
    for name in [
        "abcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcdefgh_pkey",
        "abcdefghijabcdefghijabcdefghi_abcdefghijabcdefghijabcdefghi_key",
    ] {
        assert!(class_row(pg.inner(), name).is_some(), "missing {name}");
    }
    for (table, expected) in [
        ("a".repeat(60), format!("{}_pkey", "a".repeat(58))),
        (
            format!("{}b", "a".repeat(59)),
            format!("{}_pkey1", "a".repeat(57)),
        ),
        ("é".repeat(30), format!("{}_pkey", "é".repeat(29))),
        (
            format!("{}b", "é".repeat(29)),
            format!("{}_pkey1", "é".repeat(28)),
        ),
    ] {
        pg.execute(format!("CREATE TABLE \"{table}\" (x text PRIMARY KEY)"))
            .unwrap();
        assert!(
            class_row(pg.inner(), &expected).is_some(),
            "missing {expected}"
        );
        assert!(expected.len() <= 63);
    }
    pg.execute(format!(
        "CREATE TABLE refs (a text REFERENCES \"{}\"(x), b text REFERENCES \"{}\"(x))",
        "a".repeat(60),
        "é".repeat(30)
    ))
    .unwrap();
    pg.inner().force_reparse_schema_without_publish().unwrap();
    let error = pg
        .execute("INSERT INTO refs VALUES ('missing', 'missing')")
        .unwrap_err();
    assert_eq!(error.sqlstate, "23503");
}

#[turso_macros::test(mvcc)]
fn quoted_relation_names_survive_catalog_updates(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE \"MiXeD\" (id int PRIMARY KEY, x text, \"CoDe\" text UNIQUE)")
        .unwrap();
    pg.execute("CREATE INDEX \"IxX\" ON \"MiXeD\"(x)").unwrap();
    let oid = class_row(pg.inner(), "MiXeD").unwrap().0;
    for name in ["MiXeD_pkey", "MiXeD_CoDe_key", "IxX"] {
        assert!(class_row(pg.inner(), name).is_some(), "missing {name}");
    }
    pg.execute("ALTER TABLE \"MiXeD\" RENAME TO \"NewName\"")
        .unwrap();
    assert_eq!(class_row(pg.inner(), "NewName").unwrap().0, oid);
    pg.inner().force_reparse_schema_without_publish().unwrap();
    assert_eq!(class_row(pg.inner(), "NewName").unwrap().0, oid);
}

#[turso_macros::test(mvcc)]
fn ddl_updates_stored_class_columns(db: TempDatabase) {
    let pg = db.connect_postgres();
    let conn = pg.inner();
    pg.execute("CREATE TABLE counts (id int PRIMARY KEY, x int CHECK (x > 0))")
        .unwrap();
    let read = || {
        conn.prepare_engine_schema_statement(
            "SELECT relnatts, relhasindex, relchecks FROM pg_class WHERE relname = 'counts'",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap()
    };
    assert_eq!(
        read(),
        vec![vec![
            Value::from_i64(2),
            Value::from_i64(1),
            Value::from_i64(1)
        ]]
    );
    pg.execute("ALTER TABLE counts ADD COLUMN y int").unwrap();
    assert_eq!(
        read(),
        vec![vec![
            Value::from_i64(3),
            Value::from_i64(1),
            Value::from_i64(1)
        ]]
    );
    pg.execute("ALTER TABLE counts DROP COLUMN y").unwrap();
    // The dropped column still counts.
    assert_eq!(
        read(),
        vec![vec![
            Value::from_i64(3),
            Value::from_i64(1),
            Value::from_i64(1)
        ]]
    );
    pg.execute("CREATE TABLE no_index (a int)").unwrap();
    pg.execute("CREATE INDEX ix ON no_index (a)").unwrap();
    pg.execute("DROP INDEX ix").unwrap();
    // DROP INDEX does not clear relhasindex in PostgreSQL. VACUUM does.
    let rows = conn
        .prepare_engine_schema_statement(
            "SELECT relhasindex FROM pg_class WHERE relname='no_index'",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1)]]);
}

#[turso_macros::test(mvcc)]
fn catalog_class_rows_match_the_exposed_attributes(db: TempDatabase) {
    let pg = db.connect_postgres();
    let rows = pg
        .prepare("SELECT oid, relnamespace FROM pg_class WHERE relname='pg_class'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1259), Value::from_i64(11)]]);
    // A built-in row has the relnatts of PostgreSQL, and each relation of
    // pg_class has that number of columns in pg_attribute.
    let rows = pg
        .prepare(
            "SELECT c.relname FROM pg_class c LEFT JOIN pg_attribute a \
             ON a.attrelid = c.oid AND a.attnum > 0 WHERE c.oid < 16384 \
             GROUP BY c.oid, c.relname, c.relnatts HAVING c.relnatts <> count(a.attnum) \
             ORDER BY c.relname",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert!(rows.is_empty(), "{rows:?}");
}

#[turso_macros::test(mvcc)]
fn pg_class_scans_the_stored_rows(db: TempDatabase) {
    let pg = db.connect_postgres();
    let rows = pg
        .prepare("SELECT oid, relnamespace FROM pg_class WHERE relname='pg_class'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1259), Value::from_i64(11)]]);
    pg.execute("CREATE TABLE visible (a int)").unwrap();
    pg.execute("BEGIN").unwrap();
    pg.execute("ALTER TABLE visible ADD COLUMN b text").unwrap();
    let read = || {
        pg.prepare("SELECT relnatts FROM pg_class WHERE relname='visible'")
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };
    assert_eq!(read(), vec![vec![Value::from_i64(2)]]);
    pg.execute("ROLLBACK").unwrap();
    assert_eq!(read(), vec![vec![Value::from_i64(1)]]);
}

#[turso_macros::test(mvcc)]
fn random_ddl_keeps_stored_classes_in_agreement_with_schema(db: TempDatabase) {
    use rand::{Rng, SeedableRng};
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(7919);
    let pg = db.connect_postgres();
    for step in 0..24 {
        pg.execute("BEGIN").unwrap();
        let primary = if rng.random_bool(0.5) {
            "PRIMARY KEY"
        } else {
            ""
        };
        pg.execute(format!(
            "CREATE TABLE t{step} (id int {primary}, x int UNIQUE CHECK (x > 0))"
        ))
        .unwrap();
        pg.execute(format!("CREATE SEQUENCE s{step}")).unwrap();
        pg.execute(format!("CREATE INDEX ix{step} ON t{step} (x)"))
            .unwrap();
        if rng.random_bool(0.5) {
            pg.execute(format!("DROP INDEX ix{step}")).unwrap();
        }
        pg.execute(format!("ALTER TABLE t{step} ADD COLUMN added text"))
            .unwrap();
        if rng.random_bool(0.5) {
            pg.execute(format!("ALTER TABLE t{step} DROP COLUMN added"))
                .unwrap();
        }
        pg.execute(format!("ALTER TABLE t{step} RENAME TO renamed{step}"))
            .unwrap();
        let mismatches = pg.prepare("SELECT c.relname FROM pg_class c LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 GROUP BY c.oid,c.relname,c.relnatts HAVING count(a.attnum)<>c.relnatts").unwrap().run_collect_rows().unwrap();
        assert!(mismatches.is_empty(), "step {step}: {mismatches:?}");
        pg.execute(if rng.random_bool(0.5) {
            "COMMIT"
        } else {
            "ROLLBACK"
        })
        .unwrap();
        // Reload checks both identities and derived counts against Schema.
        pg.inner().force_reparse_schema_without_publish().unwrap();
    }
}

#[test]
fn a_stored_class_without_a_relation_fails_schema_load() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE orphan (x int)").unwrap();
    pg.inner()
        .prepare_engine_schema_statement("DROP TABLE public.orphan")
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    let error = pg
        .inner()
        .force_reparse_schema_without_publish()
        .unwrap_err();
    assert!(
        matches!(error, turso_core::LimboError::Corrupt(_)),
        "{error}"
    );
}

#[turso_macros::test(mvcc)]
fn changing_table_owner_updates_every_stored_index(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE ROLE new_owner").unwrap();
    pg.execute("CREATE TABLE owned (id integer PRIMARY KEY, x integer UNIQUE)")
        .unwrap();
    pg.execute("CREATE INDEX owned_ix ON owned(x)").unwrap();
    pg.execute("ALTER TABLE owned OWNER TO new_owner").unwrap();
    let rows = class_rows(pg.inner());
    let owner = class_row(pg.inner(), "owned").unwrap().4;
    assert_ne!(owner, 0);
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|row| row.4 == owner), "{rows:?}");
    pg.inner().force_reparse_schema_without_publish().unwrap();
    assert_eq!(class_rows(pg.inner()), rows);
}

#[test]
fn a_missing_rowid_primary_key_class_fails_schema_load() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE t (id int PRIMARY KEY, x int UNIQUE)")
        .unwrap();
    pg.inner()
        .prepare_engine_schema_statement("DELETE FROM pg_class WHERE relname='t_pkey'")
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    let error = pg
        .inner()
        .force_reparse_schema_without_publish()
        .unwrap_err();
    assert!(
        matches!(error, turso_core::LimboError::Corrupt(_)),
        "{error}"
    );
}

#[turso_macros::test(mvcc)]
fn user_tables_with_catalog_names_have_attributes(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE public.pg_class (id int PRIMARY KEY, x text)")
        .unwrap();
    let rows = pg
        .prepare(
            "SELECT c.relname, c.relnatts, count(a.attnum) FROM pg_catalog.pg_class c \
         LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 \
         WHERE c.relnamespace=2200 GROUP BY c.oid,c.relname,c.relnatts ORDER BY c.relname",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                Value::build_text("pg_class"),
                Value::from_i64(2),
                Value::from_i64(2)
            ],
            vec![
                Value::build_text("pg_class_pkey"),
                Value::from_i64(1),
                Value::from_i64(1)
            ],
        ]
    );
}

#[turso_macros::test(mvcc)]
fn pg_class_is_a_read_only_stored_catalog(db: TempDatabase) {
    let pg = db.connect_postgres();
    assert!(pg
        .inner()
        .current_schema()
        .get_btree_table(turso_core::NamespaceId::ROOT, "pg_class")
        .is_some());
    assert_eq!(
        pg.prepare("SELECT * FROM pg_catalog.pg_class")
            .unwrap()
            .num_columns(),
        34
    );
    assert_eq!(
        pg.prepare("SELECT tableoid FROM pg_class WHERE oid=1259")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(1259)]]
    );
    for sql in [
        "DELETE FROM pg_class",
        "UPDATE pg_class SET relname='broken'",
        "DROP TABLE pg_catalog.pg_class",
        "ALTER TABLE pg_class ADD COLUMN broken int",
        "TRUNCATE pg_class",
    ] {
        assert!(pg.execute(sql).is_err(), "{sql} must fail");
    }
    pg.execute("CREATE ROLE catalog_reader").unwrap();
    pg.execute("SET ROLE catalog_reader").unwrap();
    assert_eq!(
        pg.prepare("SELECT relname FROM pg_catalog.pg_class WHERE oid=1259")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::build_text("pg_class")]]
    );
}

#[turso_macros::test(mvcc)]
fn stored_system_catalogs_reject_policy_and_owner_changes(db: TempDatabase) {
    let pg = db.connect_postgres();
    for table in ["pg_class", "pg_description"] {
        for sql in [
            format!("CREATE POLICY p ON {table} USING (true)"),
            format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            format!("ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"),
            format!("ALTER TABLE {table} OWNER TO CURRENT_USER"),
        ] {
            let error = pg.execute(&sql).unwrap_err();
            assert_eq!(error.sqlstate, "42501", "{sql}: {error:?}");
        }
        pg.execute(format!("DROP POLICY IF EXISTS p ON {table}"))
            .unwrap();
        pg.execute(format!("GRANT SELECT ON {table} TO PUBLIC"))
            .unwrap();
        for privilege in ["GRANT INSERT ON", "REVOKE SELECT ON"] {
            let sql = if privilege.starts_with("GRANT") {
                format!("{privilege} {table} TO PUBLIC")
            } else {
                format!("{privilege} {table} FROM PUBLIC")
            };
            let error = pg.execute(&sql).unwrap_err();
            assert_eq!(error.sqlstate, "0A000", "{sql}: {error:?}");
        }
    }
    pg.execute("CREATE TABLE public.pg_class (id int)").unwrap();
    pg.execute("CREATE POLICY p ON public.pg_class USING (true)")
        .unwrap();
    pg.execute("ALTER TABLE public.pg_class ENABLE ROW LEVEL SECURITY")
        .unwrap();
    pg.execute("DROP POLICY p ON public.pg_class").unwrap();
    pg.inner().force_reparse_schema_without_publish().unwrap();
}

#[turso_macros::test(mvcc)]
fn long_relation_names_survive_schema_reload(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.inner().pragma_update("foreign_keys", "ON").unwrap();
    for name in ["a".repeat(60), "é".repeat(30)] {
        pg.execute(format!("CREATE TABLE \"{name}\" (x text PRIMARY KEY)"))
            .unwrap();
        pg.execute(format!(
            "CREATE TABLE refs (x text REFERENCES \"{name}\"(x))"
        ))
        .unwrap();
        pg.inner().force_reparse_schema_without_publish().unwrap();
        let error = pg
            .execute("INSERT INTO refs VALUES ('missing')")
            .unwrap_err();
        assert_eq!(error.sqlstate, "23503");
        pg.execute(format!("INSERT INTO \"{name}\" VALUES ('present')"))
            .unwrap();
        pg.execute("INSERT INTO refs VALUES ('present')").unwrap();
        pg.execute("DROP TABLE refs").unwrap();
        pg.execute(format!("DROP TABLE \"{name}\"")).unwrap();
    }
}

#[turso_macros::test(mvcc)]
fn foreign_key_to_a_long_relation_name_works_with_a_regtype_default(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.inner().pragma_update("foreign_keys", "ON").unwrap();
    let name = "a".repeat(60);
    pg.execute(format!("CREATE TABLE \"{name}\" (x text PRIMARY KEY)"))
        .unwrap();
    pg.execute(format!(
        "CREATE TABLE refs (kind regtype DEFAULT 'text'::regtype, x text REFERENCES \"{name}\"(x))"
    ))
    .unwrap();
    let error = pg
        .execute("INSERT INTO refs (x) VALUES ('missing')")
        .unwrap_err();
    assert_eq!(error.sqlstate, "23503");
    pg.execute(format!("INSERT INTO \"{name}\" VALUES ('present')"))
        .unwrap();
    pg.execute("INSERT INTO refs (x) VALUES ('present')")
        .unwrap();
}

#[turso_macros::test(mvcc)]
fn quoted_relation_names_keep_engine_lookup(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE \"MiXeD\" (id int, x text)")
        .unwrap();
    pg.execute("CREATE INDEX \"IxX\" ON \"MiXeD\"(x)").unwrap();
    for name in ["MiXeD", "IxX"] {
        assert!(class_row(pg.inner(), name).is_some(), "missing {name}");
    }
    let oid = class_row(pg.inner(), "MiXeD").unwrap().0;
    pg.execute("ALTER TABLE \"MiXeD\" RENAME TO \"NewName\"")
        .unwrap();
    pg.inner().force_reparse_schema_without_publish().unwrap();
    assert_eq!(class_row(pg.inner(), "NewName").unwrap().0, oid);
    pg.execute("INSERT INTO \"NewName\" VALUES (1, 'x')")
        .unwrap();
    pg.execute("DROP TABLE \"NewName\"").unwrap();
    assert!(class_rows(pg.inner()).is_empty());
}

/// The stored table holds no built-in row. A statement of the frontend
/// reads the built-in rows of PostgreSQL from the binary, and sees the rows
/// of the relations that tursopg serves.
#[turso_macros::test(mvcc)]
fn pg_class_lists_the_builtin_relations_that_tursopg_serves(db: TempDatabase) {
    let pg = db.connect_postgres();
    assert_builtin_class_rows(&pg);
    drop(pg);
    let db = db.reopen();
    let pg = db.connect_postgres();
    assert_builtin_class_rows(&pg);
}

fn assert_builtin_class_rows(pg: &turso_pg::PgConnection) {
    let stored_builtins = pg
        .inner()
        .prepare_engine_schema_statement("SELECT count(*) FROM pg_class WHERE oid < 16384")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(stored_builtins, vec![vec![Value::from_i64(0)]]);
    let count = |filter: &str| {
        pg.prepare(format!(
            "SELECT count(*) FROM pg_class WHERE oid < 16384 AND {filter}"
        ))
        .unwrap()
        .run_collect_rows()
        .unwrap()[0][0]
            .as_int()
            .unwrap()
    };
    // pg_class lists the catalogs and system views that the frontend serves.
    let expected = [
        "pg_aggregate",
        "pg_am",
        "pg_amop",
        "pg_amproc",
        "pg_attrdef",
        "pg_attribute",
        "pg_auth_members",
        "pg_cast",
        "pg_class",
        "pg_collation",
        "pg_constraint",
        "pg_conversion",
        "pg_database",
        "pg_db_role_setting",
        "pg_default_acl",
        "pg_depend",
        "pg_description",
        "pg_enum",
        "pg_event_trigger",
        "pg_extension",
        "pg_foreign_data_wrapper",
        "pg_foreign_server",
        "pg_foreign_table",
        "pg_index",
        "pg_indexes",
        "pg_inherits",
        "pg_init_privs",
        "pg_language",
        "pg_largeobject",
        "pg_largeobject_metadata",
        "pg_namespace",
        "pg_opclass",
        "pg_operator",
        "pg_opfamily",
        "pg_parameter_acl",
        "pg_partitioned_table",
        "pg_policies",
        "pg_policy",
        "pg_proc",
        "pg_publication",
        "pg_publication_namespace",
        "pg_publication_rel",
        "pg_range",
        "pg_replication_origin",
        "pg_rewrite",
        "pg_roles",
        "pg_seclabel",
        "pg_sequence",
        "pg_sequences",
        "pg_settings",
        "pg_shdepend",
        "pg_shdescription",
        "pg_shseclabel",
        "pg_statistic",
        "pg_statistic_ext",
        "pg_statistic_ext_data",
        "pg_subscription",
        "pg_subscription_rel",
        "pg_tables",
        "pg_tablespace",
        "pg_transform",
        "pg_trigger",
        "pg_ts_config",
        "pg_ts_config_map",
        "pg_ts_dict",
        "pg_ts_parser",
        "pg_ts_template",
        "pg_type",
        "pg_user_mapping",
    ];
    assert_eq!(count("true"), expected.len() as i64);
    let rows = pg
        .prepare("SELECT relname FROM pg_class WHERE oid < 16384 ORDER BY relname")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let expected: Vec<_> = expected
        .into_iter()
        .map(|name| vec![Value::from_text(name)])
        .collect();
    assert_eq!(rows, expected);
    // Each relation that pg_class lists can be read.
    for row in &rows {
        let name = row[0].to_string();
        pg.prepare(format!("SELECT * FROM pg_catalog.{name} LIMIT 0"))
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .run_collect_rows()
            .unwrap_or_else(|error| panic!("{name}: {error}"));
    }
    // Each row is a relation that regclass finds.
    assert_eq!(count("oid::regclass::text = oid::text"), 0);
    assert_eq!(count("relname IN ('pg_type', 'pg_foreign_table')"), 2);
    // tursopg has no catalog index, no view of statistics and no toast table.
    assert_eq!(
        count("relname IN ('pg_am_oid_index', 'pg_stat_activity', 'pg_toast_1255')"),
        0
    );
    assert_eq!(count("relkind = 'i' OR relnamespace <> 11"), 0);
}

/// A relation that a user makes in pg_catalog or information_schema is in
/// the root namespace of the engine. Its row has the oid of pg_catalog.
#[turso_macros::test(mvcc)]
fn a_relation_in_a_catalog_schema_has_a_class_row(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE SEQUENCE information_schema.root_seq")
        .unwrap();
    pg.execute("CREATE TABLE pg_catalog.root_table (a int)")
        .unwrap();
    let read = || {
        pg.prepare(
            "SELECT relname, relnamespace FROM pg_class \
             WHERE relname IN ('root_seq', 'root_table') ORDER BY relname",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap()
    };
    let expected = vec![
        vec![Value::from_text("root_seq"), Value::from_i64(11)],
        vec![Value::from_text("root_table"), Value::from_i64(11)],
    ];
    assert_eq!(read(), expected);
    pg.inner().force_reparse_schema_without_publish().unwrap();
    assert_eq!(read(), expected);
}

#[turso_macros::test(mvcc)]
fn column_ddl_does_not_rewrite_relation_identity(db: TempDatabase) {
    let pg = db.connect_postgres();
    pg.execute("CREATE TABLE derived (x int CHECK (x > 0))")
        .unwrap();
    let stored = || {
        pg.inner()
            .prepare_engine_schema_statement(
                "SELECT oid, relname, relnamespace, relkind, relowner, relacl FROM pg_class \
                 WHERE relname = 'derived'",
            )
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };
    let before = stored();
    pg.execute("ALTER TABLE derived ADD COLUMN y int").unwrap();
    assert_eq!(
        stored(),
        before,
        "a column change keeps the identity of the relation"
    );
    let read = || {
        pg.prepare("SELECT relnatts, relchecks FROM pg_class WHERE relname = 'derived'")
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };
    assert_eq!(read(), vec![vec![Value::from_i64(2), Value::from_i64(1)]]);
    pg.inner().force_reparse_schema_without_publish().unwrap();
    assert_eq!(read(), vec![vec![Value::from_i64(2), Value::from_i64(1)]]);
}

fn oids_of(conn: &turso_pg::PgConnection, sql: &str) -> Vec<i64> {
    conn.inner()
        .prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect()
}

#[test]
fn enum_labels_get_distinct_oids_in_every_connection_in_the_order_they_were_made() {
    let db = TempDatabase::builder().build();
    let first = db.connect_postgres();
    let second = db.connect_postgres();

    first
        .execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    second.execute("CREATE TABLE one (id integer)").unwrap();
    second
        .execute("CREATE TYPE size AS ENUM ('s', 'm', 'l')")
        .unwrap();
    first
        .execute("ALTER TYPE mood ADD VALUE 'happy' BEFORE 'ok'")
        .unwrap();
    first.execute("CREATE TABLE two (id integer)").unwrap();

    let mood_oids = oids_of(
        &first,
        "SELECT oid FROM pg_enum WHERE enumtypid = 'mood'::regtype ORDER BY enumsortorder",
    );
    let size_oids = oids_of(
        &second,
        "SELECT oid FROM pg_enum WHERE enumtypid = 'size'::regtype ORDER BY enumsortorder",
    );
    let relation_oids = oids_of(
        &first,
        "SELECT oid FROM pg_class WHERE relname IN ('one', 'two')",
    );
    let (sad, happy, ok) = (mood_oids[0], mood_oids[1], mood_oids[2]);

    let mut labels: Vec<i64> = [mood_oids.clone(), size_oids.clone()].concat();
    labels.sort_unstable();
    labels.dedup();
    assert_eq!(labels.len(), 6, "{mood_oids:?} {size_oids:?}");
    assert!(labels.iter().all(|oid| *oid >= 16384));
    assert!(sad < ok && ok < size_oids[0], "{mood_oids:?} {size_oids:?}");
    assert!(size_oids[0] < size_oids[1] && size_oids[1] < size_oids[2]);
    assert!(size_oids[2] < happy, "a label added later gets a later oid");

    let mut relations = relation_oids.clone();
    relations.sort_unstable();
    relations.dedup();
    assert_eq!(relations.len(), 2, "{relation_oids:?}");
}

/// Two connections write enum index keys, and each reads them in label order. A label gets its
/// place between keys that the index has, and the other connection has a prepared statement and
/// a schema from before that.
#[turso_macros::test(mvcc)]
fn an_index_on_an_enum_column_orders_the_keys_of_each_connection(db: TempDatabase) {
    use super::cross_schema_foreign_keys::rows;
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    let run = |conn: &turso_pg::PgConnection, sql: &str| conn.execute(sql).unwrap();

    run(&first, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')");
    run(&second, "CREATE TABLE t (id int, m mood)");
    run(&second, "INSERT INTO t VALUES (1, 'happy'), (2, 'sad')");
    run(&first, "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'");
    run(&first, "CREATE INDEX t_m ON t (m)");
    run(&second, "INSERT INTO t VALUES (3, 'meh'), (4, 'ok')");
    run(&first, "INSERT INTO t VALUES (5, 'meh'), (6, 'happy')");
    let ids_by_mood = "SELECT id FROM t WHERE m > 'sad' ORDER BY m, id";
    let mut prepared = second.prepare(ids_by_mood).unwrap();
    assert_eq!(prepared.run_collect_rows().unwrap().len(), 5);
    prepared.reset().unwrap();
    run(&first, "ALTER TYPE mood ADD VALUE 'fine' AFTER 'ok'");
    run(&first, "INSERT INTO t VALUES (7, 'fine')");
    run(&first, "ALTER TYPE mood ADD VALUE 'joy'");
    run(&second, "INSERT INTO t VALUES (8, 'joy')");
    let ids: Vec<i64> = prepared
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|row| row[0].as_int().unwrap())
        .collect();
    assert_eq!(ids, [3, 5, 4, 7, 1, 6, 8]);
    for conn in [&first, &second] {
        assert_eq!(rows(conn, ids_by_mood), "3 ; 5 ; 4 ; 7 ; 1 ; 6 ; 8");
        assert_eq!(
            rows(conn, "SELECT id FROM t WHERE m = 'meh' ORDER BY id"),
            "3 ; 5"
        );
    }

    run(&first, "CREATE TYPE size AS ENUM ('s', 'm')");
    run(&second, "CREATE TABLE u (z size PRIMARY KEY)");
    run(&second, "INSERT INTO u VALUES ('m')");
    run(&first, "ALTER TYPE size ADD VALUE 'l'");
    run(&second, "INSERT INTO u VALUES ('l'), ('s')");
    let error = first.execute("INSERT INTO u VALUES ('l')").unwrap_err();
    assert_eq!(error.sqlstate, "23505", "{}", error.message);
    for conn in [&first, &second] {
        assert_eq!(
            rows(
                conn,
                "SELECT z::text AS label FROM u WHERE z >= 'm' ORDER BY z"
            ),
            "m ; l"
        );
    }
}

/// The second connection has a snapshot from before the label that gives all labels new sort
/// orders. It compares keys of that snapshot while the numbers are uncommitted, after the commit
/// and after a rollback.
#[turso_macros::test(mvcc)]
fn new_sort_orders_of_an_enum_keep_the_order_of_an_older_snapshot(db: TempDatabase) {
    use super::cross_schema_foreign_keys::rows;
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    let run = |conn: &turso_pg::PgConnection, sql: &str| conn.execute(sql).unwrap();
    let by_mood = "SELECT m::text AS label FROM t WHERE m > 'a' ORDER BY m";

    run(&first, "CREATE TYPE mood AS ENUM ('a', 'b')");
    run(&first, "CREATE TABLE t (m mood PRIMARY KEY)");
    for n in 1..=23 {
        run(
            &first,
            &format!("ALTER TYPE mood ADD VALUE 'x{n}' AFTER 'a'"),
        );
    }
    run(&first, "INSERT INTO t VALUES ('b'), ('x23'), ('a'), ('x1')");

    for end in ["ROLLBACK", "COMMIT"] {
        run(&second, "BEGIN");
        assert_eq!(rows(&second, by_mood), "x23 ; x1 ; b");
        run(&first, "BEGIN");
        run(&first, "ALTER TYPE mood ADD VALUE 'x24' AFTER 'a'");
        assert_eq!(rows(&first, by_mood), "x23 ; x1 ; b");
        assert_eq!(rows(&second, by_mood), "x23 ; x1 ; b");
        run(&first, end);
        assert_eq!(rows(&second, by_mood), "x23 ; x1 ; b");
        run(&second, "COMMIT");
    }
    run(&second, "INSERT INTO t VALUES ('x24'), ('x12')");
    for conn in [&first, &second] {
        assert_eq!(rows(conn, by_mood), "x24 ; x23 ; x12 ; x1 ; b");
    }
}

/// The statement was prepared, and its connection last ran a statement, before the label.
#[turso_macros::test(mvcc)]
fn a_bound_value_can_be_a_label_that_another_connection_added(db: TempDatabase) {
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    first
        .execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    first
        .execute("CREATE TABLE t (m mood PRIMARY KEY)")
        .unwrap();
    let mut insert = second.prepare("INSERT INTO t VALUES ($1)").unwrap();
    first
        .execute("ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'")
        .unwrap();

    insert
        .bind_at(1.try_into().unwrap(), Value::build_text("meh"))
        .unwrap();
    insert.run_ignore_rows().unwrap();
    assert_eq!(
        super::cross_schema_foreign_keys::rows(&second, "SELECT m::text FROM t WHERE m < 'ok'"),
        "meh"
    );
}

/// Another connection drops the type of a parameter after the statement was prepared. Each bind
/// fails with the error of PostgreSQL, also the second one, when the connection already has the
/// new schema.
#[turso_macros::test(mvcc)]
fn a_bound_value_of_a_type_that_another_connection_dropped_is_an_error(db: TempDatabase) {
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    first
        .execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    first.execute("CREATE TABLE t (m mood)").unwrap();
    let mut insert = second.prepare("INSERT INTO t VALUES ($1)").unwrap();
    first.execute("DROP TABLE t").unwrap();
    first.execute("DROP TYPE mood").unwrap();

    let parameter = std::num::NonZero::<usize>::MIN;
    for _ in 0..2 {
        let error = insert
            .bind_at(parameter, Value::build_text("sad"))
            .unwrap_err();
        assert_eq!(error.sqlstate, "XX000", "{}", error.message);
        assert!(
            error.message.starts_with("cache lookup failed for type "),
            "{}",
            error.message
        );
    }
    let error = insert.bind_binary_at(parameter, b"sad").unwrap_err();
    assert_eq!(error.sqlstate, "XX000", "{}", error.message);
}

/// No connection can use a label before the transaction that adds it commits. After that every
/// connection can.
#[turso_macros::test(mvcc)]
fn a_label_that_a_transaction_adds_is_used_by_each_connection_after_the_commit(db: TempDatabase) {
    use super::cross_schema_foreign_keys::rows;
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    let run = |conn: &turso_pg::PgConnection, sql: &str| conn.execute(sql).unwrap();
    let insert_meh = "INSERT INTO t VALUES ('meh')";
    let sqlstate = |conn: &turso_pg::PgConnection| conn.execute(insert_meh).unwrap_err().sqlstate;

    run(&first, "CREATE TYPE mood AS ENUM ('sad', 'ok')");
    run(&first, "CREATE TABLE t (m mood)");
    run(&first, "CREATE INDEX t_m ON t (m)");
    run(&first, "INSERT INTO t VALUES ('ok'), ('sad')");

    run(&first, "BEGIN");
    run(&first, "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'");
    assert_eq!(sqlstate(&second), "22P02");
    assert_eq!(sqlstate(&first), "55P04");
    run(&first, "ROLLBACK");
    assert_eq!(sqlstate(&first), "22P02");
    assert_eq!(sqlstate(&second), "22P02");

    run(&first, "BEGIN");
    run(&first, "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'");
    run(&first, "COMMIT");
    run(&second, "BEGIN");
    run(&second, insert_meh);
    run(&second, "COMMIT");
    run(&first, insert_meh);
    for conn in [&first, &second] {
        assert_eq!(
            rows(conn, "SELECT m::text AS label FROM t ORDER BY m"),
            "sad ; meh ; meh ; ok"
        );
    }
}

/// Another connection can use a new enum label as soon as it can see it, also when the
/// connection that added the label has not finished its COMMIT.
#[turso_macros::test(mvcc)]
fn a_label_can_be_used_while_its_transaction_finishes_the_commit(db: TempDatabase) {
    use super::cross_schema_foreign_keys::rows;
    use turso_core::mvcc::database::CommitYieldPoint;
    use turso_core::mvcc::yield_hooks::YieldPointMarker;
    use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
    use turso_core::StepResult;

    /// Pauses a commit after other connections can read what it wrote.
    #[derive(Debug, Default)]
    struct PauseBeforeEndOfCommit(std::sync::atomic::AtomicBool);

    impl YieldInjector for PauseBeforeEndOfCommit {
        fn should_yield(&self, _instance: u64, _key: u64, point: YieldPoint) -> bool {
            point == CommitYieldPoint::BeforeFinishCommittedTx.point()
                && !self.0.swap(true, std::sync::atomic::Ordering::Relaxed)
        }
    }

    let first = db.connect_postgres();
    let second = db.connect_postgres();
    first
        .execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    let labels = "SELECT enum_range(NULL::mood)::text";
    assert_eq!(rows(&second, labels), "{sad,ok}");

    let pause = Arc::new(PauseBeforeEndOfCommit::default());
    let mut add_label = first.prepare("ALTER TYPE mood ADD VALUE 'happy'").unwrap();
    first.inner().set_yield_injector(Some(pause.clone()));
    let mut labels_during_commit = None;
    loop {
        match add_label.step().unwrap() {
            StepResult::Done => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                let paused = pause.0.load(std::sync::atomic::Ordering::Relaxed);
                if paused && labels_during_commit.is_none() {
                    labels_during_commit = Some(rows(&second, labels));
                }
                db.io.step().unwrap();
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }
    first.inner().set_yield_injector(None);
    // Only a commit in MVCC mode has the pause.
    if first.inner().mvcc_enabled() {
        assert_eq!(labels_during_commit.as_deref(), Some("{sad,ok,happy}"));
    }
    assert_eq!(rows(&second, labels), "{sad,ok,happy}");
}

fn label_oid(conn: &turso_pg::PgConnection, label: &str) -> Option<i64> {
    oids_of(
        conn,
        &format!("SELECT oid FROM pg_enum WHERE enumlabel = '{label}'"),
    )
    .first()
    .copied()
}

#[test]
#[ignore = "FIXME(pg-oid-counter): a rollback sets the oid sequence back, so the next object \
            gets the oid of the rolled-back one; PostgreSQL's oid counter is not \
            transactional. A .sqltest cannot compare two oids of PostgreSQL, whose \
            counter is shared by the server. See emit_allocate_oid in postgres/frontend/oids.rs."]
fn an_oid_that_a_rolled_back_statement_took_is_not_given_again() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();

    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE TYPE rolled AS ENUM ('rolled_back')")
        .unwrap();
    let rolled_back = label_oid(&conn, "rolled_back").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(label_oid(&conn, "rolled_back"), None);

    conn.execute("CREATE TYPE kept AS ENUM ('kept')").unwrap();
    let kept = label_oid(&conn, "kept").unwrap();
    assert!(kept > rolled_back, "{kept} {rolled_back}");
}

#[test]
fn constraints_keep_their_rows_and_oids_across_a_reopen() {
    // GIVEN: tables with each kind of constraint, after the statements that
    // change the rows of pg_constraint.
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE p (id int PRIMARY KEY, u int UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE t (x int, a int REFERENCES p CHECK (a > 0), b int, CHECK (b > 0))")
        .unwrap();
    conn.execute("ALTER TABLE t ADD FOREIGN KEY (b) REFERENCES p (u) ON DELETE CASCADE")
        .unwrap();
    conn.execute("ALTER TABLE t DROP COLUMN x").unwrap();
    conn.execute("ALTER TABLE t RENAME TO t2").unwrap();
    let constraints = |conn: &turso_pg::PgConnection| {
        conn.inner()
            .prepare(
                "SELECT oid, conname, contype, conrelid, conindid, confrelid, conkey::text, \
                 confkey::text, pg_get_constraintdef(oid) FROM pg_constraint \
                 WHERE conrelid IN ('p'::regclass, 't2'::regclass) ORDER BY oid",
            )
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };
    let names = |rows: &[Vec<Value>]| -> Vec<String> {
        rows.iter().map(|row| row[1].to_string()).collect()
    };
    let before = constraints(&conn);
    assert_eq!(
        names(&before),
        [
            "p_id_not_null",
            "p_pkey",
            "p_u_key",
            "t_b_check",
            "t_a_check",
            "t_a_fkey",
            "t_b_fkey"
        ]
    );

    // WHEN: the database is opened again.
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();

    // THEN: each constraint has the row and the oid that it had.
    assert_eq!(constraints(&conn), before);

    // A statement after the reopen changes the rows that the load read, and
    // the engine reports a foreign key by the name of its row.
    conn.execute("ALTER TABLE t2 DROP COLUMN a").unwrap();
    assert_eq!(
        names(&constraints(&conn)),
        [
            "p_id_not_null",
            "p_pkey",
            "p_u_key",
            "t_b_check",
            "t_b_fkey"
        ]
    );
    conn.inner().set_foreign_keys_enabled(true);
    let error = conn.execute("INSERT INTO t2 VALUES (7)").unwrap_err();
    assert_eq!(error.constraint_name.as_deref(), Some("t_b_fkey"));
    conn.execute("CREATE TABLE later (id int PRIMARY KEY)")
        .unwrap();
    let later = oids_of(
        &conn,
        "SELECT oid FROM pg_constraint WHERE conrelid = 'later'::regclass AND contype = 'p'",
    );
    let highest = before.iter().map(|row| row[0].as_int().unwrap()).max();
    assert!(later[0] > highest.unwrap(), "{later:?} {highest:?}");
}

#[turso_macros::test(mvcc)]
fn relations_constraints_and_policies_take_their_oids_from_one_counter(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    conn.execute("CREATE POLICY p ON t USING (true)").unwrap();
    conn.execute("CREATE TABLE u (x int)").unwrap();

    let oids = oids_of(
        &conn,
        "SELECT oid FROM pg_class WHERE relname IN ('t', 't_pkey', 'u') \
         UNION ALL SELECT oid FROM pg_constraint WHERE conrelid = 't'::regclass \
         UNION ALL SELECT oid FROM pg_policy ORDER BY 1",
    );
    // t takes three oids: its own, its array type's and its row type's.
    assert_eq!(oids, [16384, 16387, 16388, 16389, 16390, 16391]);
    assert_eq!(
        oids_of(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname LIKE '%turso_internal_oids%'"
        ),
        [0]
    );
    assert!(conn
        .execute("SELECT nextval('__turso_internal_oids')")
        .is_err());
}

#[test]
fn drop_type_removes_the_rows_of_its_labels_and_the_name_can_be_used_again() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE mood AS ENUM ('a', 'b')").unwrap();
    conn.execute("CREATE TYPE other AS ENUM ('a', 'z')")
        .unwrap();
    assert_eq!(oids_of(&conn, "SELECT count(*) FROM pg_enum"), [4]);

    conn.execute("DROP TYPE mood").unwrap();
    assert_eq!(oids_of(&conn, "SELECT count(*) FROM pg_enum"), [2]);

    conn.execute("CREATE TYPE mood AS ENUM ('b', 'a')").unwrap();
    assert_eq!(
        oids_of(
            &conn,
            "SELECT count(*) FROM pg_enum WHERE enumtypid = 'mood'::regtype"
        ),
        [2]
    );
}

/// ALTER TYPE changes rows of `pg_enum` where they are: a label that is
/// added before another moves the later labels, and a label gets a new name.
/// Each label keeps its oid, and no row is lost or doubled.
#[turso_macros::test(mvcc)]
fn alter_type_changes_the_rows_of_pg_enum_and_keeps_their_oids(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    let sad = label_oid(&conn, "sad").unwrap();
    let ok = label_oid(&conn, "ok").unwrap();

    conn.execute("ALTER TYPE mood ADD VALUE 'meh' BEFORE 'sad'")
        .unwrap();
    conn.execute("ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'")
        .unwrap();

    let meh = label_oid(&conn, "meh").unwrap();
    assert_eq!(label_oid(&conn, "ok"), None);
    assert_eq!(label_oid(&conn, "fine"), Some(ok));
    assert_eq!(
        oids_of(
            &conn,
            "SELECT oid FROM pg_enum WHERE enumtypid = 'mood'::regtype ORDER BY enumsortorder"
        ),
        [meh, sad, ok]
    );
    assert_eq!(
        oids_of(
            &conn,
            "SELECT enumsortorder::int4 FROM pg_enum WHERE enumtypid = 'mood'::regtype \
             ORDER BY enumsortorder"
        ),
        // PostgreSQL 18.7: a label added BEFORE the first label gets that label's sort order - 1.
        [0, 1, 2]
    );
    assert_eq!(super::descriptions::integrity_check(&conn), ["ok"]);
}

#[test]
fn the_rows_of_pg_enum_and_their_oids_survive_a_reopen() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE mood AS ENUM ('a', 'b')").unwrap();
    conn.execute("ALTER TYPE mood ADD VALUE 'ab' AFTER 'a'")
        .unwrap();
    let before: Vec<i64> = ["a", "ab", "b"]
        .iter()
        .map(|label| label_oid(&conn, label).unwrap())
        .collect();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let after: Vec<i64> = ["a", "ab", "b"]
        .iter()
        .map(|label| label_oid(&conn, label).unwrap())
        .collect();
    assert_eq!(before, after);
    assert_eq!(
        oids_of(
            &conn,
            "SELECT oid FROM pg_enum WHERE enumtypid = 'mood'::regtype ORDER BY enumsortorder"
        ),
        [before[0], before[1], before[2]]
    );

    conn.execute("ALTER TYPE mood ADD VALUE 'c'").unwrap();
    assert!(label_oid(&conn, "c").unwrap() > *before.iter().max().unwrap());
}

#[test]
fn stored_type_rows_and_their_links_survive_reopen_and_rollback() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    let stored = |pg: &turso_pg::PgConnection| {
        pg.inner()
            .prepare_engine_schema_statement(
                "SELECT oid, typname, typelem, typarray, typbasetype FROM pg_type ORDER BY oid",
            )
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };
    pg.execute("CREATE TYPE mood AS ENUM ('ok')").unwrap();
    pg.execute("CREATE DOMAIN feeling AS mood").unwrap();
    let rows = stored(&pg);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][2], rows[1][0]);
    assert_eq!(rows[1][3], rows[0][0]);
    assert_eq!(rows[2][2], rows[3][0]);
    assert_eq!(rows[3][4], rows[1][0]);
    drop(pg);
    let db = db.reopen();
    let pg = db.connect_postgres();
    assert_eq!(stored(&pg), rows);
    pg.execute("BEGIN").unwrap();
    pg.execute("DROP DOMAIN feeling").unwrap();
    pg.execute("DROP TYPE mood").unwrap();
    assert!(stored(&pg).is_empty());
    pg.execute("ROLLBACK").unwrap();
    assert_eq!(stored(&pg), rows);
    pg.execute("ALTER TYPE mood ADD VALUE 'good'").unwrap();
    let labels = pg
        .query("SELECT enumtypid FROM pg_enum ORDER BY enumsortorder")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(labels, vec![vec![rows[1][0].clone()]; 2]);
}

#[test]
fn generated_array_column_keeps_its_element_and_dimensions_after_reopen() {
    let db = TempDatabase::builder().build();
    let pg = db.connect_postgres();
    pg.execute("CREATE SCHEMA later").unwrap();
    pg.execute("CREATE TYPE mood AS ENUM ('ok')").unwrap();
    pg.execute("CREATE TYPE later._mood AS ENUM ('bad')")
        .unwrap();
    pg.execute("SET search_path = public, later").unwrap();
    pg.execute("CREATE TABLE t (items _mood)").unwrap();
    drop(pg);
    let db = db.reopen();
    let pg = db.connect_postgres();
    pg.execute("INSERT INTO t VALUES ('{ok}')").unwrap();
    let rows = pg.query("SELECT atttypid = 'mood[]'::regtype::oid FROM pg_attribute WHERE attrelid = 't'::regclass AND attname = 'items'")
        .unwrap().unwrap().run_collect_rows().unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1)]]);
}

/// The names of the index rows of the schema table of the engine for the
/// tables of the schema `public`.
fn engine_index_names(conn: &turso_pg::Connection) -> Vec<String> {
    let mut rows = conn
        .inner()
        .prepare_internal("SELECT name FROM sqlite_schema WHERE type = 'index' ORDER BY name")
        .unwrap();
    let mut names = Vec::new();
    while let turso_core::StepResult::Row = rows.step().unwrap() {
        // Filtered here because a PostgreSQL internal statement has no GLOB.
        let name = rows.row().unwrap().get_value(0).to_string();
        if name.starts_with("__turso_ns2200_") {
            names.push(name);
        }
    }
    names
}

/// The engine names the index of a PRIMARY KEY or UNIQUE constraint after
/// the constraint, as `pg_class` does. So each constraint finds its own index
/// after a reopen, in any order of the constraints, and the index keeps its
/// name when its table is renamed.
#[turso_macros::test(mvcc)]
fn a_unique_before_the_primary_key_keeps_its_index(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (
            a text UNIQUE, b text PRIMARY KEY, c text, d text, e text, UNIQUE (c, d)
        )",
        "ALTER TABLE t ADD CONSTRAINT t_e_key UNIQUE (e)",
        "ALTER TABLE t RENAME TO u",
        "INSERT INTO u VALUES ('a1', 'b1', 'c1', 'd1', 'e1')",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let names = conn
        .query(
            "SELECT relname FROM pg_class
             WHERE relkind = 'i' AND oid >= 16384 ORDER BY relname",
        )
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let names: Vec<String> = names.iter().map(|row| row[0].to_string()).collect();
    assert_eq!(names, ["t_a_key", "t_c_d_key", "t_e_key", "t_pkey"]);
    assert_eq!(
        engine_index_names(&conn),
        [
            "__turso_ns2200_t_a_key",
            "__turso_ns2200_t_c_d_key",
            "__turso_ns2200_t_e_key",
            "__turso_ns2200_t_pkey"
        ]
    );
    // Each constraint finds the rows of its own index.
    for (row, constraint) in [
        ("('a1', 'b2', 'c2', 'd2', 'e2')", "t_a_key"),
        ("('a2', 'b1', 'c2', 'd2', 'e2')", "t_pkey"),
        ("('a2', 'b2', 'c1', 'd1', 'e2')", "t_c_d_key"),
        ("('a2', 'b2', 'c2', 'd2', 'e1')", "t_e_key"),
    ] {
        let error = conn
            .execute(format!("INSERT INTO u VALUES {row}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(constraint), "{row}: {error}");
    }
    conn.execute("INSERT INTO u VALUES ('a2', 'b2', 'c2', 'd2', 'e2')")
        .unwrap();
}

/// A constraint can have a name that SQLite gives the index of a constraint.
/// The engine made such a name for the index of the UNIQUE constraint, so
/// the database did not open again.
#[turso_macros::test(mvcc)]
fn a_constraint_named_as_an_index_of_sqlite_opens_again(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE x (
            a int CONSTRAINT sqlite_autoindex___turso_ns2200_x_1 PRIMARY KEY, b text UNIQUE
        )",
    )
    .unwrap();
    conn.execute("INSERT INTO x VALUES (1, 'b')").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    for (row, constraint) in [
        ("(1, 'c')", "sqlite_autoindex___turso_ns2200_x_1"),
        ("(2, 'b')", "x_b_key"),
    ] {
        let error = conn
            .execute(format!("INSERT INTO x VALUES {row}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(constraint), "{row}: {error}");
    }
}

/// A sequence can have a name that SQLite gives the index of a constraint.
/// The engine made that name for the index of the UNIQUE constraint of the
/// table, so CREATE TABLE found two relations with one name.
#[turso_macros::test(mvcc)]
fn a_sequence_named_as_an_index_of_sqlite_does_not_stop_a_table(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SEQUENCE sqlite_autoindex___turso_ns2200_x_1",
        "CREATE TABLE x (b text UNIQUE)",
        "INSERT INTO x VALUES ('b')",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let error = conn
        .execute("INSERT INTO x VALUES ('b')")
        .unwrap_err()
        .to_string();
    assert!(error.contains("x_b_key"), "{error}");
    let next = conn
        .query("SELECT nextval('sqlite_autoindex___turso_ns2200_x_1')")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(next, vec![vec![Value::from_i64(1)]]);
}

/// PostgreSQL makes the sequence of an identity column before the indexes of
/// its table. A default index name that is the name of that sequence gets a
/// number, where it made CREATE TABLE fail.
#[turso_macros::test(mvcc)]
fn a_default_key_name_differs_from_the_identity_sequence_of_the_statement(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE t (a int GENERATED ALWAYS AS IDENTITY (SEQUENCE NAME t_pkey) PRIMARY KEY, \
         c bigint GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME t_d_key), d text UNIQUE)",
    )
    .unwrap();
    assert_eq!(index_names(&conn), ["t_d_key1", "t_pkey1"]);
}

/// The index of a constraint has the name of the constraint, and the engine
/// keeps the names that start with `__turso_internal_` for its own indexes.
/// Such a constraint name made the statement panic.
#[turso_macros::test(mvcc)]
fn a_key_constraint_named_as_an_index_of_the_engine_is_refused(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE kept (a int, b text)").unwrap();
    for sql in [
        "CREATE TABLE t (a int CONSTRAINT __turso_internal_x UNIQUE)",
        "CREATE TABLE t (a text CONSTRAINT __turso_internal_x PRIMARY KEY)",
        "CREATE TABLE t (a int CONSTRAINT __turso_internal_x PRIMARY KEY)",
        "ALTER TABLE kept ADD CONSTRAINT __turso_internal_x UNIQUE (b)",
    ] {
        let error = conn.execute(sql).unwrap_err().to_string();
        assert!(
            error.contains("the name \"__turso_internal_x\" is not supported"),
            "{sql}: {error}"
        );
    }
    assert_eq!(index_names(&conn), Vec::<String>::new());
}

/// The names of the indexes of the user's tables in `pg_class`, in order.
fn index_names(conn: &turso_pg::Connection) -> Vec<String> {
    let rows = conn
        .query("SELECT relname FROM pg_class WHERE relkind = 'i' AND oid >= 16384 ORDER BY relname")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    rows.iter().map(|row| row[0].to_string()).collect()
}

/// UNIQUE constraints with the same columns share one index, as in
/// PostgreSQL. The index has the name that the statement gives to one of
/// them, so the default name stays free for another constraint.
#[turso_macros::test(mvcc)]
fn a_named_unique_names_the_index_of_an_equal_unnamed_unique(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE t (a text UNIQUE CONSTRAINT foo UNIQUE, b text CONSTRAINT t_a_key UNIQUE)",
    )
    .unwrap();
    conn.execute("INSERT INTO t VALUES ('x', 'y')").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(index_names(&conn), ["foo", "t_a_key"]);
    for (row, constraint) in [("('x', 'z')", "\"foo\""), ("('w', 'y')", "\"t_a_key\"")] {
        let error = conn
            .execute(format!("INSERT INTO t VALUES {row}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(constraint), "{row}: {error}");
    }
}

/// A UNIQUE constraint that shares the index of an equal constraint takes
/// no default name. So the next index with the same default name gets the
/// number 1, as in PostgreSQL.
#[turso_macros::test(mvcc)]
fn an_equal_unique_does_not_take_a_default_name(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a_b text UNIQUE, a text, b text, UNIQUE (a_b), UNIQUE (a, b))")
        .unwrap();
    assert_eq!(index_names(&conn), ["t_a_b_key", "t_a_b_key1"]);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(index_names(&conn), ["t_a_b_key", "t_a_b_key1"]);
}
