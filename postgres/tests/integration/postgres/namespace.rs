//! The namespaces of the main database, as the engine keeps them for the
//! PostgreSQL dialect: how they are stored, reloaded, copied and looked up.
//! The id of a namespace is the oid of its row in `pg_namespace`. A new
//! database has `public` as namespace 2200, and the first schema that a
//! test creates takes the first oid of the oid counter, 16384.

use std::path::Path;
use std::sync::Arc;

use crate::common::TempDatabase;
use turso_core::{Connection, NamespaceId, Qualifier, SessionRole, Value};

/// Runs `sql`, which returns one integer, to its end, so that what it
/// writes is committed, and returns the integer.
fn query_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows = conn.prepare(sql).unwrap().run_collect_rows().unwrap();
    match rows.first().and_then(|row| row.first()) {
        Some(value) => value
            .as_int()
            .unwrap_or_else(|| panic!("expected an integer, got {value:?} for: {sql}")),
        None => panic!("expected a row for: {sql}"),
    }
}

fn reopen(path: &Path) -> TempDatabase {
    TempDatabase::builder()
        .with_db_name(path.to_str().unwrap())
        .build()
}

#[turso_macros::test]
fn a_namespace_is_part_of_its_transaction_and_seen_by_other_connections(db: TempDatabase) {
    let conn = db.connect_limbo();
    let other = db.connect_limbo();

    conn.execute("BEGIN").unwrap();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER); INSERT INTO app.t VALUES(5)")
        .unwrap();
    assert_eq!(query_i64(&conn, "SELECT x FROM app.t"), 5);
    assert_eq!(other.qualifier("app"), None);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(conn.qualifier("app"), None);
    assert!(conn.prepare("SELECT x FROM app.t").is_err());

    conn.execute("BEGIN").unwrap();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER); INSERT INTO app.t VALUES(5)")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        other.qualifier("app"),
        Some(Qualifier::in_main("app", NamespaceId::new(16384)))
    );
    assert_eq!(query_i64(&other, "SELECT x FROM app.t"), 5);

    let path = db.path.clone();
    drop(other);
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let reopened = db.connect_limbo();
    assert_eq!(
        reopened.qualifier("app"),
        Some(Qualifier::in_main("app", NamespaceId::new(16384)))
    );
    assert_eq!(query_i64(&reopened, "SELECT x FROM app.t"), 5);
}

#[turso_macros::test]
fn a_namespace_keeps_the_objects_stored_under_its_id(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE public.t(x INTEGER); INSERT INTO public.t VALUES(1)")
        .unwrap();
    let app = conn.create_namespace("app").unwrap();
    // The table public.t took the first oid.
    assert_eq!(app, Qualifier::in_main("app", NamespaceId::new(16385)));
    assert_eq!(conn.qualifier("app"), Some(app));
    assert!(conn.create_namespace("app").is_err());
    assert!(conn.create_namespace("main").is_err());
    conn.execute("CREATE TABLE app.t(x INTEGER); INSERT INTO app.t VALUES(5)")
        .unwrap();

    assert_eq!(query_i64(&conn, "SELECT x FROM app.t"), 5);
    assert_eq!(query_i64(&conn, "SELECT x FROM public.t"), 1);
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name = '__turso_ns16385_t'"
        ),
        1
    );
    assert!(conn.prepare("SELECT x FROM __turso_ns16385_t").is_err());
    conn.execute("INSERT INTO app.t VALUES(6)").unwrap();
    conn.execute("UPDATE app.t SET x = x + 10 WHERE x = 6")
        .unwrap();
    assert_eq!(query_i64(&conn, "SELECT sum(x) FROM app.t"), 21);
    conn.execute("DELETE FROM app.t WHERE x = 16").unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM app.t"), 1);
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM public.t"), 1);
    assert!(conn
        .execute("CREATE TABLE public.__turso_ns16385_u(x INTEGER)")
        .is_err());
    assert!(conn
        .execute("CREATE TABLE app.__turso_ns16385_u(x INTEGER)")
        .is_err());
    assert_eq!(
        query_i64(&conn, "SELECT oid FROM pg_namespace WHERE nspname = 'app'"),
        16385
    );
    assert!(conn.drop_namespace("shop").is_err());

    conn.execute("DROP TABLE app.t").unwrap();
    assert!(conn.prepare("SELECT x FROM app.t").is_err());
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name = '__turso_ns16385_t'"
        ),
        0
    );
    assert_eq!(query_i64(&conn, "SELECT x FROM public.t"), 1);
    conn.drop_namespace("app").unwrap();
    assert_eq!(conn.qualifier("app"), None);
    assert!(conn.prepare("SELECT x FROM app.t").is_err());
    assert!(conn.drop_namespace("app").is_err());
    assert!(conn.drop_namespace("main").is_err());
    // The oid of a dropped schema is not given again.
    let shop = conn.create_namespace("shop").unwrap();
    assert!(shop.target.id > NamespaceId::new(16385), "{shop:?}");
}

#[turso_macros::test]
fn an_id_whose_objects_are_still_stored_is_not_given_to_a_new_namespace(db: TempDatabase) {
    let conn = db.connect_limbo();
    let app = conn.create_namespace("app").unwrap();
    assert_eq!(app.target.id, NamespaceId::new(16384));
    conn.execute("CREATE TABLE app.t(x INTEGER); INSERT INTO app.t VALUES(5)")
        .unwrap();
    conn.drop_namespace("app").unwrap();

    let shop = conn.create_namespace("shop").unwrap();
    assert!(shop.target.id > app.target.id, "{shop:?}");
    assert!(conn.prepare("SELECT x FROM shop.t").is_err());
}

#[turso_macros::test]
fn the_search_path_finds_objects_through_a_namespace(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER); INSERT INTO app.t VALUES(5)")
        .unwrap();
    conn.execute("CREATE TABLE public.t(x INTEGER); INSERT INTO public.t VALUES(1)")
        .unwrap();
    conn.execute("CREATE SEQUENCE app.s START WITH 100")
        .unwrap();
    conn.execute("CREATE SEQUENCE public.s START WITH 1")
        .unwrap();

    conn.set_search_path(Some(vec!["app".to_string()]));
    assert_eq!(query_i64(&conn, "SELECT x FROM t"), 5);
    assert_eq!(query_i64(&conn, "SELECT nextval('s')"), 100);
    assert_eq!(query_i64(&conn, "SELECT currval('s')"), 100);
    assert_eq!(query_i64(&conn, "SELECT nextval('app.s')"), 101);
    assert_eq!(query_i64(&conn, "SELECT nextval('public.s')"), 1);
    assert_eq!(conn.search_order()[0].name, "app");

    conn.set_search_path(Some(vec!["public".to_string(), "app".to_string()]));
    assert_eq!(query_i64(&conn, "SELECT x FROM t"), 1);
    assert_eq!(query_i64(&conn, "SELECT nextval('s')"), 2);
    conn.execute("DROP TABLE t").unwrap();
    assert_eq!(query_i64(&conn, "SELECT x FROM t"), 5);

    conn.set_search_path(Some(vec!["app".to_string(), "public".to_string()]));
    conn.execute("DROP SEQUENCE s").unwrap();
    assert!(conn.prepare("SELECT nextval('app.s')").is_err());
    assert_eq!(query_i64(&conn, "SELECT nextval('s')"), 3);
}

#[turso_macros::test]
fn objects_of_a_namespace_survive_reopening_and_renaming(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER PRIMARY KEY, y TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_y ON app.t(y)").unwrap();
    conn.execute("CREATE VIEW app.v AS SELECT x FROM app.t")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER app.trg AFTER INSERT ON t BEGIN INSERT INTO t VALUES(new.x + 100, 'copy'); END",
    )
    .unwrap();
    conn.execute("INSERT INTO app.t VALUES(1, 'a')").unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM app.t"), 2);
    assert_eq!(query_i64(&conn, "SELECT sum(x) FROM app.v"), 102);

    let path = db.path.clone();
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_limbo();
    assert_eq!(query_i64(&conn, "SELECT sum(x) FROM app.v"), 102);
    assert_eq!(
        query_i64(&conn, "SELECT count(*) FROM app.t WHERE y = 'copy'"),
        1
    );
    conn.execute("ALTER TABLE app.t RENAME TO u").unwrap();
    // The trigger body names the table by its bare name. The rename must
    // change it in the stored row, which a reopen reads.
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_limbo();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM app.u"), 2);
    conn.execute("INSERT INTO app.u VALUES(2, 'b')").unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM app.u"), 4);
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE tbl_name = '__turso_ns16384_u'"
        ),
        3
    );
    conn.execute("DROP INDEX app.t_y").unwrap();
    conn.execute("DROP TRIGGER app.trg").unwrap();
    conn.execute("DROP VIEW app.v").unwrap();
    conn.execute("DROP TABLE app.u").unwrap();
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '__turso_ns16384_%'"
        ),
        0
    );
}

/// A trigger of `app` reads `public.t`. Renaming `app.t`, a table with the
/// same bare name, must not change that reference, in memory or in the
/// stored row.
#[turso_macros::test]
fn renaming_a_table_keeps_a_qualified_name_of_another_namespace_in_a_trigger(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER)").unwrap();
    conn.execute("CREATE TABLE public.t(x INTEGER)").unwrap();
    conn.execute("INSERT INTO public.t VALUES(7)").unwrap();
    conn.execute(
        "CREATE TRIGGER app.trg BEFORE INSERT ON t BEGIN \
         SELECT raise(ABORT, 'seven') FROM public.t WHERE x = new.x; END",
    )
    .unwrap();
    conn.execute("ALTER TABLE app.t RENAME TO u").unwrap();
    let assert_trigger_reads_public_t = |conn: &Arc<Connection>| {
        conn.execute("INSERT INTO app.u VALUES(1)").unwrap();
        let error = conn.execute("INSERT INTO app.u VALUES(7)").unwrap_err();
        assert!(error.to_string().contains("seven"), "{error}");
    };
    assert_trigger_reads_public_t(&conn);

    drop(conn);
    let db = db.reopen();
    assert_trigger_reads_public_t(&db.connect_limbo());
}

/// A trigger of `public` reads `app.t`. Renaming `app.t` changes that
/// reference, in memory and in the stored row.
#[turso_macros::test]
fn renaming_a_table_changes_its_qualified_name_in_a_trigger_of_another_namespace(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER)").unwrap();
    conn.execute("INSERT INTO app.t VALUES(7)").unwrap();
    conn.execute("CREATE TABLE public.log(x INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER public.trg AFTER INSERT ON log WHEN new.x < 100 BEGIN \
         INSERT INTO log SELECT x + 100 FROM app.t; END",
    )
    .unwrap();
    conn.execute("ALTER TABLE app.t RENAME TO u").unwrap();
    conn.execute("INSERT INTO public.log VALUES(1)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT sum(x) FROM public.log"), 108);

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO public.log VALUES(2)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT sum(x) FROM public.log"), 217);
}

/// In a trigger of `public`, `t` is `public.t`, also as the qualifier of a
/// column of the table that the trigger changes. Renaming `app.t` must not
/// change it.
#[turso_macros::test]
fn renaming_a_table_keeps_a_table_of_the_same_bare_name_that_a_trigger_changes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t(x INTEGER)").unwrap();
    conn.execute("CREATE TABLE public.t(x INTEGER)").unwrap();
    conn.execute("INSERT INTO public.t VALUES(1)").unwrap();
    conn.execute("CREATE TABLE public.log(x INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER public.trg AFTER INSERT ON log BEGIN \
         UPDATE t SET x = t.x + new.x WHERE t.x > 0; DELETE FROM t WHERE t.x < 0; END",
    )
    .unwrap();
    conn.execute("ALTER TABLE app.t RENAME TO u").unwrap();
    conn.execute("INSERT INTO public.log VALUES(10)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT x FROM public.t"), 11);

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO public.log VALUES(100)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT x FROM public.t"), 111);
}

// VACUUM is refused in the PostgreSQL dialect. This test waits for VACUUM to be supported there.
// #[turso_macros::test]
// fn vacuum_into_keeps_the_ids_of_namespaces(db: TempDatabase) {
//     let conn = db.connect_limbo();
//     conn.create_namespace("app").unwrap();
//     let shop = conn.create_namespace("shop").unwrap();
//     assert_eq!(shop.target.id, NamespaceId::new(3));
//     conn.execute("CREATE TABLE shop.t(x INTEGER); INSERT INTO shop.t VALUES(7)")
//         .unwrap();
//     conn.drop_namespace("app").unwrap();
//     let copy = db.path.with_file_name(format!(
//         "{}-copy.db",
//         db.path.file_stem().unwrap().to_str().unwrap()
//     ));
//     conn.execute(format!("VACUUM INTO '{}'", copy.display()))
//         .unwrap();
//
//     let copied_db = reopen(&copy);
//     let copied = copied_db.connect_limbo();
//     assert_eq!(
//         copied.qualifier("shop"),
//         Some(Qualifier::in_main("shop", NamespaceId::new(3)))
//     );
//     assert_eq!(query_i64(&copied, "SELECT x FROM shop.t"), 7);
// }

#[turso_macros::test]
fn pragma_table_info_finds_a_view_of_a_namespace_through_the_search_path(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.set_search_path(Some(vec!["app".to_string()]));
    conn.execute("CREATE TABLE t(x INTEGER, y TEXT); CREATE VIEW v AS SELECT x, y FROM t")
        .unwrap();
    let names = |sql: &str| -> Vec<String> {
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| row[1].to_string())
            .collect()
    };
    assert_eq!(names("PRAGMA table_info('v')"), ["x", "y"]);
    assert_eq!(names("PRAGMA table_info('t')"), ["x", "y"]);
    let mut stmt = conn
        .prepare("SELECT name FROM pragma_table_info('v') ORDER BY cid")
        .unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("x")], vec![Value::build_text("y")]]
    );
}

/// Opens `path` with the open function of the frontend, which creates the
/// catalog tables, but without MVCC. tursopg always turns MVCC on, and
/// MVCC refuses materialized views.
fn open_without_mvcc(path: &Path) -> Arc<Connection> {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let path = path.to_str().unwrap();
    let file = io
        .open_file(path, turso_core::OpenFlags::default(), true)
        .unwrap();
    let options = turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default()))
        .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
            file,
        )))
        .db_opts(turso_core::DatabaseOpts::new().with_views(true));
    let mut state = turso_pg::OpenDatabaseState::default();
    let db = loop {
        match turso_pg::open_database_async(
            &mut state,
            io.clone(),
            path,
            &options,
            turso_core::ConnectOpts::new(SessionRole::Superuser),
        )
        .unwrap()
        {
            turso_core::IOResult::Done(db) => break db,
            turso_core::IOResult::IO(completions) => completions.wait(io.as_ref()).unwrap(),
        }
    };
    db.connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

/// The number of tombstones of the built-in rows of `pg_namespace`.
fn namespace_tombstones(conn: &turso_pg::Connection) -> i64 {
    let rows = conn
        .inner()
        .prepare_engine_schema_statement(
            "SELECT count(*) FROM __turso_internal_pg_tombstones WHERE catalog = 2615",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    rows[0][0].as_int().unwrap()
}

/// The number of rows of the stored table of `pg_namespace`. The statements
/// of the engine read the stored table alone.
fn stored_schemas(conn: &turso_pg::Connection) -> i64 {
    let rows = conn
        .inner()
        .prepare_engine_schema_statement("SELECT count(*) FROM pg_namespace")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    rows[0][0].as_int().unwrap()
}

/// `public` is a built-in row of `pg_namespace`. DROP SCHEMA public writes
/// a tombstone for the row, so the schema stays dropped when the database
/// is opened again. CREATE SCHEMA public then stores a row with a new oid,
/// as PostgreSQL does.
#[turso_macros::test(mvcc)]
fn drop_schema_public_writes_a_tombstone_and_a_new_public_has_a_new_oid(db: TempDatabase) {
    let conn = db.connect_postgres();
    let public_rows = |conn: &turso_pg::Connection| {
        pg_query_i64(
            conn,
            "SELECT count(*) FROM pg_namespace WHERE nspname = 'public'",
        )
    };
    let builtin = Some(Qualifier::in_main("public", NamespaceId::new(2200)));
    assert_eq!(conn.inner().qualifier("public"), builtin);
    assert_eq!(public_rows(&conn), 1);
    assert_eq!(stored_schemas(&conn), 0);

    // A rollback takes the tombstone away with the rest of the statement.
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP SCHEMA public").unwrap();
    assert_eq!(conn.inner().qualifier("public"), None);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(conn.inner().qualifier("public"), builtin);
    assert_eq!(namespace_tombstones(&conn), 0);
    assert_eq!(public_rows(&conn), 1);

    conn.execute("CREATE TABLE t (x int)").unwrap();
    conn.execute("DROP SCHEMA public CASCADE").unwrap();
    assert_eq!(conn.inner().qualifier("public"), None);
    assert_eq!(public_rows(&conn), 0);
    assert_eq!(namespace_tombstones(&conn), 1);
    assert_eq!(stored_schemas(&conn), 0);
    // PostgreSQL deletes the initial privileges of the schema with it.
    assert_eq!(
        pg_query_i64(
            &conn,
            "SELECT count(*) FROM pg_init_privs WHERE objoid = 2200"
        ),
        0
    );
    let error = conn.execute("DROP SCHEMA public").unwrap_err().to_string();
    assert!(error.contains("does not exist"), "{error}");

    let path = db.path.clone();
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_postgres();
    assert_eq!(conn.inner().qualifier("public"), None);
    assert_eq!(public_rows(&conn), 0);

    conn.execute("CREATE SCHEMA public").unwrap();
    let oid = pg_query_i64(
        &conn,
        "SELECT oid FROM pg_namespace WHERE nspname = 'public'",
    );
    // The oid is from the counter of the database, not the oid of the
    // built-in row.
    assert!(oid >= 16384, "{oid}");
    let created = Some(Qualifier::in_main(
        "public",
        NamespaceId::new(u32::try_from(oid).unwrap()),
    ));
    assert_eq!(conn.inner().qualifier("public"), created);
    assert_eq!(stored_schemas(&conn), 1);
    conn.execute("CREATE TABLE t (x int)").unwrap();

    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_postgres();
    assert_eq!(conn.inner().qualifier("public"), created);
    assert_eq!(public_rows(&conn), 1);
    assert_eq!(namespace_tombstones(&conn), 1);

    // The new `public` has a stored row, and its drop deletes that row.
    conn.execute("DROP SCHEMA public CASCADE").unwrap();
    assert_eq!(stored_schemas(&conn), 0);
    assert_eq!(namespace_tombstones(&conn), 1);
    assert_eq!(public_rows(&conn), 0);
}

/// A caller that does not go through the frontend drops `public` with the
/// statement of core, which writes the tombstone too.
#[turso_macros::test(mvcc)]
fn core_drops_public_with_a_tombstone(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.inner().drop_namespace("public").unwrap();
    assert_eq!(conn.inner().qualifier("public"), None);
    assert_eq!(namespace_tombstones(&conn), 1);

    let path = db.path.clone();
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_postgres();
    assert_eq!(conn.inner().qualifier("public"), None);
}

#[test]
fn a_materialized_view_of_a_namespace_is_maintained_and_survives_reopening() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("main.db");
    let conn = open_without_mvcc(&path);
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE public.t(x INTEGER); CREATE TABLE app.t(x INTEGER)")
        .unwrap();
    conn.execute("CREATE MATERIALIZED VIEW public.mv AS SELECT count(*) AS n FROM public.t")
        .unwrap();
    conn.execute("CREATE MATERIALIZED VIEW app.mv AS SELECT count(*) AS n FROM app.t")
        .unwrap();
    conn.execute("INSERT INTO public.t VALUES(1)").unwrap();
    conn.execute("INSERT INTO app.t VALUES(1), (2)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT n FROM public.mv"), 1);
    assert_eq!(query_i64(&conn, "SELECT n FROM app.mv"), 2);
    // Each view has its own state tables, named after its mangled name.
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '__turso_internal_dbsp%__turso_ns16384_mv%'"
        ),
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '__turso_internal_dbsp%__turso_ns2200_mv%'"
        )
    );
    drop(conn);

    let conn = open_without_mvcc(&path);
    conn.execute("INSERT INTO app.t VALUES(3)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT n FROM app.mv"), 3);
    assert_eq!(query_i64(&conn, "SELECT n FROM public.mv"), 1);
    conn.execute("DROP MATERIALIZED VIEW app.mv").unwrap();
    assert!(conn.prepare("SELECT n FROM app.mv").is_err());
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '%__turso_ns16384_mv%'"
        ),
        0
    );
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM app.t"), 3);
    assert_eq!(query_i64(&conn, "SELECT n FROM public.mv"), 1);
}

/// Runs `sql` on the PostgreSQL connection and returns the integer in the
/// first column of its first row.
fn pg_query_i64(conn: &turso_pg::Connection, sql: &str) -> i64 {
    let mut stmt = conn.query(sql).unwrap().unwrap();
    let mut value = None;
    while let turso_core::StepResult::Row = stmt.step().unwrap() {
        if value.is_none() {
            value = stmt.row().unwrap().get_value(0).as_int();
        }
    }
    value.unwrap_or_else(|| panic!("expected an integer for: {sql}"))
}

/// A serial column takes its default from its own sequence, in the table's
/// schema, also after the stored text of the table is read again.
#[turso_macros::test]
fn serial_tables_of_two_schemas_keep_their_sequences(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute("CREATE TABLE t(id serial, v text)").unwrap();
    conn.execute("CREATE TABLE app.t(id serial, v text)")
        .unwrap();
    conn.execute("INSERT INTO t(v) VALUES ('a'), ('b')")
        .unwrap();
    conn.execute("INSERT INTO app.t(v) VALUES ('c')").unwrap();
    let mut ddl = conn
        .query("SELECT ddl FROM pg_get_tabledef ORDER BY schema_name")
        .unwrap()
        .unwrap();
    let mut ddls = Vec::new();
    while let turso_core::StepResult::Row = ddl.step().unwrap() {
        ddls.push(ddl.row().unwrap().get_value(0).to_string());
    }
    assert_eq!(
        ddls,
        [
            "CREATE TABLE t(id serial, v text)",
            "CREATE TABLE t(id serial, v text)"
        ]
    );
    // VACUUM is refused in the PostgreSQL dialect. The copy waits for VACUUM to be supported there.
    // let copy = db.path.with_file_name(format!(
    //     "{}-copy.db",
    //     db.path.file_stem().unwrap().to_str().unwrap()
    // ));
    // db.connect_limbo()
    //     .execute(format!("VACUUM INTO '{}'", copy.display()))
    //     .unwrap();

    let path = db.path.clone();
    drop(ddl);
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_postgres();
    assert_eq!(
        pg_query_i64(&conn, "INSERT INTO t(v) VALUES ('d') RETURNING id"),
        3
    );
    assert_eq!(
        pg_query_i64(&conn, "INSERT INTO app.t(v) VALUES ('e') RETURNING id"),
        2
    );
}

// VACUUM is refused in the PostgreSQL dialect. This test waits for VACUUM to be supported there.
// #[turso_macros::test(mvcc)]
// fn vacuum_keeps_the_sequences_of_bigserial_columns_of_a_namespace(db: TempDatabase) {
//     let conn = db.connect_postgres();
//     conn.execute("CREATE SCHEMA app").unwrap();
//     conn.execute("CREATE TABLE t (id bigserial, v text)")
//         .unwrap();
//     conn.execute("CREATE TABLE app.t (id smallserial, v text)")
//         .unwrap();
//     conn.execute("INSERT INTO t (v) VALUES ('a'), ('b')")
//         .unwrap();
//     conn.execute("INSERT INTO app.t (v) VALUES ('c')").unwrap();
//     conn.inner()
//         .execute("PRAGMA wal_checkpoint(TRUNCATE)")
//         .unwrap();
//     conn.inner().execute("VACUUM").unwrap();
//
//     assert_eq!(
//         pg_query_i64(&conn, "INSERT INTO t (v) VALUES ('d') RETURNING id"),
//         3
//     );
//     assert_eq!(
//         pg_query_i64(&conn, "INSERT INTO app.t (v) VALUES ('e') RETURNING id"),
//         2
//     );
// }

// VACUUM is refused in the PostgreSQL dialect. This test waits for VACUUM to be supported there.
// /// VACUUM INTO copies the indexes of the tables of every schema, public
// /// included, whose stored text names the table by its mangled name.
// #[turso_macros::test]
// fn vacuum_into_copies_the_indexes_of_tables_of_a_namespace(db: TempDatabase) {
//     let conn = db.connect_postgres();
//     conn.execute("CREATE SCHEMA app").unwrap();
//     conn.execute("CREATE TABLE t (x int)").unwrap();
//     conn.execute("CREATE TABLE app.t (x int)").unwrap();
//     conn.execute("INSERT INTO t VALUES (1)").unwrap();
//     conn.execute("INSERT INTO app.t VALUES (2)").unwrap();
//     conn.execute("CREATE INDEX i ON t (x)").unwrap();
//     conn.execute("CREATE INDEX i ON app.t (x)").unwrap();
//     let copy = db.path.with_file_name(format!(
//         "{}-copy.db",
//         db.path.file_stem().unwrap().to_str().unwrap()
//     ));
//     db.connect_limbo()
//         .execute(format!("VACUUM INTO '{}'", copy.display()))
//         .unwrap();
//
//     let copied_db = reopen(&copy);
//     let copied = copied_db.connect_limbo();
//     assert_eq!(
//         query_i64(&copied, "SELECT count(*) FROM public.t WHERE x = 1"),
//         1
//     );
//     assert_eq!(
//         query_i64(&copied, "SELECT count(*) FROM app.t WHERE x = 2"),
//         1
//     );
//     assert_eq!(
//         query_i64(
//             &copied,
//             "SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND name IN ('__turso_ns1_i', '__turso_ns2_i')"
//         ),
//         2
//     );
// }

/// Creating and dropping a namespace through the engine's API works after
/// another connection has changed the schema, which makes the statement be
/// prepared again.
#[turso_macros::test]
fn a_namespace_is_created_and_dropped_after_another_connection_changes_the_schema(
    db: TempDatabase,
) {
    let conn = db.connect_limbo();
    let other = db.connect_limbo();
    conn.execute("SELECT 1").unwrap();
    other.execute("CREATE TABLE public.x(a INTEGER)").unwrap();
    let shop = conn.create_namespace("shop").unwrap();
    // The table public.x took the first oid.
    assert_eq!(shop.target.id, NamespaceId::new(16385));
    other.execute("CREATE TABLE public.y(a INTEGER)").unwrap();
    conn.drop_namespace("shop").unwrap();
    assert_eq!(other.qualifier("shop"), None);
}

/// Opens `path` with the PostgreSQL dialect through the engine alone, as a
/// program that embeds it does, without the open functions of the frontend.
fn open_through_the_engine(path: &Path, mvcc: bool) -> Arc<Connection> {
    let db = turso_core::Database::open(
        Arc::new(turso_core::PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default()))
            .db_opts(turso_core::DatabaseOpts::new().with_mvcc(mvcc)),
    )
    .unwrap();
    db.connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

/// A program that embeds the engine with the PostgreSQL dialect, without
/// the open functions of the frontend, gets no stored table of
/// `pg_namespace` and no tombstone table. The database has the default
/// namespace `public`, and no schema can be created or dropped.
#[test]
fn a_database_without_the_stored_schemas_has_only_public() {
    for mvcc in [false, true] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("main.db");
        let conn = open_through_the_engine(&path, mvcc);
        let public = Some(Qualifier::in_main("public", NamespaceId::new(2200)));
        assert_eq!(conn.qualifier("public"), public, "mvcc={mvcc}");
        conn.execute("CREATE TABLE public.t(x INTEGER); INSERT INTO public.t VALUES(7)")
            .unwrap();
        assert!(conn.create_namespace("app").is_err(), "mvcc={mvcc}");
        assert!(conn.drop_namespace("public").is_err(), "mvcc={mvcc}");
        drop(conn);

        let conn = open_through_the_engine(&path, mvcc);
        assert_eq!(conn.qualifier("public"), public, "mvcc={mvcc}");
        assert_eq!(query_i64(&conn, "SELECT x FROM public.t"), 7, "mvcc={mvcc}");
    }
}

/// A read-only open creates no table. In a database without the stored
/// table of `pg_namespace`, CREATE SCHEMA fails as a statement that writes
/// in a read-only database, and not as a corrupt database.
#[test]
fn a_read_only_database_without_the_stored_schemas_refuses_create_schema() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.inner()
        .prepare_engine_schema_statement("DROP TABLE pg_namespace")
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    conn.close().unwrap();
    drop(conn);
    let TempDatabase { path, io, db } = db;
    drop(db);
    let db = turso_pg::open_database_with_io(
        io,
        path.to_str().unwrap(),
        turso_core::OpenFlags::default() | turso_core::OpenFlags::ReadOnly,
        turso_core::DatabaseOpts::new().with_encryption(true),
    )
    .unwrap();
    let conn = turso_pg::PgConnection::connect(&db).unwrap();

    let error = conn.execute("CREATE SCHEMA app").unwrap_err();
    assert_eq!(error.sqlstate, "25006", "{error}");
    let error = conn.execute("DROP SCHEMA public").unwrap_err();
    assert_eq!(error.sqlstate, "25006", "{error}");
}

/// The stored rows of `pg_namespace` are where the database keeps its
/// schemas: the oid of a row is the id of the namespace, a table names its
/// schema by that oid, and a schema that is created again is a new one.
#[turso_macros::test(mvcc)]
fn pg_namespace_stores_the_schemas_and_their_oids(db: TempDatabase) {
    let conn = db.connect_postgres();
    let oid_of = |conn: &turso_pg::Connection, schema: &str| {
        pg_query_i64(
            conn,
            &format!("SELECT oid FROM pg_namespace WHERE nspname = '{schema}'"),
        )
    };
    assert_eq!(oid_of(&conn, "public"), 2200);
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute("CREATE TABLE app.t (x int)").unwrap();
    let app = oid_of(&conn, "app");
    assert_eq!(app, 16384);
    assert_eq!(
        pg_query_i64(
            &conn,
            "SELECT relnamespace FROM pg_class WHERE relname = 't'"
        ),
        app
    );

    conn.execute("CREATE SCHEMA again").unwrap();
    let first = oid_of(&conn, "again");
    conn.execute("DROP SCHEMA again").unwrap();
    conn.execute("CREATE SCHEMA again").unwrap();
    let again = oid_of(&conn, "again");
    assert!(again > first, "{again} {first}");

    let path = db.path.clone();
    drop(conn);
    drop(db);
    let db = reopen(&path);
    let conn = db.connect_postgres();
    assert_eq!(oid_of(&conn, "app"), app);
    assert_eq!(oid_of(&conn, "public"), 2200);
    assert_eq!(oid_of(&conn, "again"), again);
    assert_eq!(
        conn.inner().qualifier("app"),
        Some(Qualifier::in_main("app", NamespaceId::new(app as u32)))
    );
    conn.execute("INSERT INTO app.t VALUES (1)").unwrap();
    assert_eq!(pg_query_i64(&conn, "SELECT count(*) FROM app.t"), 1);
}

#[turso_macros::test]
fn subscription_separates_namespaces(db: TempDatabase) {
    use std::collections::BTreeMap;
    use turso_core::{ChangeBatch, ChangeFilter, ChangedKeys, TableId};
    let conn = db.connect_limbo();
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE public.t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE app.t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let all = conn.db.subscribe_changes(ChangeFilter::All).unwrap();
    let app = conn
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: "app.t".into(),
        })
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO public.t VALUES(1)").unwrap();
    conn.execute("INSERT INTO app.t VALUES(2)").unwrap();
    conn.execute("COMMIT").unwrap();
    let keys = |n| ChangedKeys::Keys([vec![Value::from_i64(n)]].into());
    assert_eq!(
        all.try_recv(),
        Some(ChangeBatch::Tables(
            [("public.t".into(), keys(1)), ("app.t".into(), keys(2))].into()
        ))
    );
    assert_eq!(
        app.try_recv(),
        Some(ChangeBatch::Tables([("app.t".into(), keys(2))].into()))
    );

    conn.execute("DELETE FROM app.t").unwrap();
    let deleted = ChangeBatch::Tables([("app.t".into(), keys(2))].into());
    assert_eq!(all.try_recv(), Some(deleted.clone()));
    assert_eq!(app.try_recv(), Some(deleted));

    conn.execute("CREATE TABLE public.\"Docs\"(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE public.\"docs\"(id INTEGER PRIMARY KEY)")
        .unwrap();
    let upper = conn
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: TableId::new(Some("public"), "Docs"),
        })
        .unwrap();
    let lower = conn
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: TableId::new(Some("public"), "docs"),
        })
        .unwrap();
    // The two DDL commits above refreshed the database-wide subscriber.
    assert_eq!(all.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(all.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(all.try_recv(), None);
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO public.\"Docs\" VALUES(1)")
        .unwrap();
    conn.execute("INSERT INTO public.\"docs\" VALUES(2)")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        upper.try_recv(),
        Some(ChangeBatch::Tables(
            [(TableId::new(Some("public"), "Docs"), keys(1))].into()
        ))
    );
    assert_eq!(
        lower.try_recv(),
        Some(ChangeBatch::Tables(
            [(TableId::new(Some("public"), "docs"), keys(2))].into()
        ))
    );
    assert_eq!(upper.try_recv(), None);
    assert_eq!(lower.try_recv(), None);
    assert_eq!(
        all.try_recv(),
        Some(ChangeBatch::Tables(BTreeMap::from([
            (TableId::new(Some("public"), "Docs"), keys(1)),
            (TableId::new(Some("public"), "docs"), keys(2)),
        ])))
    );
    assert_eq!(all.try_recv(), None);
}
