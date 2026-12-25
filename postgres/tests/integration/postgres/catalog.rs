use crate::common::TempDatabase;
use std::sync::Arc;
use turso_core::Value;

#[turso_macros::test(mvcc)]
fn test_pg_object_catalog_column_counts(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("SELECT set_config('search_path', '', false)")
        .unwrap();
    for (table, columns) in [
        ("pg_language", 9),
        ("pg_operator", 15),
        ("pg_opclass", 9),
        ("pg_opfamily", 5),
        ("pg_ts_parser", 8),
        ("pg_ts_template", 5),
        ("pg_ts_dict", 6),
        ("pg_ts_config", 5),
        ("pg_foreign_data_wrapper", 7),
        ("pg_foreign_server", 8),
        ("pg_default_acl", 5),
        ("pg_conversion", 8),
        ("pg_range", 7),
        ("pg_event_trigger", 7),
        ("pg_subscription", 18),
        ("pg_largeobject_metadata", 3),
        ("pg_amop", 9),
        ("pg_amproc", 6),
    ] {
        for name in [table.to_owned(), format!("pg_catalog.{table}")] {
            let stmt = conn.prepare(format!("SELECT * FROM {name}")).unwrap();
            assert_eq!(stmt.num_columns(), columns, "{name}");
        }
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_function_support_catalog_column_counts(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("SELECT set_config('search_path', '', false)")
        .unwrap();
    for (table, columns) in [("pg_init_privs", 5), ("pg_cast", 6), ("pg_transform", 5)] {
        for name in [table.to_owned(), format!("pg_catalog.{table}")] {
            let stmt = conn.prepare(format!("SELECT * FROM {name}")).unwrap();
            assert_eq!(stmt.num_columns(), columns, "{name}");
        }
    }
}

#[turso_macros::test(mvcc)]
fn test_physical_catalog_tableoid_is_hidden(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE indexed (id INTEGER PRIMARY KEY, value TEXT UNIQUE DEFAULT 'a')")
        .unwrap();
    assert_eq!(
        conn.prepare("SELECT * FROM pg_class")
            .unwrap()
            .num_columns(),
        34
    );
    assert_eq!(
        conn.prepare("SELECT * FROM pg_namespace")
            .unwrap()
            .num_columns(),
        4
    );
    assert_eq!(
        conn.prepare("SELECT * FROM pg_catalog.pg_depend")
            .unwrap()
            .num_columns(),
        7
    );
    assert!(conn.prepare("DELETE FROM pg_depend").is_err());
    let mut tablespaces = conn.prepare("SELECT * FROM pg_tablespace").unwrap();
    assert_eq!(tablespaces.num_columns(), 5);
    // PostgreSQL 18.7 has the two tablespaces that initdb makes.
    let some = |text: &str| Some(text.to_string());
    assert_eq!(
        crate::common::output_texts(&mut tablespaces),
        [
            [some("1663"), some("pg_default"), some("10"), None, None],
            [some("1664"), some("pg_global"), some("10"), None, None],
        ]
    );
}

#[turso_macros::test(mvcc)]
fn test_physical_catalog_boolean_metadata(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE indexed (id INTEGER PRIMARY KEY, value TEXT UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE plain (value TEXT)").unwrap();
    let mut booleans = conn
        .prepare(
            "SELECT c.relname, c.relhasindex FROM pg_class c
             LEFT JOIN pg_depend d ON (c.relkind = 'S' AND d.classid = 'pg_class'::regclass
                 AND d.objid = c.oid AND d.objsubid = 0
                 AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('a', 'i'))
             WHERE c.relname IN ('indexed', 'plain') ORDER BY c.relname",
        )
        .unwrap();
    assert_eq!(booleans.get_column_decltype(1).as_deref(), Some("bool"));
    assert_eq!(
        booleans.run_collect_rows().unwrap(),
        vec![
            vec![Value::build_text("indexed"), Value::from_i64(1)],
            vec![Value::build_text("plain"), Value::from_i64(0)],
        ]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_extension_has_the_extension_plpgsql(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("SELECT set_config('search_path', '', false)")
        .unwrap();
    for table in ["pg_extension", "pg_catalog.pg_extension"] {
        let mut stmt = conn
            .prepare(format!(
                "SELECT x.tableoid, x.oid, x.extname, n.nspname, x.extrelocatable,
                        x.extversion, x.extconfig, x.extcondition
                 FROM {table} x JOIN pg_namespace n ON n.oid = x.extnamespace"
            ))
            .unwrap();
        assert_eq!(stmt.num_columns(), 8);
        // PostgreSQL 18.7 has the extension plpgsql that initdb installs.
        let some = |text: &str| Some(text.to_string());
        assert_eq!(
            crate::common::output_texts(&mut stmt),
            [[
                some("3079"),
                some("13643"),
                some("plpgsql"),
                some("pg_catalog"),
                some("f"),
                some("1.0"),
                None,
                None
            ]]
        );
    }
    let mut stmt = conn.prepare("SELECT extname FROM pg_extension").unwrap();
    assert_eq!(
        crate::common::output_texts(&mut stmt),
        [[Some("plpgsql".to_string())]]
    );
    assert!(conn.prepare("DELETE FROM pg_extension").is_err());
}

#[turso_macros::test(mvcc)]
fn test_pg_settings_tracks_connection_and_reused_statement(db: TempDatabase) {
    let conn = db.connect_postgres();
    let other = db.connect_postgres();
    let default = Value::build_text("\"$user\", public");
    let mut setting = conn
        .prepare("SELECT setting, source FROM pg_settings WHERE name = 'search_path'")
        .unwrap();
    assert_eq!(
        setting.run_collect_rows().unwrap(),
        vec![vec![default.clone(), Value::build_text("default")]]
    );
    for value in [" \"My,Schema\", PUBLIC ", ""] {
        conn.execute(format!(
            "SELECT set_config('search_path', '{value}', false)"
        ))
        .unwrap();
        setting.reset().unwrap();
        assert_eq!(
            setting.run_collect_rows().unwrap(),
            vec![vec![Value::build_text(value), Value::build_text("session")]]
        );
        assert_eq!(
            other
                .prepare("SELECT setting FROM pg_settings WHERE name = 'search_path'")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![default.clone()]]
        );
    }
    conn.execute("SET search_path TO public").unwrap();
    setting.reset().unwrap();
    assert_eq!(
        setting.run_collect_rows().unwrap(),
        vec![vec![
            Value::build_text("public"),
            Value::build_text("session")
        ]]
    );
    conn.execute("SELECT set_config('search_path', NULL, false)")
        .unwrap();
    setting.reset().unwrap();
    assert_eq!(
        setting.run_collect_rows().unwrap(),
        vec![vec![default, Value::build_text("default")]]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_settings_omits_unsupported_restrictions(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("SELECT set_config('search_path', '', false)")
        .unwrap();
    for table in ["pg_settings", "pg_catalog.pg_settings"] {
        let mut stmt = conn
            .prepare(format!(
                "SELECT set_config(name, 'view, foreign-table', false)
                 FROM {table} WHERE name = 'restrict_nonsystem_relation_kind'"
            ))
            .unwrap();
        assert!(stmt.run_collect_rows().unwrap().is_empty());
    }
    assert!(conn
        .execute("SELECT set_config('restrict_nonsystem_relation_kind', 'view', false)")
        .is_err());
}

#[turso_macros::test]
fn test_alter_table_preserves_catalog_names_after_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute("CREATE TABLE \"Mixed\"(id int)").unwrap();
    conn.execute("CREATE TABLE app.\"Mixed\"(id int, removed int)")
        .unwrap();
    conn.execute("ALTER TABLE \"Mixed\" ADD COLUMN added int")
        .unwrap();
    conn.execute("ALTER TABLE app.\"Mixed\" DROP COLUMN removed")
        .unwrap();

    let path = db.path.clone();
    let io = db.io.clone();
    drop(conn);
    drop(db);
    let db = turso_pg::open_database_with_io(
        io,
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new(),
    )
    .unwrap();
    let conn = turso_pg::Connection::connect(&db).unwrap();
    let mut stmt = conn
        .prepare("SELECT schemaname, tablename FROM pg_tables ORDER BY schemaname")
        .unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![
            vec![Value::build_text("app"), Value::build_text("Mixed")],
            vec![Value::build_text("public"), Value::build_text("Mixed")],
        ]
    );
}

#[test]
fn pg_attribute_keeps_the_type_modifier_of_a_negative_scale_after_alter_table_and_reopen() {
    let db = TempDatabase::builder().build();
    {
        let conn = db.connect_postgres();
        conn.execute("CREATE TABLE rewritten (c numeric(6,-3), v varchar(4))")
            .unwrap();
        conn.execute("ALTER TABLE rewritten ADD COLUMN x int")
            .unwrap();
    }
    let db = db.reopen();
    let conn = db.connect_postgres();
    let mut stmt = conn
        .prepare(
            "SELECT attname, atttypmod, format_type(atttypid, atttypmod) FROM pg_attribute \
             WHERE attrelid = 'rewritten'::regclass AND attnum > 0 ORDER BY attnum",
        )
        .unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![
            vec![
                Value::build_text("c"),
                Value::from_i64(395265),
                Value::build_text("numeric(6,-3)")
            ],
            vec![
                Value::build_text("v"),
                Value::from_i64(8),
                Value::build_text("character varying(4)")
            ],
            vec![
                Value::build_text("x"),
                Value::from_i64(-1),
                Value::build_text("integer")
            ],
        ]
    );
}

/// Opening a database and reading its schema again go through the same
/// steps, so the catalogs must report the same objects after both.
#[test]
fn catalogs_report_the_same_objects_after_open_and_after_the_schema_is_read_again() {
    let db = TempDatabase::builder().build();
    {
        let conn = db.connect_postgres();
        conn.execute("CREATE SCHEMA app").unwrap();
        conn.execute("CREATE SEQUENCE app.ids START WITH 5")
            .unwrap();
        conn.execute("CREATE TYPE mood AS ENUM ('happy', 'sad')")
            .unwrap();
        conn.execute("CREATE ROLE alice").unwrap();
        conn.execute("CREATE TABLE app.docs (id int PRIMARY KEY, feeling mood)")
            .unwrap();
        conn.execute("CREATE INDEX docs_feeling ON app.docs (feeling)")
            .unwrap();
        conn.execute("ALTER TABLE app.docs OWNER TO alice").unwrap();
    }
    let db = db.reopen();
    let conn = db.connect_postgres();

    let after_open = catalog_rows(&conn);
    conn.inner().force_reparse_schema_without_publish().unwrap();
    let after_reading_again = catalog_rows(&conn);

    for name in ["app", "ids", "mood", "alice", "docs", "docs_feeling"] {
        assert!(
            after_open
                .iter()
                .any(|row| row.contains(&Value::build_text(name))),
            "{name} is missing from the catalogs: {after_open:?}"
        );
    }
    assert_eq!(after_open, after_reading_again);
}

/// Every user table needs a row in the stored table of pg_class. A file where one is
/// missing is corrupt: open must fail, and so must a reload.
#[test]
fn a_table_without_a_class_row_fails_the_load_at_open_and_when_the_schema_is_read_again() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE docs (id int)").unwrap();
    // The rows of the columns go too, so that only the class row is missing.
    for sql in [
        "DELETE FROM pg_attribute WHERE attrelid = \
         (SELECT oid FROM pg_class WHERE relname = 'docs')",
        "DELETE FROM pg_class WHERE relname = 'docs'",
    ] {
        conn.inner()
            .prepare_engine_schema_statement(sql)
            .unwrap()
            .run_ignore_rows()
            .unwrap();
    }
    let expected = format!(
        "relation \"docs\" of namespace {} has no row in pg_class",
        public_namespace(&conn)
    );

    let error = conn
        .inner()
        .force_reparse_schema_without_publish()
        .unwrap_err();
    assert!(
        matches!(&error, turso_core::LimboError::Corrupt(message) if *message == expected),
        "{error:?}"
    );

    conn.close().unwrap();
    drop(conn);
    let TempDatabase { path, io, db } = db;
    drop(db);
    let Err(error) = turso_pg::open_database_with_io(
        io,
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new().with_encryption(true),
    ) else {
        panic!("a database with a table that has no class row opened");
    };
    assert!(error.to_string().contains(&expected), "{error}");
}

/// The id of the namespace of the schema `public`.
fn public_namespace(conn: &turso_pg::Connection) -> u32 {
    conn.inner().with_schema(turso_core::MAIN_DB_ID, |schema| {
        schema
            .namespace_named("public")
            .expect("a PostgreSQL database has the schema public")
            .as_u32()
    })
}

/// What the catalogs report about schemas, relations, sequences, types and
/// roles.
fn catalog_rows(conn: &turso_pg::Connection) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for sql in [
        "SELECT oid, nspname, nspowner FROM pg_namespace ORDER BY oid",
        "SELECT oid, relname, relnamespace, relkind, relowner FROM pg_class ORDER BY oid",
        "SELECT schemaname, sequencename, start_value, increment_by FROM pg_sequences \
         ORDER BY schemaname, sequencename",
        "SELECT oid, typname, typnamespace, typtype FROM pg_type ORDER BY oid",
        "SELECT oid, rolname, rolsuper FROM pg_roles ORDER BY oid",
        "SELECT attrelid, attname, atttypid FROM pg_attribute ORDER BY attrelid, attnum",
    ] {
        let mut stmt = conn.query(sql).unwrap().unwrap();
        rows.extend(stmt.run_collect_rows().unwrap());
    }
    rows
}

/// How the database of
/// [`a_schema_a_role_and_a_table_are_present_after_open`] is stored when it
/// is opened again.
#[derive(Debug, Clone, Copy)]
enum StoredAs {
    /// Without MVCC.
    Wal,
    /// With MVCC, and the rows are only in the logical log. Opening replays
    /// them, and the tables that the open reads have no pages yet.
    MvccLogicalLog,
    /// With MVCC, and a checkpoint wrote the rows to the database file.
    MvccCheckpointed,
}

/// Opening reads the names of the schemas and then the dialect's own tables
/// with statements. The second read must see the schemas of the first.
#[test]
fn a_schema_a_role_and_a_table_are_present_after_open() {
    for stored_as in [
        StoredAs::Wal,
        StoredAs::MvccLogicalLog,
        StoredAs::MvccCheckpointed,
    ] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("main.db");
        let open = || {
            let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
            let file = io
                .open_file(
                    path.to_str().unwrap(),
                    turso_core::OpenFlags::default(),
                    true,
                )
                .unwrap();
            let options =
                turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default()))
                    .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
                        file,
                    )))
                    .db_opts(
                        turso_core::DatabaseOpts::new()
                            .with_mvcc(!matches!(stored_as, StoredAs::Wal)),
                    );
            let mut state = turso_pg::OpenDatabaseState::default();
            let db = loop {
                match turso_pg::open_database_async(
                    &mut state,
                    io.clone(),
                    path.to_str().unwrap(),
                    &options,
                    turso_core::ConnectOpts::new(turso_core::SessionRole::Superuser),
                )
                .unwrap()
                {
                    turso_core::IOResult::Done(db) => break db,
                    turso_core::IOResult::IO(completions) => {
                        completions.wait(io.as_ref()).unwrap();
                    }
                }
            };
            turso_pg::Connection::connect(&db).unwrap()
        };
        {
            let conn = open();
            conn.execute("CREATE SCHEMA app").unwrap();
            conn.execute("CREATE ROLE alice").unwrap();
            conn.execute("CREATE TABLE app.docs (id int PRIMARY KEY)")
                .unwrap();
            conn.execute("ALTER TABLE app.docs OWNER TO alice").unwrap();
            conn.execute("GRANT USAGE ON SCHEMA app TO alice").unwrap();
            if matches!(stored_as, StoredAs::MvccCheckpointed) {
                conn.inner()
                    .prepare_sqlite("PRAGMA wal_checkpoint(TRUNCATE)")
                    .unwrap()
                    .run_ignore_rows()
                    .unwrap();
            }
        }
        let log_size = std::fs::metadata(path.with_extension("db-log")).map(|log| log.len());
        match stored_as {
            StoredAs::Wal => assert!(log_size.is_err(), "{stored_as:?}"),
            StoredAs::MvccLogicalLog => assert!(log_size.unwrap() > 0, "{stored_as:?}"),
            StoredAs::MvccCheckpointed => assert_eq!(log_size.unwrap(), 0, "{stored_as:?}"),
        }

        let conn = open();

        let mut stmt = conn
            .query(
                "SELECT schemaname, tablename, tableowner FROM pg_tables WHERE schemaname = 'app'",
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![
                Value::build_text("app"),
                Value::build_text("docs"),
                Value::build_text("alice"),
            ]],
            "{stored_as:?}"
        );
        conn.execute("SET ROLE alice").unwrap();
        conn.execute("INSERT INTO app.docs VALUES (1)").unwrap();
    }
}

/// Checks that the last close of a database checkpoints and truncates the
/// WAL while the caller still keeps the state of its `open_database_async`.
/// If the kept state held the connection that wrote the catalog, the close
/// of the last user connection would not be the last close. Without MVCC,
/// because with MVCC the last close only syncs the WAL.
#[test]
fn last_close_checkpoints_the_wal_while_open_state_is_kept() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("kept-state.db");
    let wal_size = || {
        std::fs::metadata(dir.path().join("kept-state.db-wal"))
            .map(|wal| wal.len())
            .unwrap_or(0)
    };
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let file = io
        .open_file(
            path.to_str().unwrap(),
            turso_core::OpenFlags::default(),
            true,
        )
        .unwrap();
    let options = turso_core::OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default()))
        .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
            file,
        )));
    let mut state = turso_pg::OpenDatabaseState::default();
    let db = loop {
        match turso_pg::open_database_async(
            &mut state,
            io.clone(),
            path.to_str().unwrap(),
            &options,
            turso_core::ConnectOpts::new(turso_core::SessionRole::Superuser),
        )
        .unwrap()
        {
            turso_core::IOResult::Done(db) => break db,
            turso_core::IOResult::IO(completions) => completions.wait(io.as_ref()).unwrap(),
        }
    };
    let conn = db
        .connect(turso_core::ConnectOpts::new(
            turso_core::SessionRole::Superuser,
        ))
        .unwrap();
    // The open wrote the catalog tables to the WAL.
    assert!(wal_size() > 0);
    conn.close().unwrap();
    assert_eq!(
        wal_size(),
        0,
        "the last close did not checkpoint the WAL while the open state was kept"
    );
    // The state stays alive until here, as for a caller that keeps it.
    drop(state);
}

/// Before CREATE INDEX got PostgreSQL's default NULL order, tursopg stored index SQL without one
/// and built the index with SQLite's default: NULLs first for ASC. Such an index keeps that order
/// and its definition says so.
#[test]
fn index_stored_without_a_null_order_keeps_sqlite_null_order_after_reopen() {
    let db = TempDatabase::builder().build();
    {
        let conn = db.connect_postgres();
        conn.execute("CREATE TABLE t (id int PRIMARY KEY, a int)")
            .unwrap();
        conn.execute("CREATE INDEX i ON t (a NULLS FIRST)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 5)").unwrap();
        conn.execute("INSERT INTO t VALUES (2, NULL)").unwrap();
        conn.execute("INSERT INTO t VALUES (3, 1)").unwrap();

        // Store the index SQL that an older tursopg wrote for `CREATE INDEX i ON t (a)`. The index
        // itself is built with NULLs first, as that version built it.
        conn.inner()
            .prepare_engine_schema_statement(
                "UPDATE sqlite_schema SET sql = 'CREATE INDEX __turso_ns2200_i ON __turso_ns2200_t (a)' WHERE name = '__turso_ns2200_i'",
            )
            .unwrap()
            .run_ignore_rows()
            .unwrap();
    }

    let db = db.reopen();
    let conn = db.connect_postgres();
    let rows = conn
        .inner()
        .prepare_engine_schema_statement(
            "SELECT sql FROM sqlite_schema WHERE name = '__turso_ns2200_i'",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![Value::build_text(
            "CREATE INDEX __turso_ns2200_i ON __turso_ns2200_t (a)"
        )]]
    );

    let rows = conn
        .prepare("SELECT indexdef FROM pg_indexes WHERE indexname = 'i'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![Value::build_text(
            "CREATE INDEX i ON public.t USING btree (a NULLS FIRST)"
        )]]
    );

    let rows = conn
        .prepare("SELECT a FROM t ORDER BY a NULLS FIRST")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Value::Null],
            vec![Value::from_i64(1)],
            vec![Value::from_i64(5)],
        ]
    );

    let rows = conn
        .prepare("SELECT a FROM t ORDER BY a")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Value::from_i64(1)],
            vec![Value::from_i64(5)],
            vec![Value::Null],
        ]
    );
}

/// Turso's and the frontend's internal tables fail like missing tables, for every role.
/// A stored catalog table is not one of them: statements read it through an overlay.
#[test]
fn statement_cannot_name_a_table_that_the_engine_keeps_for_itself() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE reader").unwrap();
    conn.execute("CREATE TABLE t (a int)").unwrap();

    for role in ["postgres", "reader"] {
        conn.execute(format!("SET ROLE {role}")).unwrap();
        for sql in [
            "SELECT * FROM pg_catalog.__turso_internal_authid",
            "SELECT rolname FROM pg_catalog.__turso_internal_authid",
            "SELECT count(*) FROM pg_catalog.__turso_internal_authid",
            "SELECT 1 FROM t, pg_catalog.__turso_internal_authid",
            "SELECT (SELECT count(*) FROM pg_catalog.__turso_internal_authid)",
            "INSERT INTO pg_catalog.__turso_internal_authid DEFAULT VALUES",
            "UPDATE pg_catalog.__turso_internal_authid SET rolname = 'x'",
            "DELETE FROM pg_catalog.__turso_internal_authid",
            "TRUNCATE pg_catalog.__turso_internal_authid",
            "DROP TABLE pg_catalog.__turso_internal_authid",
            "CREATE INDEX i ON pg_catalog.__turso_internal_authid (rolname)",
            "ALTER TABLE pg_catalog.__turso_internal_authid ADD COLUMN c int",
        ] {
            let error = conn.execute(sql).unwrap_err();
            assert_eq!(
                (error.sqlstate, error.message.as_str()),
                (
                    "42P01",
                    "relation \"pg_catalog.__turso_internal_authid\" does not exist"
                ),
                "{role}: {sql}"
            );
        }
        // Core's schema table fails the same way.
        for (sql, relation) in [
            ("SELECT * FROM sqlite_master", "sqlite_master"),
            ("SELECT name FROM sqlite_schema", "sqlite_schema"),
            ("SELECT count(*) FROM sqlite_schema", "sqlite_schema"),
            (
                "SELECT * FROM pg_catalog.sqlite_master",
                "pg_catalog.sqlite_master",
            ),
            (
                "SELECT count(*) FROM sqlite_temp_master",
                "sqlite_temp_master",
            ),
            ("DELETE FROM sqlite_schema", "sqlite_schema"),
            ("DROP TABLE sqlite_schema", "sqlite_schema"),
        ] {
            let error = conn.execute(sql).unwrap_err();
            assert_eq!(
                (error.sqlstate, error.message.as_str()),
                (
                    "42P01",
                    format!("relation \"{relation}\" does not exist").as_str()
                ),
                "{role}: {sql}"
            );
        }
        // The name lookup decides, not the text: a string with such a name is just a string.
        let rows = conn
            .prepare("SELECT 'sqlite_master'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![Value::build_text("sqlite_master")]],
            "{role}"
        );
    }

    conn.execute("RESET ROLE").unwrap();
    let mut stored = conn
        .inner()
        .prepare_internal("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .unwrap();
    let stored: Vec<String> = stored
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].to_string())
        .collect();
    assert!(stored.iter().any(|name| name == "pg_namespace"));
    assert!(stored.iter().any(|name| name == "__turso_internal_authid"));
    for name in stored.iter().filter(|name| !name.starts_with("__turso_ns")) {
        let result = conn.execute(format!("SELECT count(*) FROM pg_catalog.{name}"));
        if name.starts_with("pg_") {
            result.unwrap_or_else(|error| panic!("{name}: {}", error.message));
        } else {
            assert_eq!(result.unwrap_err().sqlstate, "42P01", "{name}");
        }
    }
}
