//! The index of a PRIMARY KEY or UNIQUE constraint when the dialect names it
//! after its constraint ([ConstraintIndexName::OfConstraint]).

use std::sync::Arc;
use turso_core::dialect::{ConstraintIndexName, Dialect, DialectFacts, SchemaFacts, SQLITE_FACTS};
use turso_core::security::roles::SessionRole;
use turso_core::storage::database::DatabaseFile;
use turso_core::{
    ast, ConnectOpts, Connection, Database, MemoryIO, OpenFlags, OpenOptions, Result, Value, IO,
};

/// SQLite, but the index of a constraint has the name of the constraint, and
/// the database has namespaces.
struct NamesIndexAfterConstraint {
    catalog: NotesIndexNames,
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for NamesIndexAfterConstraint {
    fn name(&self) -> &'static str {
        "constraint-index-name-test"
    }

    /// SQLite has no ALTER TABLE ADD CONSTRAINT. A frontend makes the tree
    /// of that statement from its own syntax, as this function does for one
    /// statement.
    fn parse(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        if sql != ADD_UNIQUE {
            return turso_sqlite::SqliteDialect.parse_internal(sql);
        }
        let constraint = ast::NamedTableConstraint {
            name: Some(ast::Name::exact("t_b_key".to_string())),
            constraint: ast::TableConstraint::Unique {
                columns: vec![ast::SortedColumn {
                    expr: Box::new(ast::Expr::Id(ast::Name::exact("b".to_string()))),
                    order: None,
                    nulls: None,
                }],
                conflict_clause: None,
            },
        };
        let statement = ast::Stmt::AlterTable(ast::AlterTable {
            name: ast::QualifiedName {
                namespace: None,
                name: ast::Name::exact("t".to_string()),
                alias: None,
            },
            body: ast::AlterTableBody::AddConstraint(constraint),
        });
        Ok((Some(ast::Cmd::Stmt(statement)), sql.len()))
    }

    fn catalog(&self) -> &dyn turso_core::Catalog {
        &self.catalog
    }

    fn facts(&self) -> &DialectFacts {
        const FACTS: DialectFacts = DialectFacts {
            schema: SchemaFacts {
                supports_namespaces: true,
                constraint_index_name: ConstraintIndexName::OfConstraint,
                ..SQLITE_FACTS.schema
            },
            ..SQLITE_FACTS
        };
        &FACTS
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for NamesIndexAfterConstraint {
    /// A table of the stored schema gets the answers of this dialect.
    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<turso_core::schema::BTreeTable> {
        turso_core::schema::BTreeTable::from_stored_sql(self, sql, root_page, true)
    }
}

/// The statement that [NamesIndexAfterConstraint::parse] knows.
const ADD_UNIQUE: &str = "ALTER TABLE t ADD CONSTRAINT t_b_key UNIQUE (b)";

/// The id that [NotesIndexNames] gives a new namespace.
const NAMESPACE_ID: i64 = 16384;

/// What a catalog learns about the indexes of constraints: `create <name>`
/// for each index of a new table or a new constraint, and
/// `rename <old> to <new>` for each index that a table rename renames.
type IndexNotes = Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>;

/// The catalog of SQLite, which stores no namespaces. This catalog gives a
/// new namespace its id and stores nothing, so the namespace lives as long as
/// the database is open. It notes the index names that the engine gives it,
/// as a frontend catalog stores them.
struct NotesIndexNames {
    notes: IndexNotes,
}

#[turso_macros::delegate(to = turso_core::SqliteCatalog)]
impl turso_core::Catalog for NotesIndexNames {
    fn emit(
        &self,
        program: &mut turso_core::ProgramBuilder,
        ctx: &turso_core::CmdContext<'_>,
        cmd: &turso_core::CatalogCmd<'_>,
    ) -> Result<()> {
        let mut notes = self.notes.lock().unwrap();
        match cmd {
            turso_core::CatalogCmd::CreateSchema(schema) => {
                program.emit_insn(turso_core::vdbe::insn::Insn::Integer {
                    dest: schema.id_reg,
                    value: NAMESPACE_ID,
                });
                return Ok(());
            }
            turso_core::CatalogCmd::CreateTable(table) => {
                for index in table.automatic_indexes {
                    notes.insert(format!("create {}", index.name));
                }
            }
            turso_core::CatalogCmd::AddConstraint(constraint) => {
                if let Some(index) = constraint.automatic_index {
                    notes.insert(format!("create {}", index.name));
                }
            }
            turso_core::CatalogCmd::RenameTable(table) => {
                for (old_name, new_name) in table.renamed_automatic_indexes() {
                    notes.insert(format!("rename {old_name} to {new_name}"));
                }
            }
            _ => {}
        }
        drop(notes);
        turso_core::SqliteCatalog.emit(program, ctx, cmd)
    }
}

fn open(io: &Arc<dyn IO>, path: &str) -> Arc<Connection> {
    open_with_notes(io, path).0
}

/// A connection, and what the catalog of its database notes.
fn open_with_notes(io: &Arc<dyn IO>, path: &str) -> (Arc<Connection>, IndexNotes) {
    let notes = IndexNotes::default();
    let dialect = NamesIndexAfterConstraint {
        catalog: NotesIndexNames {
            notes: notes.clone(),
        },
    };
    let file = io.open_file(path, OpenFlags::Create, true).unwrap();
    let options = OpenOptions::new(Arc::new(dialect)).storage(Arc::new(DatabaseFile::new(file)));
    let conn = Database::open(io.clone(), path, options)
        .unwrap()
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (conn, notes)
}

/// The notes of a catalog, in order.
fn noted(notes: &IndexNotes) -> Vec<String> {
    notes.lock().unwrap().iter().cloned().collect()
}

/// Each row of `sql` as text, with `|` between the columns.
#[track_caller]
fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    let rows = conn
        .prepare(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .run_collect_rows()
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_string(),
                    Value::Text(text) => text.as_str().to_string(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

/// The names of the index rows of the schema table, in the order of the table.
#[track_caller]
fn index_rows(conn: &Arc<Connection>) -> Vec<String> {
    rows(
        conn,
        "SELECT name, tbl_name, sql FROM sqlite_schema WHERE type = 'index' ORDER BY rowid",
    )
}

/// The step of the plan of `sql`.
#[track_caller]
fn plan(conn: &Arc<Connection>, sql: &str) -> String {
    let steps = rows(conn, &format!("EXPLAIN QUERY PLAN {sql}"));
    let [step] = steps.as_slice() else {
        panic!("{sql}: the plan is {steps:?}");
    };
    step.rsplit('|').next().unwrap().to_string()
}

#[track_caller]
fn assert_sound(conn: &Arc<Connection>) {
    assert_eq!(rows(conn, "PRAGMA integrity_check"), ["ok"]);
}

/// The schema row of the index has the name of the constraint, and a reopened
/// database finds the index of each constraint by that name.
#[test]
fn the_index_of_a_constraint_has_the_name_of_the_constraint() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "constraint-index-name.db";
    let check = |conn: &Arc<Connection>| {
        assert_eq!(
            index_rows(conn),
            ["t_a_key|t|NULL", "t_pkey|t|NULL", "t_c_d_key|t|NULL"]
        );
        assert_eq!(
            plan(conn, "SELECT c FROM t WHERE a = 'a1'"),
            "SEARCH t USING INDEX t_a_key (a=?)"
        );
        assert_eq!(
            plan(conn, "SELECT c FROM t WHERE b = 'b1'"),
            "SEARCH t USING INDEX t_pkey (b=?)"
        );
        assert_eq!(
            plan(conn, "SELECT a FROM t WHERE c = 1 AND d = 2"),
            "SEARCH t USING INDEX t_c_d_key (c=? AND d=?)"
        );
        assert_eq!(rows(conn, "SELECT c FROM t WHERE a = 'a1'"), ["1"]);
        assert_eq!(rows(conn, "SELECT c FROM t WHERE b = 'b2'"), ["3"]);
        assert_eq!(rows(conn, "SELECT a FROM t WHERE c = 3 AND d = 4"), ["a2"]);
        assert_eq!(
            rows(
                conn,
                "SELECT name, origin FROM pragma_index_list('t') ORDER BY name"
            ),
            ["t_a_key|u", "t_c_d_key|u", "t_pkey|pk"]
        );
        assert_sound(conn);
    };
    {
        let conn = open(&io, path);
        conn.execute(
            "CREATE TABLE t (a TEXT CONSTRAINT t_a_key UNIQUE, \
             b TEXT CONSTRAINT t_pkey PRIMARY KEY, c INT, d INT, \
             CONSTRAINT t_c_d_key UNIQUE (c, d))",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES ('a1', 'b1', 1, 2), ('a2', 'b2', 3, 4)")
            .unwrap();
        check(&conn);
        conn.close().unwrap();
    }
    check(&open(&io, path));
}

/// The load does not use the order of the schema rows. Here the constraint of
/// two columns is first in the table, and its schema row is second.
#[test]
fn the_load_finds_the_index_of_a_constraint_by_name() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "constraint-index-order.db";
    let check = |conn: &Arc<Connection>| {
        assert_eq!(index_rows(conn), ["one|t|NULL", "two|t|NULL"]);
        assert_eq!(
            plan(conn, "SELECT b FROM t WHERE a = 1"),
            "SEARCH t USING INDEX one (a=?)"
        );
        assert_eq!(
            plan(conn, "SELECT c FROM t WHERE b = 2 AND c = 3"),
            "SEARCH t USING COVERING INDEX two (b=? AND c=?)"
        );
        assert_eq!(rows(conn, "SELECT b FROM t WHERE a = 1"), ["2"]);
        assert_eq!(rows(conn, "SELECT a FROM t WHERE b = 5 AND c = 6"), ["4"]);
        assert_sound(conn);
    };
    {
        let conn = open(&io, path);
        conn.execute(
            "CREATE TABLE t (a INT, b INT, c INT, \
             CONSTRAINT two UNIQUE (b, c), CONSTRAINT one UNIQUE (a))",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 2, 3), (4, 5, 6)")
            .unwrap();
        check(&conn);
        conn.close().unwrap();
    }
    check(&open(&io, path));
}

/// The index that ALTER TABLE ADD CONSTRAINT makes has the name of the new
/// constraint.
#[test]
fn the_index_of_an_added_constraint_has_the_name_of_the_constraint() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "constraint-index-added.db";
    let check = |conn: &Arc<Connection>| {
        assert_eq!(index_rows(conn), ["t_pkey|t|NULL", "t_b_key|t|NULL"]);
        assert_eq!(
            plan(conn, "SELECT a FROM t WHERE b = 2"),
            "SEARCH t USING INDEX t_b_key (b=?)"
        );
        assert_eq!(rows(conn, "SELECT a FROM t WHERE b = 2"), ["x"]);
        assert!(conn.execute("INSERT INTO t VALUES ('z', 2)").is_err());
        assert_sound(conn);
    };
    {
        let (conn, notes) = open_with_notes(&io, path);
        conn.execute("CREATE TABLE t (a TEXT CONSTRAINT t_pkey PRIMARY KEY, b INT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('x', 2), ('y', 3)")
            .unwrap();
        conn.execute(ADD_UNIQUE).unwrap();
        assert_eq!(noted(&notes), ["create t_b_key", "create t_pkey"]);
        check(&conn);
        conn.close().unwrap();
    }
    check(&open(&io, path));
}

/// The index keeps its name when its table gets a new name. A constraint can
/// have a name that SQLite gives an index, and that name does not follow the
/// table.
#[test]
fn the_index_keeps_its_name_when_its_table_is_renamed() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "constraint-index-rename.db";
    let check = |conn: &Arc<Connection>| {
        assert_eq!(
            index_rows(conn),
            ["t_pkey|u|NULL", "sqlite_autoindex_t_1|u|NULL"]
        );
        assert_eq!(
            plan(conn, "SELECT b FROM u WHERE a = 'x'"),
            "SEARCH u USING INDEX t_pkey (a=?)"
        );
        assert_eq!(
            plan(conn, "SELECT a FROM u WHERE b = 2"),
            "SEARCH u USING INDEX sqlite_autoindex_t_1 (b=?)"
        );
        assert_eq!(rows(conn, "SELECT a FROM u WHERE b = 2"), ["x"]);
        assert_sound(conn);
    };
    {
        let (conn, notes) = open_with_notes(&io, path);
        conn.execute(
            "CREATE TABLE t (a TEXT CONSTRAINT t_pkey PRIMARY KEY, \
             b INT CONSTRAINT sqlite_autoindex_t_1 UNIQUE)",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES ('x', 2)").unwrap();
        conn.execute("ALTER TABLE t RENAME TO u").unwrap();
        // The catalog learns of no renamed index.
        assert_eq!(
            noted(&notes),
            ["create sqlite_autoindex_t_1", "create t_pkey"]
        );
        check(&conn);
        conn.close().unwrap();
    }
    check(&open(&io, path));
}

/// In a namespace, the schema row has the name of the constraint with the id
/// of the namespace, as the row of an index of CREATE INDEX has. The schema
/// has the index under the name of the constraint. The catalog of the test
/// does not store the namespace, so the test does not open the database again.
/// CREATE INDEX loads the schema rows of the table again.
#[test]
fn the_index_of_a_constraint_in_a_namespace_has_the_name_of_the_constraint() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let (conn, notes) = open_with_notes(&io, "constraint-index-namespace.db");
    conn.create_namespace("app").unwrap();
    conn.execute("CREATE TABLE app.t (a INT CONSTRAINT t_a_key UNIQUE, b INT)")
        .unwrap();
    conn.execute("CREATE INDEX app.t_b ON t (b)").unwrap();
    conn.execute("INSERT INTO app.t VALUES (1, 2)").unwrap();

    assert_eq!(
        rows(
            &conn,
            "SELECT name, tbl_name FROM sqlite_schema WHERE type = 'index' ORDER BY rowid"
        ),
        [
            "__turso_ns16384_t_a_key|__turso_ns16384_t",
            "__turso_ns16384_t_b|__turso_ns16384_t"
        ]
    );
    assert_eq!(
        plan(&conn, "SELECT b FROM app.t WHERE a = 1"),
        "SEARCH t USING INDEX t_a_key (a=?)"
    );
    assert_eq!(rows(&conn, "SELECT b FROM app.t WHERE a = 1"), ["2"]);
    // The catalog gets the name that the index has in its namespace, as it
    // gets the name of the index of CREATE INDEX.
    assert_eq!(noted(&notes), ["create t_a_key"]);
    assert_sound(&conn);
}

/// ALTER TABLE ADD COLUMN stores new text for the table. The text keeps the
/// name of a UNIQUE constraint in the definition of a column, so the load
/// finds the index of the constraint again.
#[test]
fn the_index_of_a_column_constraint_is_found_after_alter_table() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "constraint-index-alter.db";
    let check = |conn: &Arc<Connection>| {
        assert_eq!(index_rows(conn), ["t_a_key|t|NULL"]);
        assert_eq!(
            plan(conn, "SELECT b FROM t WHERE a = 'x'"),
            "SEARCH t USING INDEX t_a_key (a=?)"
        );
        assert_eq!(rows(conn, "SELECT b FROM t WHERE a = 'x'"), ["1"]);
        assert_sound(conn);
    };
    {
        let conn = open(&io, path);
        conn.execute("CREATE TABLE t (a TEXT CONSTRAINT t_a_key UNIQUE, b INT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('x', 1)").unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN c").unwrap();
        check(&conn);
        conn.close().unwrap();
    }
    check(&open(&io, path));
}
