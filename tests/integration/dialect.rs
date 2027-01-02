use std::sync::Arc;
use turso_core::ast::Cmd;
use turso_core::ast::CreateTableBody;
use turso_core::ast::Expr;
use turso_core::ast::QualifiedName;
use turso_core::ast::Stmt;
use turso_core::dialect::*;
use turso_core::function::ScalarFunc;
use turso_core::function::WindowFunc;
use turso_core::io::PlatformIO;
use turso_core::native_ext::VirtualTable;
use turso_core::native_ext::VirtualTableCursor;
use turso_core::native_ext::VirtualTableModule;
use turso_core::schema::stored_text::StoredDefinition;
use turso_core::schema::BTreeTable;
use turso_core::security::roles::SessionRole;
use turso_core::storage::database::DatabaseFile;
use turso_core::sync::atomic::AtomicUsize;
use turso_core::sync::atomic::Ordering;
use turso_core::types::IOResultOr;
use turso_core::vdbe::Register;
use turso_core::ConnectOpts;
use turso_core::Connection;
use turso_core::Database;
use turso_core::DatabaseOpts;
use turso_core::DialectErrorType;
use turso_core::Func;
use turso_core::IOResult;
use turso_core::LimboError;
use turso_core::MemoryIO;
use turso_core::Numeric;
use turso_core::OpenFlags;
use turso_core::OpenOptions;
use turso_core::Result;
use turso_core::StatementStatusCounter;
use turso_core::Value;
use turso_core::ValueRef;
use turso_core::IO;
use turso_ext::ConstraintInfo;
use turso_ext::ConstraintUsage;
use turso_ext::IndexInfo;
use turso_ext::OrderByInfo;
use turso_ext::ResultCode;
use turso_ext::VTabKind;
use turso_sqlite::SqliteDialect;

/// A dialect that counts schema-row parses and strips a `/* test */ `
/// marker before delegating to SQLite parsing, mirroring how a frontend
/// dialect recognizes its own stored text and falls back to SQLite for
/// unmarked rows.
#[derive(Default)]
struct TestDialect {
    parse_calls: AtomicUsize,
    statement_parse_calls: AtomicUsize,
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for TestDialect {
    fn name(&self) -> &'static str {
        "test"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        self.statement_parse_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(sql) = sql.strip_prefix("test: ") {
            let (cmd, offset) = SqliteDialect.parse_internal(sql)?;
            Ok((cmd, "test: ".len() + offset))
        } else {
            SqliteDialect.parse_internal(sql)
        }
    }

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        if name.eq_ignore_ascii_case("nvl") {
            return turso_core::dialect::resolve_builtin_function("coalesce", arg_count);
        }
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        options.native_module(
            "test_catalog",
            VTabKind::TableValuedFunction,
            TestCatalogTable,
        )
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for TestDialect {
    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        self.parse_calls.fetch_add(1, Ordering::SeqCst);
        let sql = sql.strip_prefix("/* test */ ").unwrap_or(sql);
        turso_core::schema::BTreeTable::from_stored_sql(self, sql, root_page, false)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        let sql = sql.strip_prefix("/* test */ ").unwrap_or(sql);
        turso_core::dialect::parse_table_sql_ast(self, sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        let sql = sql.strip_prefix("/* test */ ").unwrap_or(sql);
        turso_core::dialect::table_sql_for_replay(self, sql)
    }

    fn format_table_sql(
        &self,
        input: &str,
        _tbl_name: &QualifiedName,
        _body: &CreateTableBody,
    ) -> Result<String> {
        Ok(format!("/* test */ {input}"))
    }

    fn format_rewritten_table_sql(
        &self,
        stmt: &turso_core::ast::Stmt,
    ) -> turso_core::Result<String> {
        turso_core::dialect::format_rewritten_table_sql(self, stmt)
    }
}

/// Stores table definitions in syntax that SQLite cannot parse and always
/// adds its marker, so replay tests detect repeated storage formatting.
struct StrictTestDialect;

impl StrictTestDialect {
    const PREFIX: &'static str = "strict: ";
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for StrictTestDialect {
    fn name(&self) -> &'static str {
        "strict-test"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for StrictTestDialect {
    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        let sql = sql.strip_prefix(Self::PREFIX).unwrap_or(sql);
        turso_core::schema::BTreeTable::from_stored_sql(self, sql, root_page, false)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        let sql = sql.strip_prefix(Self::PREFIX).unwrap_or(sql);
        turso_core::dialect::parse_table_sql_ast(self, sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        let sql = sql.strip_prefix(Self::PREFIX).unwrap_or(sql);
        turso_core::dialect::table_sql_for_replay(self, sql)
    }

    fn format_table_sql(
        &self,
        input: &str,
        _tbl_name: &QualifiedName,
        _body: &CreateTableBody,
    ) -> Result<String> {
        Ok(format!("{}{input}", Self::PREFIX))
    }

    fn format_rewritten_table_sql(
        &self,
        stmt: &turso_core::ast::Stmt,
    ) -> turso_core::Result<String> {
        turso_core::dialect::format_rewritten_table_sql(self, stmt)
    }
}

/// A one-row catalog table installed by [`TestDialect`],
/// standing in for a frontend catalog surface like `pg_class`.
#[derive(Debug)]
struct TestCatalogTable;

impl VirtualTableModule for TestCatalogTable {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok("CREATE TABLE test_catalog (value INTEGER)".to_string())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(Self)
    }
}

impl VirtualTable for TestCatalogTable {
    type Cursor = TestCatalogCursor;

    fn open(&self, _conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(TestCatalogCursor { row: 0 })
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        Ok(IndexInfo {
            idx_num: 0,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: 1.0,
            estimated_rows: 1,
            constraint_usages: constraints
                .iter()
                .map(|_| ConstraintUsage {
                    argv_index: None,
                    omit: false,
                })
                .collect(),
        })
    }
}

struct TestCatalogCursor {
    row: usize,
}

impl VirtualTableCursor for TestCatalogCursor {
    fn filter(
        &mut self,
        _args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> IOResultOr<bool> {
        self.row = 0;
        Ok(IOResult::Done(true))
    }

    fn next(&mut self) -> IOResultOr<bool> {
        self.row += 1;
        Ok(IOResult::Done(self.row < 1))
    }

    fn rowid(&self) -> i64 {
        self.row as i64
    }

    fn column(&mut self, column: usize) -> IOResultOr<Value> {
        Ok(IOResult::Done(match column {
            0 => Value::from_i64(42),
            _ => Value::Null,
        }))
    }
}

fn open_db(io: &Arc<dyn IO>, path: &str, dialect: Arc<dyn Dialect>) -> Result<Arc<Database>> {
    let file = io.open_file(path, OpenFlags::Create, true)?;
    let db_file = Arc::new(DatabaseFile::new(file));
    Database::open(io.clone(), path, OpenOptions::new(dialect).storage(db_file))
}

#[test]
fn schema_load_routes_through_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    {
        let db = open_db(&io, "dialect-load.db", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
        conn.close().unwrap();
    }

    // Reopening the database parses the stored schema row for `t`
    // through the dialect.
    let dialect = Arc::new(TestDialect::default());
    let db = open_db(&io, "dialect-load.db", dialect.clone()).unwrap();
    assert!(dialect.parse_calls.load(Ordering::SeqCst) >= 1);

    // DDL reparses the schema via the ParseSchema opcode, again through
    // the dialect.
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let before = dialect.parse_calls.load(Ordering::SeqCst);
    conn.execute("CREATE TABLE u (y INTEGER)").unwrap();
    assert!(dialect.parse_calls.load(Ordering::SeqCst) > before);

    // Both tables are usable under the dialect.
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("INSERT INTO u VALUES (2)").unwrap();
    conn.close().unwrap();
}

#[test]
fn dialect_parser_is_used_for_reprepare() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let dialect = Arc::new(TestDialect::default());
    let db = open_db(&io, "dialect-reprepare.db", dialect.clone()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let mut stmt = conn.prepare("test: SELECT 42").unwrap();
    conn.set_full_column_names(true);
    let rows = stmt.run_collect_rows().unwrap();

    assert_eq!(rows, vec![vec![Value::from_i64(42)]]);
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 1);
    assert_eq!(dialect.statement_parse_calls.load(Ordering::SeqCst), 2);
    conn.close().unwrap();
}

#[test]
fn dialect_catalog_available_on_every_schema_and_rebuild() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-catalog.db", Arc::new(TestDialect::default())).unwrap();

    let query_catalog = |conn: &Arc<Connection>| -> Vec<Vec<Value>> {
        conn.prepare("SELECT value FROM test_catalog")
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };

    let conn1 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn2 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        query_catalog(&conn1),
        vec![vec![Value::Numeric(Numeric::Integer(42))]]
    );
    assert_eq!(
        query_catalog(&conn2),
        vec![vec![Value::Numeric(Numeric::Integer(42))]]
    );

    // DDL on another connection forces conn1 to rebuild its schema from
    // sqlite_schema; the catalog table must survive because schema
    // construction re-registers it.
    conn2.execute("CREATE TABLE t (x INTEGER)").unwrap();
    assert_eq!(
        query_catalog(&conn1),
        vec![vec![Value::Numeric(Numeric::Integer(42))]]
    );

    conn1.close().unwrap();
    conn2.close().unwrap();
}

#[test]
fn dialect_catalog_cannot_be_dropped() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(
        &io,
        "dialect-catalog-drop.db",
        Arc::new(TestDialect::default()),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let error = conn.execute("DROP TABLE test_catalog").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("table test_catalog may not be dropped"),
        "unexpected error: {error}"
    );

    let new_conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for catalog_conn in [&conn, &new_conn] {
        let rows = catalog_conn
            .prepare("SELECT value FROM test_catalog")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![Value::from_i64(42)]]);
    }
    conn.close().unwrap();
    new_conn.close().unwrap();
}

#[test]
fn dialect_catalog_survives_mvcc_recovery() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "dialect-catalog-mvcc-recovery.db";

    {
        let db = open_db(&io, path, Arc::new(TestDialect::default())).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
        conn.close().unwrap();
    }

    let db = open_db(&io, path, Arc::new(TestDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let rows = conn
        .prepare("SELECT value FROM test_catalog")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(42)]]);
    conn.close().unwrap();
}

/// The replay of the logical log parses each stored table a fixed number of times, however
/// many transactions of the log change the schema.
#[test]
fn log_replay_does_not_parse_every_table_for_each_schema_change() {
    const TABLES: usize = 30;
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "dialect-replay-parses.db";
    {
        let db = open_db(&io, path, Arc::new(TestDialect::default())).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        for i in 0..TABLES {
            conn.execute(format!("CREATE TABLE t{i} (x UNIQUE)"))
                .unwrap();
            conn.execute(format!("INSERT INTO t{i} VALUES (1), (2)"))
                .unwrap();
        }
        conn.close().unwrap();
    }

    let dialect = Arc::new(TestDialect::default());
    let db = open_db(&io, path, dialect.clone()).unwrap();
    let parses = dialect.parse_calls.load(Ordering::SeqCst);
    // One parse for the order of the keys of the table's index, and one for the schema of
    // the database. The 10 more are for the internal tables that the engine makes.
    assert!(
        parses <= 2 * TABLES + 10,
        "the open parsed {parses} stored tables"
    );
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let rows = conn
        .prepare("SELECT x FROM t7 WHERE x = 2")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(2)]]);
    conn.close().unwrap();
}

#[test]
fn dialect_catalog_available_in_initialized_temp_schema() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(
        &io,
        "dialect-catalog-temp.db",
        Arc::new(TestDialect::default()),
    )
    .unwrap();

    for temp_store in ["MEMORY", "FILE"] {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(format!("PRAGMA temp_store = {temp_store}"))
            .unwrap();
        conn.execute("CREATE TEMP TABLE t (x INTEGER)").unwrap();
        let rows = conn
            .prepare("SELECT value FROM temp.test_catalog")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![Value::from_i64(42)]]);
        conn.close().unwrap();
    }
}

#[test]
fn create_table_stores_dialect_formatted_sql() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    {
        let dialect = Arc::new(TestDialect::default());
        let db = open_db(&io, "dialect-store.db", dialect).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // A frontend prepares its translated AST while supplying the
        // original statement text.
        let input = "CREATE TABLE t (x INTEGER)";
        let stmt = match turso_core::dialect::parse_statement(&SqliteDialect, input)
            .unwrap()
            .unwrap()
        {
            Cmd::Stmt(stmt) => stmt,
            other => panic!("unexpected command: {other:?}"),
        };
        conn.prepare_translated_stmt(stmt, input)
            .unwrap()
            .run_ignore_rows()
            .unwrap();

        // The stored schema row carries the dialect marker and the
        // original text.
        let rows = conn
            .prepare("SELECT sql FROM sqlite_schema WHERE name = 't'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows.len(), 1);
        let stored = rows[0][0].to_string();
        assert_eq!(stored.trim_matches('\''), format!("/* test */ {input}"));
        conn.close().unwrap();
    }

    // Round-trip: reopening parses the marked row back through the
    // dialect and the table stays usable.
    let dialect = Arc::new(TestDialect::default());
    let db = open_db(&io, "dialect-store.db", dialect.clone()).unwrap();
    assert!(dialect.parse_calls.load(Ordering::SeqCst) >= 1);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let rows = conn
        .prepare("SELECT x FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    conn.close().unwrap();
}

/// A dialect that resolves no functions at all, proving the dialect —
/// not the engine — owns the function name surface of user SQL.
struct NoFunctionsDialect;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for NoFunctionsDialect {
    fn name(&self) -> &'static str {
        "nofuncs"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn resolve_function(&self, _name: &str, _arg_count: usize) -> Result<Option<Func>> {
        Ok(None)
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for NoFunctionsDialect {
    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        turso_core::schema::BTreeTable::from_stored_sql(self, sql, root_page, false)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        turso_core::dialect::parse_table_sql_ast(self, sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        turso_core::dialect::table_sql_for_replay(self, sql)
    }

    fn format_table_sql(
        &self,
        _input: &str,
        tbl_name: &QualifiedName,
        body: &CreateTableBody,
    ) -> Result<String> {
        Ok(format!(
            "CREATE TABLE {} {}",
            tbl_name.name.as_ident(),
            body
        ))
    }

    fn format_rewritten_table_sql(
        &self,
        stmt: &turso_core::ast::Stmt,
    ) -> turso_core::Result<String> {
        turso_core::dialect::format_rewritten_table_sql(self, stmt)
    }
}

/// A dialect that resolves the built-in names but runs `upper` its own
/// way, as a frontend does for a built-in whose behavior differs in its
/// dialect.
struct ShoutingUpperDialect;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for ShoutingUpperDialect {
    fn name(&self) -> &'static str {
        "shouting"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }

    fn call_scalar(
        &self,
        context: &ScalarFuncContext<'_>,
        func: &ScalarFunc,
        args: &[Register],
    ) -> Result<Value> {
        let value = turso_core::dialect::call_builtin_scalar(context, func, args)?;
        if !matches!(func, ScalarFunc::Upper) {
            return Ok(value);
        }
        Ok(Value::build_text(format!("{value}!")))
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for ShoutingUpperDialect {
    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        turso_core::schema::BTreeTable::from_stored_sql(self, sql, root_page, false)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        turso_core::dialect::parse_table_sql_ast(self, sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        turso_core::dialect::table_sql_for_replay(self, sql)
    }

    fn format_table_sql(
        &self,
        _input: &str,
        tbl_name: &QualifiedName,
        body: &CreateTableBody,
    ) -> Result<String> {
        turso_core::dialect::format_table_sql(tbl_name, body)
    }

    fn format_rewritten_table_sql(
        &self,
        stmt: &turso_core::ast::Stmt,
    ) -> turso_core::Result<String> {
        turso_core::dialect::format_rewritten_table_sql(self, stmt)
    }
}

#[test]
fn dialect_owns_builtin_scalar_function_behavior() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-shouting.db", Arc::new(ShoutingUpperDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE t (s TEXT)").unwrap();
    conn.execute("INSERT INTO t VALUES ('hi')").unwrap();
    let rows = conn
        .prepare("SELECT upper(s), lower('ABC'), abs(-7) FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::build_text("HI!"),
            Value::build_text("abc"),
            Value::from_i64(7),
        ]]
    );
    conn.close().unwrap();
}

#[test]
fn dialect_resolves_builtin_functions() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-funcs.db", Arc::new(TestDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Built-ins resolve because the dialect composes with the
    // shared table.
    let rows = conn
        .prepare("SELECT abs(-7)")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::Numeric(Numeric::Integer(7))]]);

    // Unknown names still error.
    let err = conn.prepare("SELECT no_such_function(1)").unwrap_err();
    assert!(err.to_string().contains("no such function"));
    conn.close().unwrap();
}

#[test]
fn dialect_function_alias_preserves_outer_join() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(
        &io,
        "dialect-outer-join.db",
        Arc::new(TestDialect::default()),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE lhs (id INTEGER)").unwrap();
    conn.execute("CREATE TABLE rhs (id INTEGER, value INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO lhs VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO rhs VALUES (1, 0)").unwrap();

    let rows = conn
        .prepare(
            "SELECT lhs.id FROM lhs LEFT JOIN rhs ON rhs.id = lhs.id \
             WHERE nvl(rhs.value, 1) = 1 ORDER BY lhs.id",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(2)]]);
    conn.close().unwrap();
}

#[test]
fn dialect_owns_the_function_surface() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-nofuncs.db", Arc::new(NoFunctionsDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Function-free SQL works, including DDL (whose internal helper
    // statements resolve with SQLite semantics regardless of dialect).
    conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
    conn.execute("INSERT INTO t VALUES (-7)").unwrap();

    // A SQLite built-in is not part of this dialect's surface.
    let err = conn.prepare("SELECT abs(x) FROM t").unwrap_err();
    assert!(
        err.to_string().contains("no such function"),
        "unexpected error: {err}"
    );
    conn.close().unwrap();
}

#[test]
fn cdc_generated_functions_bypass_the_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-cdc.db", Arc::new(NoFunctionsDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
    conn.execute("PRAGMA capture_data_changes_conn('full')")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (7)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (8)").unwrap();
    conn.execute("COMMIT").unwrap();

    let rows = conn
        .prepare(
            "SELECT change_type, table_name, id, change_txn_id \
             FROM turso_cdc ORDER BY change_id",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][0], Value::from_i64(1));
    assert_eq!(rows[0][1], Value::build_text("t"));
    assert_eq!(rows[0][2], Value::from_i64(1));
    assert_eq!(rows[1][0], Value::from_i64(2));
    assert_eq!(rows[1][1], Value::Null);
    assert_eq!(rows[1][2], Value::Null);
    assert_eq!(rows[0][3], rows[1][3]);
    assert_eq!(rows[2][0], Value::from_i64(1));
    assert_eq!(rows[2][1], Value::build_text("t"));
    assert_eq!(rows[2][2], Value::from_i64(2));
    assert_eq!(rows[3][0], Value::from_i64(2));
    assert_eq!(rows[3][1], Value::Null);
    assert_eq!(rows[3][2], Value::Null);
    assert_eq!(rows[2][3], rows[3][3]);
    conn.close().unwrap();
}

#[test]
fn alter_table_rewrites_dialect_formatted_sql() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-alter-table.db", Arc::new(StrictTestDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
    conn.execute("ALTER TABLE t RENAME TO u").unwrap();

    let rows = conn
        .prepare("SELECT sql FROM sqlite_schema WHERE name = 'u'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][0].to_string().trim_matches('\''),
        "strict: CREATE TABLE u (x INTEGER)"
    );
    conn.execute("INSERT INTO u VALUES (1)").unwrap();
    conn.close().unwrap();
}

#[test]
fn alter_table_rename_column_decodes_dialect_formatted_sql() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-alter-column.db", Arc::new(StrictTestDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
    conn.execute("ALTER TABLE t RENAME COLUMN x TO y").unwrap();

    let rows = conn
        .prepare("SELECT sql FROM sqlite_schema WHERE name = 't'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][0].to_string().trim_matches('\''),
        "strict: CREATE TABLE t (y INTEGER)"
    );
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(
        conn.prepare("SELECT y FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(1)]]
    );
    conn.close().unwrap();
}

/// ALTER TABLE lets the dialect edit its own stored text, keeps the result in the
/// schema, and a reopen reads it.
#[test]
fn alter_table_changes_stored_text_that_the_dialect_wrote_through_the_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let open = || {
        open_db(&io, "dialect-own-text.db", Arc::new(OwnTextDialect))
            .unwrap()
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    };
    let stored_sql = |conn: &Arc<Connection>, table: &str| {
        let rows = conn
            .prepare(format!(
                "SELECT sql FROM sqlite_schema WHERE name = '{table}'"
            ))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows.len(), 1, "{table}");
        rows[0][0].to_string().trim_matches('\'').to_string()
    };
    {
        let conn = open();
        conn.execute("CREATE TABLE t (  a  INTEGER,  b  TEXT )")
            .unwrap();
        conn.execute("CREATE TABLE other (  b  TEXT )").unwrap();
        for (alter, table, sql) in [
            (
                "ALTER TABLE t RENAME COLUMN b TO c",
                "t",
                "own text: CREATE TABLE t (  a  INTEGER,  c  TEXT )",
            ),
            (
                "ALTER TABLE t ADD COLUMN d INTEGER",
                "t",
                "own text: CREATE TABLE t (  a  INTEGER,  c  TEXT, d INTEGER )",
            ),
            (
                "ALTER TABLE t RENAME TO u",
                "u",
                "own text: CREATE TABLE u (  a  INTEGER,  c  TEXT, d INTEGER )",
            ),
            (
                "ALTER TABLE u ADD COLUMN e TEXT",
                "u",
                "own text: CREATE TABLE u (  a  INTEGER,  c  TEXT, d INTEGER, e TEXT )",
            ),
        ] {
            conn.execute(alter)
                .unwrap_or_else(|error| panic!("{alter}: {error}"));
            assert_eq!(stored_sql(&conn, table), sql, "{alter}");
        }
        assert_eq!(
            stored_sql(&conn, "other"),
            "own text: CREATE TABLE other (  b  TEXT )"
        );
        let error = conn
            .execute("ALTER TABLE u ALTER COLUMN e TO e INTEGER")
            .unwrap_err();
        assert!(matches!(error, LimboError::NotSupported(_)), "{error}");
        conn.execute("INSERT INTO u VALUES (1, 'x', 2, 'y')")
            .unwrap();
        conn.close().unwrap();
    }
    let conn = open();
    assert_eq!(
        conn.prepare("SELECT a, c, d, e FROM u")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![
            Value::from_i64(1),
            Value::build_text("x"),
            Value::from_i64(2),
            Value::build_text("y")
        ]]
    );
    conn.close().unwrap();
}

/// Stores a table as its CREATE text after a prefix. Edits that text for ALTER TABLE,
/// and refuses the engine's printer.
struct OwnTextDialect;

impl OwnTextDialect {
    const PREFIX: &'static str = "own text: ";
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for OwnTextDialect {
    fn name(&self) -> &'static str {
        "own-text-test"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for OwnTextDialect {
    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        let own = sql.strip_prefix(Self::PREFIX);
        let mut table = BTreeTable::from_stored_sql(self, own.unwrap_or(sql), root_page, false)?;
        if own.is_some() {
            table.stored_definition = StoredDefinition::dialect_text(sql);
        }
        Ok(table)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        let sql = sql.strip_prefix(Self::PREFIX).unwrap_or(sql);
        turso_core::dialect::parse_table_sql_ast(self, sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        let sql = sql.strip_prefix(Self::PREFIX).unwrap_or(sql);
        turso_core::dialect::table_sql_for_replay(self, sql)
    }

    fn format_table_sql(
        &self,
        input: &str,
        _tbl_name: &QualifiedName,
        _body: &CreateTableBody,
    ) -> Result<String> {
        Ok(format!("{}{input}", Self::PREFIX))
    }

    fn format_rewritten_table_sql(&self, _stmt: &Stmt) -> Result<String> {
        Err(LimboError::InternalError(
            "the engine printed a table that the dialect stores in its own syntax".to_string(),
        ))
    }

    fn rewrite_stored_table_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite> {
        let Some(own) = sql.strip_prefix(Self::PREFIX) else {
            return Ok(StoredRewrite::ByEngine);
        };
        let is_table = |table: &str| own.starts_with(&format!("CREATE TABLE {table} "));
        let rewritten = match *change {
            TableChange::RenameTable { from, to } if is_table(from) => own.replacen(from, to, 1),
            TableChange::RenameColumn { table, from, to } if is_table(table) => {
                own.replacen(&format!(" {from} "), &format!(" {to} "), 1)
            }
            TableChange::RenameTable { .. } | TableChange::RenameColumn { .. } => {
                return Ok(StoredRewrite::Unchanged)
            }
            TableChange::Alter { statement, .. } => {
                let (_, column) = statement
                    .split_once("ADD COLUMN ")
                    .expect("the test adds columns only");
                format!("{}, {column} )", own.strip_suffix(" )").unwrap())
            }
        };
        Ok(StoredRewrite::Text(format!("{}{rewritten}", Self::PREFIX)))
    }
}

/// An ALTER TABLE fails when the dialect's new text does not parse, and the old text stays.
#[test]
fn alter_table_does_not_store_text_that_the_dialect_cannot_read() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let open = || {
        open_db(
            &io,
            "dialect-unreadable-rewrite.db",
            Arc::new(UnreadableRewriteDialect),
        )
        .unwrap()
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
    };
    let stored_sql = "SELECT sql FROM sqlite_schema WHERE name = 't'";
    let text = Value::build_text("own text: CREATE TABLE t (  a  INTEGER,  b  TEXT )");
    {
        let conn = open();
        conn.execute("CREATE TABLE t (  a  INTEGER,  b  TEXT )")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
        for alter in [
            "ALTER TABLE t RENAME TO u",
            "ALTER TABLE t RENAME COLUMN b TO c",
            "ALTER TABLE t ADD COLUMN d TEXT",
            "ALTER TABLE t DROP COLUMN b",
        ] {
            assert!(conn.execute(alter).is_err(), "{alter}");
            assert_eq!(first_column(&conn, stored_sql), [text.clone()], "{alter}");
        }
        conn.close().unwrap();
    }
    let conn = open();
    assert_eq!(first_column(&conn, stored_sql), [text]);
    assert_eq!(
        first_column(&conn, "SELECT b FROM t"),
        [Value::build_text("x")]
    );
    conn.close().unwrap();
}

/// [OwnTextDialect], but each edit gives text that does not parse.
struct UnreadableRewriteDialect;

#[turso_macros::delegate(to = OwnTextDialect)]
impl Dialect for UnreadableRewriteDialect {
    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = OwnTextDialect)]
impl turso_core::dialect::StoredSql for UnreadableRewriteDialect {
    fn rewrite_stored_table_sql(
        &self,
        sql: &str,
        _change: &TableChange<'_>,
    ) -> Result<StoredRewrite> {
        Ok(match sql.strip_prefix(OwnTextDialect::PREFIX) {
            Some(_) => StoredRewrite::Text(format!("{}CREATE TABLE", OwnTextDialect::PREFIX)),
            None => StoredRewrite::ByEngine,
        })
    }
}

#[test]
fn registry_rejects_dialect_mismatch() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let _db = open_db(&io, "dialect-mismatch.db", Arc::new(SqliteDialect)).unwrap();

    let err = open_db(&io, "dialect-mismatch.db", Arc::new(TestDialect::default())).unwrap_err();
    assert!(
        err.to_string().contains("already open with dialect"),
        "unexpected error: {err}"
    );
}

#[test]
fn registry_rejects_default_open_of_dialect_database() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let _db = open_db(
        &io,
        "dialect-mismatch-reverse.db",
        Arc::new(TestDialect::default()),
    )
    .unwrap();

    let err = open_db(&io, "dialect-mismatch-reverse.db", Arc::new(SqliteDialect)).unwrap_err();
    assert!(
        err.to_string().contains("already open with dialect"),
        "unexpected error: {err}"
    );
}

#[cfg(feature = "fs")]
#[test]
fn shared_memory_registry_rejects_dialect_mismatch() {
    let name = "dialect-shared-memory-mismatch";
    let _db = Database::open_shared_memory(name, Arc::new(SqliteDialect)).unwrap();

    let err = Database::open_shared_memory(name, Arc::new(TestDialect::default())).unwrap_err();
    assert!(
        err.to_string().contains("already open with dialect"),
        "unexpected error: {err}"
    );
}

#[cfg(all(feature = "fs", not(target_family = "wasm")))]
#[test]
fn vacuum_into_replays_schema_with_source_dialect() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.db");
    let output_path = dir.path().join("output.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io.clone(),
        source_path.to_str().unwrap(),
        OpenFlags::Create,
        DatabaseOpts::new(),
        None,
        Arc::new(StrictTestDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x INTEGER)").unwrap();
    conn.execute("INSERT INTO t VALUES (42)").unwrap();

    conn.execute(format!("VACUUM INTO '{}'", output_path.display()))
        .unwrap();

    let output_db = Database::open_file(
        io,
        output_path.to_str().unwrap(),
        Arc::new(StrictTestDialect),
    )
    .unwrap();
    let output_conn = output_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let schema_rows = output_conn
        .prepare("SELECT sql FROM sqlite_schema WHERE name = 't'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(schema_rows.len(), 1);
    assert_eq!(
        schema_rows[0][0].to_string().trim_matches('\''),
        "strict: CREATE TABLE t(x INTEGER)"
    );
    assert_eq!(
        output_conn
            .prepare("SELECT x FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(42)]]
    );
}

#[cfg(all(feature = "fs", not(target_family = "wasm")))]
#[test]
fn vacuum_attached_database_strips_source_schema_from_replay() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.db");
    let attached_path = dir.path().join("attached.db");
    let output_path = dir.path().join("output.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io.clone(),
        source_path.to_str().unwrap(),
        OpenFlags::Create,
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(StrictTestDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(format!(
        "ATTACH DATABASE '{}' AS aux",
        attached_path.display()
    ))
    .unwrap();
    conn.execute("CREATE TABLE aux.t (x INTEGER)").unwrap();
    conn.execute("INSERT INTO aux.t VALUES (42)").unwrap();

    conn.execute(format!("VACUUM aux INTO '{}'", output_path.display()))
        .unwrap();

    let output_db = Database::open_file(
        io,
        output_path.to_str().unwrap(),
        Arc::new(StrictTestDialect),
    )
    .unwrap();
    let output_conn = output_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        output_conn
            .prepare("SELECT x FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(42)]]
    );
}

#[cfg(all(feature = "fs", not(target_family = "wasm")))]
#[test]
fn in_place_vacuum_replays_schema_with_source_dialect() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        path.to_str().unwrap(),
        OpenFlags::Create,
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(StrictTestDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x INTEGER)").unwrap();
    conn.execute("INSERT INTO t VALUES (42)").unwrap();

    conn.execute("VACUUM").unwrap();

    let schema_rows = conn
        .prepare("SELECT sql FROM sqlite_schema WHERE name = 't'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(schema_rows.len(), 1);
    assert_eq!(
        schema_rows[0][0].to_string().trim_matches('\''),
        "strict: CREATE TABLE t(x INTEGER)"
    );
    assert_eq!(
        conn.prepare("SELECT x FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(42)]]
    );
}

/// A dialect that is SQLite's with catalog `C`, and with namespaces when
/// `namespaces` is set.
struct DialectWithCatalog<C> {
    catalog: C,
    namespaces: bool,
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl<C: turso_core::Catalog + 'static> Dialect for DialectWithCatalog<C> {
    fn name(&self) -> &'static str {
        "catalog-test"
    }

    fn facts(&self) -> &DialectFacts {
        const WITH_NAMESPACES: DialectFacts = DialectFacts {
            schema: SchemaFacts {
                supports_namespaces: true,
                ..SQLITE_FACTS.schema
            },
            ..SQLITE_FACTS
        };
        if self.namespaces {
            &WITH_NAMESPACES
        } else {
            &SQLITE_FACTS
        }
    }

    fn catalog(&self) -> &dyn turso_core::Catalog {
        &self.catalog
    }
}

struct CatalogWithAStep {
    /// One entry for each run of the step: did the schema have table `t`?
    table_seen_by_each_load: Arc<std::sync::Mutex<Vec<bool>>>,
}

#[turso_macros::delegate(to = turso_core::SqliteCatalog)]
impl turso_core::Catalog for CatalogWithAStep {
    fn load_steps(&self) -> Vec<Box<dyn turso_core::LoadStep>> {
        vec![Box::new(LooksForTheTable {
            queried: false,
            table_seen_by_each_load: self.table_seen_by_each_load.clone(),
        })]
    }
}

/// A step that reads one row and notes whether table `t` is in the schema
/// being loaded.
struct LooksForTheTable {
    queried: bool,
    table_seen_by_each_load: Arc<std::sync::Mutex<Vec<bool>>>,
}

impl turso_core::LoadStep for LooksForTheTable {
    fn next_query(
        &mut self,
        _load: &mut turso_core::SchemaLoad,
    ) -> Result<Option<turso_core::LoadQuery>> {
        let query = (!self.queried).then(|| {
            turso_core::LoadQuery::engine_metadata_read("SELECT count(*) FROM sqlite_schema")
        });
        self.queried = true;
        Ok(query)
    }

    fn row(&mut self, load: &mut turso_core::SchemaLoad, _row: &turso_core::Row) -> Result<()> {
        self.table_seen_by_each_load
            .lock()
            .unwrap()
            .push(load.schema().has_table(turso_core::NamespaceId::ROOT, "t"));
        Ok(())
    }
}

/// A catalog's step runs after the engine's steps, so it can see the tables
/// that they loaded.
#[test]
fn steps_of_the_catalog_run_after_the_engine_steps_at_open_and_at_reload() {
    let table_seen_by_each_load = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dialect = Arc::new(DialectWithCatalog {
        catalog: CatalogWithAStep {
            table_seen_by_each_load: table_seen_by_each_load.clone(),
        },
        namespaces: false,
    });
    let db = Database::open_file(Arc::new(MemoryIO::new()), ":memory:", dialect).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(*table_seen_by_each_load.lock().unwrap(), [false]);
    conn.execute("CREATE TABLE t (x)").unwrap();

    conn.force_reparse_schema_without_publish().unwrap();

    assert_eq!(*table_seen_by_each_load.lock().unwrap(), [false, true]);
}

/// A catalog that stores what SQLite's stores, and notes each stored row that it adds to
/// a schema, and each time it builds the views and the indexes.
struct NotesStoredRows {
    notes: Arc<std::sync::Mutex<Vec<String>>>,
}

#[turso_macros::delegate(to = turso_core::SqliteCatalog)]
impl turso_core::Catalog for NotesStoredRows {
    fn add_stored_row(
        &self,
        schema: &mut turso_core::schema::Schema,
        row: &turso_core::StoredSchemaRow<'_>,
        syms: &turso_core::SymbolTable,
        unbuilt: &mut turso_core::schema::UnbuiltViewsAndIndexes,
        resolve_attached_db: &dyn Fn(&str) -> Option<usize>,
        dialect: &dyn Dialect,
    ) -> Result<()> {
        self.notes
            .lock()
            .unwrap()
            .push(format!("{} {}", row.kind, row.name));
        turso_core::SqliteCatalog.add_stored_row(
            schema,
            row,
            syms,
            unbuilt,
            resolve_attached_db,
            dialect,
        )
    }

    fn build_views_and_indexes(
        &self,
        schema: &mut turso_core::schema::Schema,
        dialect: &Arc<dyn Dialect>,
        syms: &turso_core::SymbolTable,
        unbuilt: turso_core::schema::UnbuiltViewsAndIndexes,
        mvcc_enabled: bool,
        bind: Option<turso_core::schema::StoredBindFailure>,
    ) -> Result<()> {
        self.notes.lock().unwrap().push("build".to_string());
        turso_core::SqliteCatalog.build_views_and_indexes(
            schema,
            dialect,
            syms,
            unbuilt,
            mvcc_enabled,
            bind,
        )
    }
}

/// Each read of stored schema rows gives the rows to the catalog of the dialect: the
/// statement that stores a row, a reload of the schema, and the open of a database.
#[test]
fn each_read_of_stored_schema_rows_goes_to_the_catalog_of_the_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "catalog-adds-stored-rows.db";
    let notes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let open = || {
        let dialect = Arc::new(DialectWithCatalog {
            catalog: NotesStoredRows {
                notes: notes.clone(),
            },
            namespaces: false,
        });
        let db = open_db(&io, path, dialect).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        (db, conn)
    };
    let take_notes = || std::mem::take(&mut *notes.lock().unwrap());

    {
        let (_db, conn) = open();
        // The open of a new database has no row.
        assert_eq!(take_notes(), ["build"]);

        conn.execute("CREATE TABLE t (x)").unwrap();
        assert_eq!(take_notes(), ["table t", "build"]);
        conn.execute("CREATE INDEX i ON t (x)").unwrap();
        assert_eq!(take_notes(), ["index i", "build"]);

        conn.force_reparse_schema_without_publish().unwrap();
        assert_eq!(take_notes(), ["table t", "index i", "build"]);
        conn.close().unwrap();
    }

    let (_db, conn) = open();
    assert_eq!(take_notes(), ["table t", "index i", "build"]);
    let mut stmt = conn.prepare("SELECT count(*) FROM t INDEXED BY i").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(0)]]
    );
}

/// MVCC log recovery gives each row of each schema that it builds to the catalog of the
/// dialect, and not to the catalog of SQLite.
#[test]
fn mvcc_recovery_gives_each_stored_row_to_the_catalog_of_the_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "catalog-adds-stored-rows-mvcc-recovery.db";
    let notes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let open = || {
        let dialect = Arc::new(DialectWithCatalog {
            catalog: NotesStoredRows {
                notes: notes.clone(),
            },
            namespaces: false,
        });
        let db = open_db(&io, path, dialect).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        (db, conn)
    };
    {
        let (_db, conn) = open();
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        conn.execute("CREATE TABLE t (x)").unwrap();
        conn.execute("CREATE INDEX i ON t (x)").unwrap();
        conn.execute("INSERT INTO t VALUES (2), (1)").unwrap();
        conn.close().unwrap();
    }
    notes.lock().unwrap().clear();

    let (_db, conn) = open();
    let notes: Vec<String> = std::mem::take(&mut *notes.lock().unwrap())
        .into_iter()
        .filter(|note| !note.contains("__turso_internal_"))
        .collect();
    // The database file has only internal rows, and the open reads it two times. Recovery
    // adds the last six notes: it builds the table of the index for the order of the keys,
    // and then the schema after the last transaction.
    assert_eq!(
        notes,
        ["build", "build", "table t", "index i", "build", "table t", "index i", "build"]
    );
    let mut stmt = conn
        .prepare("SELECT x FROM t INDEXED BY i ORDER BY x")
        .unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
    );
}

/// A catalog that stores what SQLite's stores, and notes the rows of each schema that
/// it builds.
struct NotesSchemaBuilds {
    /// One entry for each schema: the kind and the name of each of its rows.
    builds: Arc<std::sync::Mutex<Vec<Vec<String>>>>,
}

#[turso_macros::delegate(to = turso_core::SqliteCatalog)]
impl turso_core::Catalog for NotesSchemaBuilds {
    fn build_schema(
        &self,
        connection: &Arc<Connection>,
        stored: &turso_core::StoredSchema<'_>,
    ) -> Result<Arc<turso_core::schema::Schema>> {
        let rows = stored
            .rows
            .iter()
            .filter(|row| !row.name.starts_with("__turso_internal_"))
            .map(|row| format!("{} {}", row.kind, row.name))
            .collect();
        self.builds.lock().unwrap().push(rows);
        turso_core::SqliteCatalog.build_schema(connection, stored)
    }
}

/// MVCC log recovery does not build a schema itself. The catalog of the dialect builds the
/// table of an index that the log writes, for the order of the keys, and the schema of the
/// database after the last transaction.
#[test]
fn mvcc_recovery_builds_each_schema_with_the_catalog_of_the_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "catalog-builds-mvcc-recovery.db";
    let open = |builds: &Arc<std::sync::Mutex<Vec<Vec<String>>>>| {
        let dialect = Arc::new(DialectWithCatalog {
            catalog: NotesSchemaBuilds {
                builds: builds.clone(),
            },
            namespaces: false,
        });
        let db = open_db(&io, path, dialect).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        (db, conn)
    };

    let builds = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let (_db, conn) = open(&builds);
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        conn.execute("CREATE TABLE t (x)").unwrap();
        conn.execute("CREATE INDEX i ON t (x)").unwrap();
        conn.execute("INSERT INTO t VALUES (2), (1)").unwrap();
        conn.execute("CREATE TABLE u (y)").unwrap();
        conn.close().unwrap();
    }
    // A statement builds its objects with `ParseSchema`, not with the catalog.
    assert!(builds.lock().unwrap().is_empty());

    let (_db, conn) = open(&builds);
    assert_eq!(
        *builds.lock().unwrap(),
        [
            vec!["table t", "index i"],
            vec!["table t", "index i", "table u"]
        ]
    );
    let mut stmt = conn
        .prepare("SELECT x FROM t INDEXED BY i ORDER BY x")
        .unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
    );
}

/// A catalog that stores what SQLite's stores and notes the commands about
/// triggers, virtual tables, types and schemas that it gets.
struct NotesCommands {
    commands: Arc<std::sync::Mutex<Vec<String>>>,
}

#[turso_macros::delegate(to = turso_core::SqliteCatalog)]
impl turso_core::Catalog for NotesCommands {
    fn emit(
        &self,
        program: &mut turso_core::ProgramBuilder,
        ctx: &turso_core::CmdContext<'_>,
        cmd: &turso_core::CatalogCmd<'_>,
    ) -> Result<()> {
        match cmd {
            turso_core::CatalogCmd::CreateTrigger(trigger) => {
                self.commands.lock().unwrap().push(format!(
                    "create {} on {}: {}",
                    trigger.name, trigger.table, trigger.sql
                ));
            }
            turso_core::CatalogCmd::DropTrigger(trigger) => {
                self.commands
                    .lock()
                    .unwrap()
                    .push(format!("drop {}", trigger.name));
            }
            turso_core::CatalogCmd::CreateVirtualTable(table) => {
                self.commands
                    .lock()
                    .unwrap()
                    .push(format!("create virtual table {}", table.name));
            }
            // The catalog of SQLite stores no namespaces, so this catalog
            // gives the namespace its id and stores nothing.
            turso_core::CatalogCmd::CreateSchema(schema) => {
                self.commands
                    .lock()
                    .unwrap()
                    .push(format!("create schema {}", schema.name));
                program.emit_insn(turso_core::vdbe::insn::Insn::Integer {
                    dest: schema.id_reg,
                    value: 1,
                });
                return Ok(());
            }
            turso_core::CatalogCmd::DropSchema(schema) => {
                self.commands
                    .lock()
                    .unwrap()
                    .push(format!("drop schema {}", schema.name));
                return Ok(());
            }
            _ => {}
        }
        turso_core::SqliteCatalog.emit(program, ctx, cmd)
    }

    fn emit_dialect_statement(
        &self,
        _program: &mut turso_core::ProgramBuilder,
        _ctx: &turso_core::CmdContext<'_>,
        statement: &turso_core::ast::DialectStatement,
    ) -> Result<CatalogEffect> {
        let parsed = statement.parsed::<&str>().expect("the test made it");
        self.commands
            .lock()
            .unwrap()
            .push(format!("{}: {parsed}", statement.sql()));
        Ok(CatalogEffect::ChangesCatalog)
    }
}

#[test]
fn the_catalog_gets_a_new_trigger_and_a_dropped_trigger() {
    let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dialect = Arc::new(DialectWithCatalog {
        catalog: NotesCommands {
            commands: commands.clone(),
        },
        namespaces: false,
    });
    let db = Database::open_file(Arc::new(MemoryIO::new()), ":memory:", dialect).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (x)").unwrap();

    conn.execute("CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END")
        .unwrap();
    conn.execute("DROP TRIGGER tr").unwrap();

    assert_eq!(
        *commands.lock().unwrap(),
        [
            "create tr on t: CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
            "drop tr"
        ]
    );
}

#[test]
fn the_catalog_gets_the_parsed_statement_of_the_frontend() {
    let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dialect = Arc::new(DialectWithCatalog {
        catalog: NotesCommands {
            commands: commands.clone(),
        },
        namespaces: false,
    });
    let db = Database::open_file(Arc::new(MemoryIO::new()), ":memory:", dialect).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let statement =
        turso_core::ast::DialectStatement::new("CREATE TYPE mood".to_string(), "parsed mood");
    conn.prepare_ast_stmt(turso_core::ast::Stmt::DialectCatalog(statement))
        .unwrap()
        .run_ignore_rows()
        .unwrap();

    assert_eq!(*commands.lock().unwrap(), ["CREATE TYPE mood: parsed mood"]);
}

#[test]
fn the_catalog_gets_a_new_virtual_table() {
    let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dialect = Arc::new(DialectWithCatalog {
        catalog: NotesCommands {
            commands: commands.clone(),
        },
        namespaces: false,
    });
    let options = OpenOptions::new(dialect).native_module(
        "one_row",
        turso_ext::VTabKind::VirtualTable,
        TestCatalogTable,
    );
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE VIRTUAL TABLE v USING one_row")
        .unwrap();

    assert_eq!(*commands.lock().unwrap(), ["create virtual table v"]);
}

#[test]
fn the_catalog_gets_a_new_schema_and_a_dropped_schema() {
    let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dialect = Arc::new(DialectWithCatalog {
        catalog: NotesCommands {
            commands: commands.clone(),
        },
        namespaces: true,
    });
    let db = Database::open_file(Arc::new(MemoryIO::new()), ":memory:", dialect).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.create_namespace("app").unwrap();
    conn.drop_namespace("app").unwrap();

    assert_eq!(
        *commands.lock().unwrap(),
        ["create schema app", "drop schema app"]
    );
}

struct DialectThatKeepsNan;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for DialectThatKeepsNan {
    fn name(&self) -> &'static str {
        "nan-test"
    }

    fn facts(&self) -> &DialectFacts {
        const FACTS: DialectFacts = DialectFacts {
            values: ValueFacts {
                nan_is_a_value: true,
                ..SQLITE_FACTS.values
            },
            ..SQLITE_FACTS
        };
        &FACTS
    }
}

fn first_column(conn: &Arc<Connection>, sql: &str) -> Vec<Value> {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|mut row| row.remove(0))
        .collect()
}

#[test]
fn a_dialect_that_keeps_nan_stores_it_and_reads_it_back() {
    const NAN: &str = "(9e999 - 9e999)";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stored-nan.db");
    for reopen in [false, true] {
        let db = crate::common::TempDatabase::builder()
            .with_db_path(&path)
            .with_dialect(Arc::new(DialectThatKeepsNan))
            .build();
        let conn = db.connect_limbo();
        if !reopen {
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x REAL)")
                .unwrap();
            conn.execute("CREATE UNIQUE INDEX t_x ON t(x)").unwrap();
            conn.execute(format!(
                "INSERT INTO t VALUES (1, {NAN}), (2, 1.5), (3, 9e999)"
            ))
            .unwrap();
        }
        let [nan_row, number, infinity] = [1, 2, 3].map(Value::from_i64);
        assert_eq!(
            first_column(&conn, "SELECT id FROM t ORDER BY x DESC"),
            [nan_row.clone(), infinity, number]
        );
        assert_eq!(
            first_column(&conn, &format!("SELECT id FROM t WHERE x = {NAN}")),
            [nan_row.clone()]
        );
        assert_eq!(
            first_column(&conn, "SELECT id FROM t INDEXED BY t_x WHERE x > 9e999"),
            [nan_row]
        );
        assert!(first_column(&conn, "SELECT id FROM t WHERE x IS NULL").is_empty());
        assert!(first_column(&conn, "SELECT x FROM t WHERE id = 1")[0].is_nan());
        assert!(conn
            .execute(format!("INSERT INTO t VALUES (4, -{NAN})"))
            .is_err());
        assert_eq!(
            first_column(&conn, "PRAGMA integrity_check"),
            [Value::build_text("ok")]
        );
        if reopen {
            conn.execute(format!("DELETE FROM t WHERE x = {NAN}"))
                .unwrap();
            assert_eq!(
                first_column(&conn, "SELECT count(*) FROM t"),
                [Value::from_i64(2)]
            );
        }
    }
}

#[test]
fn a_dialect_that_keeps_nan_sorts_and_groups_all_nans_alike() {
    let db = crate::common::TempDatabase::builder()
        .with_dialect(Arc::new(DialectThatKeepsNan))
        .build();
    let conn = db.connect_limbo();
    let nans = [
        f64::NAN,
        f64::from_bits(0xfff8_0000_0000_0001),
        f64::from_bits(0x7ff0_0000_0000_0001),
    ];
    for sql in [
        "SELECT v FROM (SELECT ?1 AS v UNION ALL SELECT ?2 UNION ALL SELECT ?3 UNION ALL SELECT 9e999) ORDER BY v",
        "SELECT ?1 AS v UNION SELECT ?2 UNION SELECT ?3 UNION SELECT 9e999 ORDER BY v",
        "SELECT DISTINCT v FROM (SELECT ?1 AS v UNION ALL SELECT ?2 UNION ALL SELECT ?3 UNION ALL SELECT 9e999) ORDER BY v",
        "SELECT v FROM (SELECT ?1 AS v UNION ALL SELECT ?2 UNION ALL SELECT ?3 UNION ALL SELECT 9e999) GROUP BY v ORDER BY v",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        for (index, nan) in nans.into_iter().enumerate() {
            stmt.bind_at(
                std::num::NonZeroUsize::new(index + 1).unwrap(),
                Value::from_f64(nan),
            )
            .unwrap();
        }
        let rows = stmt.run_collect_rows().unwrap();
        let all_rows = sql.contains("UNION ALL") && !sql.contains("DISTINCT") && !sql.contains("GROUP BY");
        assert_eq!(rows.len(), if all_rows { 4 } else { 2 }, "{sql}: {rows:?}");
        assert_eq!(rows[0][0], Value::from_f64(f64::INFINITY), "{sql}");
        assert!(rows[1..].iter().all(|row| row[0].is_nan()), "{sql}: {rows:?}");
    }
}

/// A dialect that computes the generated columns of a new row only after the BEFORE triggers, as
/// PostgreSQL does.
struct DialectThatComputesGeneratedColumnsAfterTriggers;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for DialectThatComputesGeneratedColumnsAfterTriggers {
    fn name(&self) -> &'static str {
        "generated-after-triggers-test"
    }

    fn facts(&self) -> &DialectFacts {
        const FACTS: DialectFacts = DialectFacts {
            writes: WriteFacts {
                computes_generated_columns_before_triggers: false,
                ..SQLITE_FACTS.writes
            },
            ..SQLITE_FACTS
        };
        &FACTS
    }
}

/// When the dialect computes the generated columns only after the BEFORE triggers, NEW holds
/// NULL for them in the triggers of INSERT, UPDATE and ON CONFLICT DO UPDATE, also for a row
/// after the first. The row gets the values that the statement computes after the triggers,
/// also for a constant.
#[test]
fn before_triggers_read_null_generated_columns_when_the_dialect_computes_them_after() {
    let db = crate::common::TempDatabase::builder()
        .with_dialect(Arc::new(DialectThatComputesGeneratedColumnsAfterTriggers))
        .build();
    let conn = db.connect_limbo();
    for sql in [
        "CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER, g AS (b * 10) STORED, c AS (7) STORED, v AS (b + 1))",
        "CREATE TABLE log (event TEXT, g, c, v)",
        "CREATE TRIGGER ti BEFORE INSERT ON t BEGIN INSERT INTO log VALUES ('insert', NEW.g, NEW.c, NEW.v); END",
        "CREATE TRIGGER tu BEFORE UPDATE ON t BEGIN INSERT INTO log VALUES ('update', NEW.g, NEW.c, NEW.v); END",
        "INSERT INTO t (a, b) VALUES (1, 1), (2, 2)",
        "UPDATE t SET b = b + 1",
        "INSERT INTO t (a, b) VALUES (1, 5) ON CONFLICT (a) DO UPDATE SET b = 7",
    ] {
        conn.execute(sql).unwrap();
    }
    let texts = |rows: &[&'static str]| {
        rows.iter()
            .map(|row| Value::build_text(*row))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        first_column(
            &conn,
            "SELECT event || ' ' || quote(g) || ' ' || quote(c) || ' ' || quote(v) FROM log ORDER BY rowid",
        ),
        texts(&[
            "insert NULL NULL NULL",
            "insert NULL NULL NULL",
            "update NULL NULL NULL",
            "update NULL NULL NULL",
            "insert NULL NULL NULL",
            "update NULL NULL NULL",
        ])
    );
    assert_eq!(
        first_column(
            &conn,
            "SELECT a || ' ' || b || ' ' || g || ' ' || c || ' ' || v FROM t ORDER BY a",
        ),
        texts(&["1 7 70 7 8", "2 3 30 7 4"])
    );
}

/// A typed test dialect whose rules differ from SQLite's, so a test sees when the engine
/// falls back to a SQLite rule. Each code fails the test when it gets a value that is not
/// in its type's stored form.
mod typing {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use turso_core::ast::{
        self, CollationId, ColumnTypes, Datum, DialectType, FunctionId, Literal, Operator,
        OperatorId, TypeId, Typed, ValueType,
    };

    const UNKNOWN: TypeId = TypeId(705);
    /// Stored as an integer in the range of 4 bytes.
    pub(super) const INT: TypeId = TypeId(23);
    /// Stored as text.
    pub(super) const TEXT: TypeId = TypeId(25);
    /// Stored as the integer 0 or 1.
    pub(super) const BOOL: TypeId = TypeId(16);
    /// Stored as text. A cast between it and text keeps the stored value.
    const VARCHAR: TypeId = TypeId(1043);
    /// Two integers, stored as a blob of 8 bytes.
    const PAIR: TypeId = TypeId(600);
    /// An array of integers, stored as a blob (see [encode_array]).
    const INT_ARRAY: TypeId = TypeId(1007);
    /// An array of texts, stored as a blob.
    const TEXT_ARRAY: TypeId = TypeId(1009);
    /// A row, stored as a blob: the array of the texts of its fields.
    const RECORD: TypeId = TypeId(2249);
    /// The text that an output function writes and an input function reads.
    const CSTRING: TypeId = TypeId(2275);
    /// Stored as a float, which can be NaN.
    const FLOAT: TypeId = TypeId(701);
    /// Stored as an integer. Values compare by absolute value, which no SQLite order does.
    const ABS: TypeId = TypeId(9200);

    /// The collation with which `text = text` compares every byte.
    const EXACT: CollationId = CollationId(950);

    const INT_ADD: (OperatorId, FunctionId) = (OperatorId(551), FunctionId(177));
    const INT_GLUE: (OperatorId, FunctionId) = (OperatorId(9101), FunctionId(9101));
    const INT_EQ: (OperatorId, FunctionId) = (OperatorId(96), FunctionId(65));
    const INT_LT: (OperatorId, FunctionId) = (OperatorId(97), FunctionId(66));
    const INT_SAME: (OperatorId, FunctionId) = (OperatorId(9102), FunctionId(9102));
    const TEXT_EQ: (OperatorId, FunctionId) = (OperatorId(98), FunctionId(67));
    const TEXT_CONCAT: (OperatorId, FunctionId) = (OperatorId(654), FunctionId(1258));
    const INT_CMP: FunctionId = FunctionId(351);
    const INT_TO_TEXT: FunctionId = FunctionId(9001);
    const LENGTH: FunctionId = FunctionId(1317);
    const NOCODE: FunctionId = FunctionId(9108);
    const INT_OUT: FunctionId = FunctionId(43);
    const INT_IN: FunctionId = FunctionId(42);
    const TEXT_OUT: FunctionId = FunctionId(47);
    const TEXT_IN: FunctionId = FunctionId(46);
    const BOOL_OUT: FunctionId = FunctionId(1243);
    const PAIR_OUT: FunctionId = FunctionId(9120);
    const INT_ARRAY_OUT: FunctionId = FunctionId(9121);
    const TEXT_ARRAY_OUT: FunctionId = FunctionId(9122);
    const RECORD_OUT: FunctionId = FunctionId(9123);
    /// The dialect has no function for these two.
    const PAIR_IN: FunctionId = FunctionId(9124);
    const VARCHAR_OUT: FunctionId = FunctionId(9125);
    const COUNT: FunctionId = FunctionId(2147);
    const COUNT_STAR: FunctionId = FunctionId(2803);
    const SUM: FunctionId = FunctionId(2108);
    const LIST: FunctionId = FunctionId(9130);
    const NOCODE_AGG: FunctionId = FunctionId(9131);
    /// An ordered-set aggregate. `joined('-') WITHIN GROUP (ORDER BY t)` returns `-:` and then
    /// the values of `t` in key order, joined by `-`.
    const JOINED: FunctionId = FunctionId(9150);
    const RANK: FunctionId = FunctionId(3101);
    /// `series(n)` returns the rows 1 to n in one int column.
    const SERIES: FunctionId = FunctionId(9140);
    /// A window function with no code.
    const NOCODE_WINDOW: FunctionId = FunctionId(9133);
    /// A window function: its argument from the row before.
    const PREVIOUS: FunctionId = FunctionId(9134);
    /// A window function that reads its frame: argument 1 from the row that argument 2 says, from 1.
    const FRAME_VALUE: FunctionId = FunctionId(9135);
    const INT_FAMILY: OperatorFamily = OperatorFamily(1976);
    const TEXT_LT: (OperatorId, FunctionId) = (OperatorId(664), FunctionId(740));
    const TEXT_CMP: FunctionId = FunctionId(360);
    const TEXT_FAMILY: OperatorFamily = OperatorFamily(1994);
    const ABS_EQ: (OperatorId, FunctionId) = (OperatorId(9201), FunctionId(9201));
    const ABS_LT: (OperatorId, FunctionId) = (OperatorId(9202), FunctionId(9202));
    const ABS_CMP: FunctionId = FunctionId(9203);
    const ABS_OUT: FunctionId = FunctionId(9204);
    const ABS_FAMILY: OperatorFamily = OperatorFamily(9200);
    /// A second integer type, in one operator family with INT.
    const BIG: TypeId = TypeId(20);
    const BIG_EQ: (OperatorId, FunctionId) = (OperatorId(410), FunctionId(467));
    const BIG_LT: (OperatorId, FunctionId) = (OperatorId(412), FunctionId(469));
    const BIG_INT_EQ: (OperatorId, FunctionId) = (OperatorId(416), FunctionId(474));
    const BIG_INT_LT: (OperatorId, FunctionId) = (OperatorId(418), FunctionId(476));
    const INT_BIG_EQ: (OperatorId, FunctionId) = (OperatorId(15), FunctionId(852));
    const INT_BIG_LT: (OperatorId, FunctionId) = (OperatorId(37), FunctionId(854));
    const BIG_CMP: FunctionId = FunctionId(842);
    const BIG_OUT: FunctionId = FunctionId(461);

    fn plain(id: TypeId) -> ValueType {
        ValueType {
            ty: DialectType::plain(id),
            collation: CollationId::NONE,
        }
    }

    fn type_name(id: TypeId) -> &'static str {
        match id {
            UNKNOWN => "unknown",
            INT => "integer",
            TEXT => "text",
            BOOL => "boolean",
            VARCHAR => "varchar",
            PAIR => "pair",
            INT_ARRAY => "integer[]",
            TEXT_ARRAY => "text[]",
            RECORD => "record",
            CSTRING => "cstring",
            FLOAT => "float",
            ABS => "absint",
            BIG => "bigint",
            other => unreachable!("the test dialect has no type {other:?}"),
        }
    }

    /// The type for a type name. For the last four names, SQLite's affinity would change the
    /// stored value.
    fn named_type(name: &str) -> Option<TypeId> {
        match name.to_ascii_uppercase().as_str() {
            "INTEGER" | "INT" => Some(INT),
            "TEXT" => Some(TEXT),
            "BOOLEAN" => Some(BOOL),
            "VARCHAR" => Some(VARCHAR),
            "LABEL" | "INTLABEL" => Some(TEXT),
            "CHARFLAG" => Some(BOOL),
            "FLOATY" => Some(INT),
            "PAIR" => Some(PAIR),
            "ABSINT" => Some(ABS),
            "BIGINT" => Some(BIG),
            "INTARRAY" => Some(INT_ARRAY),
            "TEXTARRAY" => Some(TEXT_ARRAY),
            _ => None,
        }
    }

    fn element_type(array: TypeId) -> Option<TypeId> {
        match array {
            INT_ARRAY => Some(INT),
            TEXT_ARRAY => Some(TEXT),
            _ => None,
        }
    }

    fn type_error(message: String) -> LimboError {
        LimboError::ParseError(message)
    }

    /// An error that the code of this dialect raises.
    #[derive(Debug)]
    pub(super) struct TestError {
        pub(super) code: &'static str,
        message: String,
    }

    impl std::fmt::Display for TestError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.message)
        }
    }

    impl std::error::Error for TestError {}

    impl DialectErrorType for TestError {}

    fn dialect_error(code: &'static str, message: String) -> LimboError {
        TestError { code, message }.encode()
    }

    fn integer(value: i64) -> Value {
        Value::Numeric(Numeric::Integer(value))
    }

    fn boolean(value: bool) -> Value {
        integer(i64::from(value))
    }

    fn text_value(value: impl Into<String>) -> Value {
        Value::build_text(value.into())
    }

    /// Fails the test when a non-NULL value is not in the stored form of `ty`.
    #[track_caller]
    fn assert_stored(value: &Value, ty: TypeId) {
        let stored = match (value, ty) {
            (Value::Null, _) => true,
            (Value::Numeric(Numeric::Integer(value)), INT | ABS) => i32::try_from(*value).is_ok(),
            (Value::Numeric(Numeric::Integer(_)), BIG) => true,
            (Value::Numeric(Numeric::Integer(value)), BOOL) => matches!(value, 0 | 1),
            (Value::Text(_), TEXT | VARCHAR | CSTRING) => true,
            (Value::Blob(bytes), PAIR) => bytes.len() == 8,
            (Value::Blob(_), INT_ARRAY | TEXT_ARRAY | RECORD) => true,
            _ => false,
        };
        assert!(
            stored,
            "{value:?} is not the stored form of type {}",
            type_name(ty)
        );
    }

    fn int(value: &Value) -> i64 {
        match value {
            Value::Numeric(Numeric::Integer(value)) => *value,
            other => panic!("{other:?} is not a stored integer"),
        }
    }

    fn text(value: &Value) -> &str {
        match value {
            Value::Text(text) => text.as_str(),
            other => panic!("{other:?} is not a stored text"),
        }
    }

    fn blob(value: &Value) -> &[u8] {
        match value {
            Value::Blob(bytes) => bytes,
            other => panic!("{other:?} is not a stored blob"),
        }
    }

    fn pair(value: &Value) -> (i32, i32) {
        let bytes = blob(value);
        (
            i32::from_be_bytes(bytes[..4].try_into().unwrap()),
            i32::from_be_bytes(bytes[4..].try_into().unwrap()),
        )
    }

    /// For each element: a byte that is 0 for NULL and 1 for a value, then 4 bytes for an
    /// integer, or a 4-byte length and the bytes for a text.
    fn encode_array(element: TypeId, values: &[Value]) -> Value {
        let mut bytes = Vec::new();
        for value in values {
            assert_stored(value, element);
            match value {
                Value::Null => bytes.push(0),
                value if element == INT => {
                    bytes.push(1);
                    bytes.extend((int(value) as i32).to_be_bytes());
                }
                value => {
                    bytes.push(1);
                    bytes.extend((text(value).len() as u32).to_be_bytes());
                    bytes.extend(text(value).as_bytes());
                }
            }
        }
        Value::Blob(bytes)
    }

    fn decode_array(element: TypeId, array: &Value) -> Vec<Value> {
        let mut bytes = blob(array);
        let mut values = Vec::new();
        while let Some((flag, rest)) = bytes.split_first() {
            bytes = rest;
            if *flag == 0 {
                values.push(Value::Null);
                continue;
            }
            let (head, rest) = bytes.split_at(4);
            let head = u32::from_be_bytes(head.try_into().unwrap());
            if element == INT {
                values.push(integer((head as i32).into()));
                bytes = rest;
            } else {
                let (value, rest) = rest.split_at(head as usize);
                values.push(text_value(std::str::from_utf8(value).unwrap()));
                bytes = rest;
            }
        }
        values
    }

    /// The text that the output function of `ty` writes for `value`.
    fn render(ty: TypeId, value: &Value) -> String {
        let list = |element, value: &Value, null: &str| {
            decode_array(element, value)
                .iter()
                .map(|value| match value {
                    Value::Null => null.to_string(),
                    value => render(element, value),
                })
                .collect::<Vec<_>>()
                .join(",")
        };
        match ty {
            INT | ABS | BIG => int(value).to_string(),
            TEXT | VARCHAR | CSTRING => text(value).to_string(),
            BOOL => if int(value) == 1 { "t" } else { "f" }.to_string(),
            PAIR => format!("({},{})", pair(value).0, pair(value).1),
            INT_ARRAY => format!("{{{}}}", list(INT, value, "NULL")),
            TEXT_ARRAY => format!("{{{}}}", list(TEXT, value, "NULL")),
            RECORD => format!("({})", list(TEXT, value, "")),
            other => unreachable!("the test dialect writes no {other:?}"),
        }
    }

    /// Reversed order that ignores ASCII case, except with the collation `exact`.
    /// SQLite has no such order.
    fn text_order(collation: CollationId, left: &str, right: &str) -> std::cmp::Ordering {
        if collation == EXACT {
            right.cmp(left)
        } else {
            right.to_ascii_lowercase().cmp(&left.to_ascii_lowercase())
        }
    }

    /// Compares two keys with `function`. Fails for the text `'!'`, which has no order.
    fn compare_keys(
        function: FunctionId,
        collation: CollationId,
        left: &Value,
        right: &Value,
    ) -> Result<std::cmp::Ordering> {
        match function {
            INT_CMP => Ok(int(left).cmp(&int(right))),
            ABS_CMP => Ok(int(left).abs().cmp(&int(right).abs())),
            TEXT_CMP if [left, right].iter().any(|value| text(value) == "!") => Err(dialect_error(
                "22000",
                "the text \"!\" has no order".to_string(),
            )),
            TEXT_CMP => Ok(text_order(collation, text(left), text(right))),
            other => unreachable!("{other:?} is no comparison function"),
        }
    }

    /// The count of calls of each code, by the name of the code.
    type Calls = Arc<Mutex<HashMap<String, usize>>>;

    /// Counts one call of `name`, and returns the count.
    fn count_call(calls: &Calls, name: &str) -> usize {
        let mut calls = calls.lock().unwrap();
        let count = calls.entry(name.to_string()).or_insert(0);
        *count += 1;
        *count
    }

    /// A function's code. The last argument is the call count, this call included.
    type Run = fn(&CallContext<'_>, &[&Value], usize) -> Result<Value>;

    /// A function of the test dialect that gives one value for each call.
    struct MockFunction {
        id: FunctionId,
        /// The name in the count of calls, and in SQL when `callable`.
        name: &'static str,
        args: &'static [TypeId],
        result: TypeId,
        strict: bool,
        volatility: FunctionVolatility,
        /// A statement can call the function by its name.
        callable: bool,
        run: Run,
    }

    /// A strict, immutable function that SQL cannot call by name.
    const fn function(
        id: FunctionId,
        name: &'static str,
        args: &'static [TypeId],
        result: TypeId,
        run: Run,
    ) -> MockFunction {
        MockFunction {
            id,
            name,
            args,
            result,
            strict: true,
            volatility: FunctionVolatility::Immutable,
            callable: false,
            run,
        }
    }

    /// As [function], for a function that a statement calls by its name.
    const fn callable(
        id: u32,
        name: &'static str,
        args: &'static [TypeId],
        result: TypeId,
        run: Run,
    ) -> MockFunction {
        MockFunction {
            callable: true,
            ..function(FunctionId(id), name, args, result, run)
        }
    }

    const fn output(id: FunctionId, name: &'static str, ty: &'static [TypeId; 1]) -> MockFunction {
        function(id, name, ty, CSTRING, |context, args, _| {
            Ok(text_value(render(context.site.arguments[0].ty.id, args[0])))
        })
    }

    static FUNCTIONS: &[MockFunction] = &[
        function(INT_ADD.1, "int_add", &[INT, INT], INT, |_, args, _| {
            i32::try_from(int(args[0]) + int(args[1]))
                .map(|sum| integer(sum.into()))
                .map_err(|_| dialect_error("22003", "integer out of range".to_string()))
        }),
        function(INT_GLUE.1, "int_glue", &[INT, INT], INT, |_, args, _| {
            Ok(integer(int(args[0]) * 10 + int(args[1])))
        }),
        function(INT_EQ.1, "int_eq", &[INT, INT], BOOL, |_, args, _| {
            Ok(boolean(int(args[0]) == int(args[1])))
        }),
        function(INT_LT.1, "int_lt", &[INT, INT], BOOL, |_, args, _| {
            Ok(boolean(int(args[0]) < int(args[1])))
        }),
        // Not strict: NULL is the same as NULL, and as no other value.
        MockFunction {
            strict: false,
            ..function(INT_SAME.1, "int_same", &[INT, INT], BOOL, |_, args, _| {
                Ok(boolean(args[0] == args[1]))
            })
        },
        // Returns -1, 0 or 1.
        function(INT_CMP, "int_cmp", &[INT, INT], INT, |_, args, _| {
            Ok(integer(int(args[0]).cmp(&int(args[1])) as i64))
        }),
        function(ABS_EQ.1, "abs_eq", &[ABS, ABS], BOOL, |_, args, _| {
            Ok(boolean(int(args[0]).abs() == int(args[1]).abs()))
        }),
        function(ABS_LT.1, "abs_lt", &[ABS, ABS], BOOL, |_, args, _| {
            Ok(boolean(int(args[0]).abs() < int(args[1]).abs()))
        }),
        function(ABS_CMP, "abs_cmp", &[ABS, ABS], INT, |_, args, _| {
            Ok(integer(int(args[0]).abs().cmp(&int(args[1]).abs()) as i64))
        }),
        output(ABS_OUT, "abs_out", &[ABS]),
        function(BIG_EQ.1, "big_eq", &[BIG, BIG], BOOL, |_, args, _| {
            Ok(boolean(int(args[0]) == int(args[1])))
        }),
        function(BIG_LT.1, "big_lt", &[BIG, BIG], BOOL, |_, args, _| {
            Ok(boolean(int(args[0]) < int(args[1])))
        }),
        function(
            BIG_INT_EQ.1,
            "big_int_eq",
            &[BIG, INT],
            BOOL,
            |_, args, _| Ok(boolean(int(args[0]) == int(args[1]))),
        ),
        function(
            BIG_INT_LT.1,
            "big_int_lt",
            &[BIG, INT],
            BOOL,
            |_, args, _| Ok(boolean(int(args[0]) < int(args[1]))),
        ),
        function(
            INT_BIG_EQ.1,
            "int_big_eq",
            &[INT, BIG],
            BOOL,
            |_, args, _| Ok(boolean(int(args[0]) == int(args[1]))),
        ),
        function(
            INT_BIG_LT.1,
            "int_big_lt",
            &[INT, BIG],
            BOOL,
            |_, args, _| Ok(boolean(int(args[0]) < int(args[1]))),
        ),
        function(BIG_CMP, "big_cmp", &[BIG, BIG], INT, |_, args, _| {
            Ok(integer(int(args[0]).cmp(&int(args[1])) as i64))
        }),
        output(BIG_OUT, "big_out", &[BIG]),
        function(
            TEXT_EQ.1,
            "text_eq",
            &[TEXT, TEXT],
            BOOL,
            |context, args, _| {
                Ok(boolean(if context.site.input_collation == EXACT {
                    text(args[0]) == text(args[1])
                } else {
                    text(args[0]).eq_ignore_ascii_case(text(args[1]))
                }))
            },
        ),
        function(
            TEXT_LT.1,
            "text_lt",
            &[TEXT, TEXT],
            BOOL,
            |context, args, _| {
                Ok(boolean(
                    text_order(context.site.input_collation, text(args[0]), text(args[1])).is_lt(),
                ))
            },
        ),
        function(
            TEXT_CMP,
            "text_cmp",
            &[TEXT, TEXT],
            INT,
            |context, args, _| {
                Ok(integer(
                    text_order(context.site.input_collation, text(args[0]), text(args[1])) as i64,
                ))
            },
        ),
        function(
            TEXT_CONCAT.1,
            "text_concat",
            &[TEXT, TEXT],
            TEXT,
            |_, args, _| Ok(text_value(format!("{}{}", text(args[0]), text(args[1])))),
        ),
        function(INT_TO_TEXT, "int_to_text", &[INT], TEXT, |_, args, _| {
            Ok(text_value(format!("#{}", int(args[0]))))
        }),
        callable(LENGTH.0, "length", &[TEXT], INT, |_, args, _| {
            Ok(integer(text(args[0]).len() as i64))
        }),
        // Not strict: 0 for NULL.
        MockFunction {
            strict: false,
            ..callable(9103, "nz", &[INT], INT, |_, args, _| {
                Ok(match args[0] {
                    Value::Null => integer(0),
                    value => value.clone(),
                })
            })
        },
        // Its argument, from a function that is volatile.
        MockFunction {
            volatility: FunctionVolatility::Volatile,
            ..callable(9104, "tick", &[INT], INT, |_, args, _| Ok(args[0].clone()))
        },
        // Its argument, from a function that is immutable.
        callable(9105, "counted", &[INT], INT, |_, args, _| {
            Ok(args[0].clone())
        }),
        // The count of its calls, from a function that is stable.
        MockFunction {
            volatility: FunctionVolatility::Stable,
            ..callable(9106, "stamp", &[], INT, |_, _, count| {
                Ok(integer(count as i64))
            })
        },
        // The count of its calls, from a function that is volatile.
        MockFunction {
            volatility: FunctionVolatility::Volatile,
            ..callable(9107, "next", &[], INT, |_, _, count| {
                Ok(integer(count as i64))
            })
        },
        // The typer chooses the function, and the dialect has no implementation for it.
        callable(NOCODE.0, "nocode", &[INT], INT, |_, _, _| {
            unreachable!("the function has no implementation")
        }),
        callable(9109, "fail", &[INT], INT, |_, args, _| {
            Err(dialect_error("P0001", format!("fail({})", int(args[0]))))
        }),
        callable(9110, "pair", &[INT, INT], PAIR, |_, args, _| {
            let mut bytes = (int(args[0]) as i32).to_be_bytes().to_vec();
            bytes.extend((int(args[1]) as i32).to_be_bytes());
            Ok(Value::Blob(bytes))
        }),
        callable(9111, "pair_first", &[PAIR], INT, |_, args, _| {
            Ok(integer(pair(args[0]).0.into()))
        }),
        // The name of the collation of the call site.
        callable(9112, "collation_of", &[TEXT], TEXT, |context, _, _| {
            Ok(text_value(if context.site.input_collation == EXACT {
                "exact"
            } else {
                "none"
            }))
        }),
        // Written in SQL ([sql_function_body]). The binder inlines each call, so none runs.
        callable(9301, "add_one", &[INT], INT, run_sql_function),
        callable(9302, "add_self", &[INT], INT, run_sql_function),
        callable(9303, "forever", &[INT], INT, run_sql_function),
        callable(9304, "deep", &[INT], INT, run_sql_function),
        callable(9305, "plus_stamp", &[INT], INT, run_sql_function),
        callable(9306, "strict_nz", &[INT], INT, run_sql_function),
        callable(9307, "c_of", &[INT], TEXT, run_sql_function),
        output(INT_OUT, "int_out", &[INT]),
        output(TEXT_OUT, "text_out", &[TEXT]),
        output(BOOL_OUT, "bool_out", &[BOOL]),
        output(PAIR_OUT, "pair_out", &[PAIR]),
        output(INT_ARRAY_OUT, "int_array_out", &[INT_ARRAY]),
        output(TEXT_ARRAY_OUT, "text_array_out", &[TEXT_ARRAY]),
        MockFunction {
            volatility: FunctionVolatility::Volatile,
            ..output(RECORD_OUT, "record_out", &[RECORD])
        },
        function(INT_IN, "int_in", &[CSTRING, INT, INT], INT, |_, args, _| {
            // The arguments after the text are the type and its modifier.
            assert_eq!((int(args[1]), int(args[2])), (i64::from(INT.0), -1));
            text(args[0])
                .parse::<i32>()
                .map(|value| integer(value.into()))
                .map_err(|_| {
                    dialect_error(
                        "22P02",
                        format!(
                            "invalid input syntax for type integer: \"{}\"",
                            text(args[0])
                        ),
                    )
                })
        }),
        // Not strict, as the input function of a domain: it runs for NULL.
        MockFunction {
            strict: false,
            ..function(
                TEXT_IN,
                "text_in",
                &[CSTRING, INT, INT],
                TEXT,
                |_, args, _| {
                    assert_eq!((int(args[1]), int(args[2])), (i64::from(TEXT.0), -1));
                    Ok(args[0].clone())
                },
            )
        },
    ];

    fn find_function(id: FunctionId) -> Option<&'static MockFunction> {
        FUNCTIONS.iter().find(|function| function.id == id)
    }

    fn run_sql_function(_: &CallContext<'_>, _: &[&Value], _: usize) -> Result<Value> {
        unreachable!("a call of a function written in SQL is inlined")
    }

    fn sql_function_body(id: FunctionId) -> Option<Expr> {
        let parameter = || {
            Box::new(Expr::Parameter(ast::Parameter::indexed(
                std::num::NonZeroU32::new(1).unwrap(),
            )))
        };
        let call = |name: &str, args: Vec<Box<Expr>>| Expr::FunctionCall {
            name: ast::Name::exact(name.to_string()),
            distinctness: None,
            args,
            order_by: Vec::new(),
            within_group: Vec::new(),
            filter_over: ast::FunctionTail {
                filter_clause: None,
                over_clause: None,
            },
            schema_expr: Default::default(),
        };
        let one = || Box::new(Expr::Literal(Literal::Numeric("1".to_string())));
        Some(match id.0 {
            // $1 + 1
            9301 => Expr::Binary(parameter(), Operator::Add, one()),
            // $1 + $1: reads its parameter twice.
            9302 => Expr::Binary(parameter(), Operator::Add, parameter()),
            // forever($1): calls itself.
            9303 => call("forever", vec![parameter()]),
            // counted(counted(... $1 ...)), 40 calls deep.
            9304 => (0..40).fold(*parameter(), |inner, _| {
                call("counted", vec![Box::new(inner)])
            }),
            // $1 + stamp(): stable, in an immutable function.
            9305 => Expr::Binary(
                parameter(),
                Operator::Add,
                Box::new(call("stamp", Vec::new())),
            ),
            // nz($1): not strict, in a strict function.
            9306 => call("nz", vec![parameter()]),
            // (SELECT c FROM u WHERE u.a = $1): reads a table.
            9307 => {
                let mut parser =
                    turso_parser::parser::Parser::new(b"SELECT (SELECT c FROM u WHERE u.a = ?1)");
                let Some(ast::Cmd::Stmt(ast::Stmt::Select(select))) = parser.next_cmd().unwrap()
                else {
                    panic!("a SELECT parses to a SELECT");
                };
                let turso_core::ast::OneSelect::Select { mut columns, .. } = select.body.select
                else {
                    panic!("a plain SELECT");
                };
                let ast::ResultColumn::Expr(body, _) = columns.remove(0) else {
                    panic!("an expression column");
                };
                *body
            }
            _ => return None,
        })
    }

    struct MockCode {
        function: &'static MockFunction,
        calls: Calls,
    }

    impl std::fmt::Debug for MockCode {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.function.name)
        }
    }

    impl DialectScalarFunc for MockCode {
        fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
            let function = self.function;
            let site = context.site;
            assert_eq!(site.function, Some(function.id), "{}", function.name);
            let site_types: Vec<TypeId> = site.arguments.iter().map(|ty| ty.ty.id).collect();
            assert_eq!(site_types, function.args, "{}", function.name);
            assert_eq!(site.result.ty.id, function.result, "{}", function.name);
            let values: Vec<&Value> = args.iter().map(Register::get_value).collect();
            assert_eq!(values.len(), function.args.len(), "{}", function.name);
            for (value, ty) in values.iter().zip(function.args) {
                assert!(
                    !(function.strict && matches!(value, Value::Null)),
                    "the strict function {} ran on NULL",
                    function.name
                );
                assert_stored(value, *ty);
            }
            let count = count_call(&self.calls, function.name);
            let result = (function.run)(context, &values, count)?;
            assert_stored(&result, function.result);
            Ok(result)
        }
    }

    /// A key comparison function. It counts its calls as `<function>.keys`.
    #[derive(Debug)]
    struct MockComparison {
        function: FunctionId,
        calls: Calls,
    }

    impl DialectCompareFunc for MockComparison {
        fn compare(
            &self,
            site: &CallSite,
            lhs: ValueRef<'_>,
            rhs: ValueRef<'_>,
        ) -> Result<std::cmp::Ordering> {
            let function = find_function(self.function).expect("the function has code");
            assert_eq!(site.function, Some(function.id));
            let site_types: Vec<TypeId> = site.arguments.iter().map(|ty| ty.ty.id).collect();
            assert_eq!(site_types, function.args, "{}", function.name);
            let (lhs, rhs) = (lhs.to_owned()?, rhs.to_owned()?);
            for (value, ty) in [&lhs, &rhs].into_iter().zip(function.args) {
                assert!(!matches!(value, Value::Null), "a NULL key is compared");
                assert_stored(value, *ty);
            }
            count_call(&self.calls, &format!("{}.keys", function.name));
            compare_keys(function.id, site.input_collation, &lhs, &rhs)
        }

        fn infallible(&self, site: &CallSite) -> bool {
            // The comparison of two texts fails for the text `!`.
            site.function != Some(TEXT_CMP)
        }
    }

    /// The code of a typed node that names no function.
    #[derive(Debug)]
    struct MockNode {
        node: NodeOp,
        calls: Calls,
    }

    impl DialectScalarFunc for MockNode {
        fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
            let site = context.site;
            assert_eq!(site.function, None);
            assert_eq!(site.arguments.len(), args.len());
            let values: Vec<&Value> = args.iter().map(Register::get_value).collect();
            for (value, ty) in values.iter().zip(&site.arguments) {
                assert_stored(value, ty.ty.id);
            }
            match self.node {
                NodeOp::Array { ty, element, .. } => {
                    count_call(&self.calls, "array");
                    assert_eq!(site.result.ty.id, ty);
                    let values: Vec<Value> = values.into_iter().cloned().collect();
                    Ok(encode_array(element, &values))
                }
                NodeOp::Row { ty, ref colnames } => {
                    assert_eq!(*colnames, None);
                    count_call(&self.calls, "row");
                    assert_eq!(site.result.ty.id, ty);
                    let fields: Vec<Value> = values
                        .iter()
                        .zip(&site.arguments)
                        .map(|(value, ty)| match value {
                            Value::Null => Value::Null,
                            value => text_value(render(ty.ty.id, value)),
                        })
                        .collect();
                    Ok(encode_array(TEXT, &fields))
                }
                NodeOp::RowNullTest { is_null } => {
                    count_call(&self.calls, "row_null_test");
                    // A NULL row is NULL. A row that is not NULL is NULL when
                    // every field is NULL, and is not NULL when no field is.
                    Ok(boolean(match values[0] {
                        Value::Null => is_null,
                        row => decode_array(TEXT, row)
                            .iter()
                            .all(|field| matches!(field, Value::Null) == is_null),
                    }))
                }
                NodeOp::SqlValue { .. } => {
                    count_call(&self.calls, "sql_value");
                    Ok(text_value("today"))
                }
                NodeOp::LimitOffsetCheck { clause } => {
                    count_call(&self.calls, clause);
                    if !matches!(values[0], Value::Null) && int(values[0]) < 0 {
                        return Err(dialect_error("2201W", format!("negative {clause}")));
                    }
                    Ok(values[0].clone())
                }
                NodeOp::NthValueCount => {
                    count_call(&self.calls, "nth_value_count");
                    Ok(values[0].clone())
                }
                NodeOp::FrameOffset { .. } => {
                    count_call(&self.calls, "frame_offset");
                    if matches!(values[0], Value::Null) || int(values[0]) < 0 {
                        return Err(dialect_error("22013", "wrong frame offset".to_string()));
                    }
                    Ok(values[0].clone())
                }
                NodeOp::RangeBound {
                    bound,
                    preceding,
                    order,
                    nulls,
                    ..
                } => {
                    count_call(&self.calls, "range_bound");
                    let descending = order == turso_core::ast::SortOrder::Desc;
                    let is_end = bound == turso_core::dialect::FrameBoundPosition::End;
                    let row_is_null = matches!(values[0], Value::Null);
                    if row_is_null || matches!(values[1], Value::Null) {
                        // By default, core puts NULL first for ASC and last for DESC.
                        let nulls_first = nulls.map_or(!descending, |nulls| {
                            nulls == turso_core::ast::NullsOrder::First
                        });
                        let both = matches!((values[0], values[1]), (Value::Null, Value::Null));
                        return Ok(boolean(both || (row_is_null == nulls_first) == is_end));
                    }
                    let (row, current) = (int(values[0]), int(values[1]));
                    let offset = int(values[2]);
                    let edge = if preceding != descending {
                        current - offset
                    } else {
                        current + offset
                    };
                    Ok(boolean(if is_end != descending {
                        row <= edge
                    } else {
                        row >= edge
                    }))
                }
                NodeOp::Ntile => unreachable!("the test dialect has no ntile"),
                NodeOp::Relabel { .. } => {
                    unreachable!("the test dialect converts no relabeled value")
                }
                NodeOp::DomainNotNull { .. } | NodeOp::DomainCheck { .. } => {
                    unreachable!("the test dialect has no domains")
                }
                NodeOp::Subscript { .. } => {
                    unreachable!("the test dialect gives no implementation for a subscript")
                }
            }
        }
    }

    #[derive(Debug)]
    struct MockArray {
        element: TypeId,
        calls: Calls,
    }

    impl DialectArrayOps for MockArray {
        fn element(&self) -> ValueType {
            plain(self.element)
        }

        fn elements(&self, context: &CallContext<'_>, array: &Value) -> Result<Vec<Value>> {
            count_call(&self.calls, "array_elements");
            assert_eq!(
                element_type(context.site.arguments[0].ty.id),
                Some(self.element)
            );
            Ok(decode_array(self.element, array))
        }

        fn with_elements(
            &self,
            context: &CallContext<'_>,
            source: &Value,
            elements: Vec<Value>,
        ) -> Result<Value> {
            count_call(&self.calls, "array_with_elements");
            assert_eq!(decode_array(self.element, source).len(), elements.len());
            let element = element_type(context.site.result.ty.id).expect("the result is an array");
            Ok(encode_array(element, &elements))
        }
    }

    #[derive(Debug)]
    struct MockAggregate {
        function: FunctionId,
        calls: Calls,
    }

    impl MockAggregate {
        fn name(&self) -> &'static str {
            match self.function {
                COUNT_STAR => "count_star",
                COUNT => "count",
                SUM => "sum",
                LIST => "list",
                JOINED => "joined",
                other => unreachable!("{other:?} is no aggregate with code"),
            }
        }

        fn check_site(&self, site: &CallSite) {
            assert_eq!(site.function, Some(self.function));
            let site_types: Vec<TypeId> = site.arguments.iter().map(|ty| ty.ty.id).collect();
            let (args, result): (&[TypeId], TypeId) = match self.function {
                COUNT_STAR => (&[], INT),
                // count takes a value of each type.
                COUNT => (&site_types, INT),
                SUM => (&[INT], INT),
                LIST => (&[TEXT], TEXT),
                // The direct argument, and then the sorted argument.
                JOINED => (&[TEXT, TEXT], TEXT),
                other => unreachable!("{other:?} is no aggregate with code"),
            };
            assert_eq!(site_types, args, "{}", self.name());
            assert_eq!(site.result.ty.id, result, "{}", self.name());
        }
    }

    impl DialectAggFunc for MockAggregate {
        fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn AggregateState>> {
            self.check_site(context.site);
            count_call(&self.calls, &format!("{}.start", self.name()));
            Ok(Box::new(MockAggregateState {
                aggregate: MockAggregate {
                    function: self.function,
                    calls: self.calls.clone(),
                },
                count: 0,
                sum: None,
                texts: Vec::new(),
            }))
        }

        fn removes_rows(&self) -> bool {
            matches!(self.function, COUNT_STAR | COUNT | SUM)
        }
    }

    /// The state of one group. Each aggregate uses only its part.
    #[derive(Debug)]
    struct MockAggregateState {
        aggregate: MockAggregate,
        count: i64,
        sum: Option<i64>,
        texts: Vec<String>,
    }

    impl AggregateState for MockAggregateState {
        fn step(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<()> {
            let aggregate = &self.aggregate;
            aggregate.check_site(context.site);
            count_call(&aggregate.calls, &format!("{}.step", aggregate.name()));
            let values: Vec<&Value> = args.iter().map(Register::get_value).collect();
            // `joined` gets its direct argument in `finish`.
            let direct = usize::from(aggregate.function == JOINED);
            let types = &context.site.arguments[direct..];
            assert_eq!(values.len(), types.len());
            for (value, ty) in values.iter().zip(types) {
                assert_stored(value, ty.ty.id);
            }
            match (aggregate.function, values.as_slice()) {
                (COUNT_STAR, []) => self.count += 1,
                // Skip a NULL argument, like a strict transition function in PostgreSQL.
                (_, [Value::Null]) => {}
                (COUNT, [_]) => self.count += 1,
                (SUM, [value]) => self.sum = Some(self.sum.unwrap_or(0) + int(value)),
                (LIST | JOINED, [value]) => self.texts.push(text(value).to_string()),
                other => unreachable!("{other:?}"),
            }
            Ok(())
        }

        /// `sum` cannot take out the value 100, so core must start again.
        fn remove(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<bool> {
            let aggregate = &self.aggregate;
            aggregate.check_site(context.site);
            count_call(&aggregate.calls, &format!("{}.remove", aggregate.name()));
            match (aggregate.function, args) {
                (COUNT_STAR, []) => self.count -= 1,
                (_, [value]) if matches!(value.get_value(), Value::Null) => {}
                (COUNT, [_]) => self.count -= 1,
                (SUM, [value]) if int(value.get_value()) == 100 => return Ok(false),
                (SUM, [value]) => {
                    self.sum =
                        Some(self.sum.expect("the row is in the sum") - int(value.get_value()));
                }
                other => unreachable!("{other:?}"),
            }
            Ok(true)
        }

        fn finish(&mut self, context: &CallContext<'_>, direct_args: &[Register]) -> Result<Value> {
            self.result(context, direct_args, "finish")
        }

        fn value(&mut self, context: &CallContext<'_>) -> Result<Value> {
            self.result(context, &[], "value")
        }
    }

    impl MockAggregateState {
        /// The value so far. Also counts that `method` was called.
        fn result(
            &self,
            context: &CallContext<'_>,
            direct_args: &[Register],
            method: &str,
        ) -> Result<Value> {
            let aggregate = &self.aggregate;
            aggregate.check_site(context.site);
            count_call(&aggregate.calls, &format!("{}.{method}", aggregate.name()));
            Ok(match (aggregate.function, direct_args) {
                (COUNT_STAR | COUNT, []) => integer(self.count),
                (SUM, []) => self.sum.map_or(Value::Null, integer),
                (LIST, []) if self.texts.is_empty() => Value::Null,
                (LIST, []) => text_value(self.texts.join(",")),
                (JOINED, [separator]) => {
                    let separator = text(separator.get_value());
                    text_value(format!("{separator}:{}", self.texts.join(separator)))
                }
                other => unreachable!("{other:?}"),
            })
        }
    }

    /// The rows of `series(n)`. It counts its calls as `series`.
    #[derive(Debug)]
    struct MockSeries {
        calls: Calls,
    }

    impl DialectTableFunc for MockSeries {
        fn rows(
            &self,
            context: &CallContext<'_>,
            columns: &[ValueType],
            definitions: Option<&[String]>,
            args: &[Value],
        ) -> Result<TableFuncRows> {
            let site = context.site;
            assert_eq!(site.function, Some(SERIES));
            let site_types: Vec<TypeId> = site.arguments.iter().map(|ty| ty.ty.id).collect();
            assert_eq!(site_types, [INT]);
            assert_eq!(columns, [plain(INT)]);
            assert_eq!(definitions, None);
            let [count] = args else {
                unreachable!("series has one argument");
            };
            assert_stored(count, INT);
            count_call(&self.calls, "series");
            Ok(Box::new(
                (1..=int(count)).map(|n| Ok(IOResult::Done(vec![integer(n)]))),
            ))
        }
    }

    #[derive(Default)]
    pub(super) struct TypingDialect {
        typer: MockTyper,
        /// INSERT generates no key.
        generates_no_keys: bool,
    }

    impl TypingDialect {
        /// PostgreSQL's PRIMARY KEY rule: a missing key gets its DEFAULT.
        pub(super) fn with_keys_that_are_not_generated() -> Self {
            Self {
                generates_no_keys: true,
                ..Self::default()
            }
        }

        /// Takes the log of typer hooks called since the last call.
        pub(super) fn take_log(&self) -> Vec<String> {
            std::mem::take(&mut self.typer.log.lock().unwrap())
        }

        /// Makes the typer keep each literal as parsed, which a real typer must not do.
        pub(super) fn keep_literals(&self) {
            self.typer
                .keeps_literals
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        /// How many times the code `name` ran since [Self::reset_calls].
        pub(super) fn calls(&self, name: &str) -> usize {
            self.typer
                .calls
                .lock()
                .unwrap()
                .get(name)
                .copied()
                .unwrap_or(0)
        }

        pub(super) fn reset_calls(&self) {
            self.typer.calls.lock().unwrap().clear();
        }

        /// The search order that the last statement or column type got.
        pub(super) fn search_order(&self) -> Vec<turso_core::NamespaceRef> {
            self.typer.search_order.lock().unwrap().clone()
        }
    }

    #[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
    impl Dialect for TypingDialect {
        fn name(&self) -> &'static str {
            "typing-test"
        }

        fn facts(&self) -> &DialectFacts {
            const FACTS: DialectFacts = DialectFacts {
                names: NameFacts {
                    plain_with_query_sees_itself_and_later_queries: false,
                    binding_stops_at_first_error: true,
                    checks_window_clause: true,
                    ..SQLITE_FACTS.names
                },
                queries: QueryFacts {
                    compound_order_by_terms: CompoundOrderByTerms::FirstArmName,
                    // The typer's function checks each count (NodeOp::LimitOffsetCheck).
                    limit_offset_evaluation: LimitOffsetEvaluation::ByDialect,
                    // The test typer checks the offsets (NodeOp::FrameOffset).
                    frame_offset_evaluation: FrameOffsetEvaluation::ByDialect,
                    window_argument_evaluation: WindowArgumentEvaluation::WhenRead,
                    ..SQLITE_FACTS.queries
                },
                values: ValueFacts {
                    // The dialect's float type has NaN.
                    nan_is_a_value: true,
                    ..SQLITE_FACTS.values
                },
                schema: SchemaFacts {
                    // The typer converts a DEFAULT to the type of its column.
                    binds_names_at_create: true,
                    ..SQLITE_FACTS.schema
                },
                ..SQLITE_FACTS
            };
            const WITHOUT_GENERATED_KEYS: DialectFacts = DialectFacts {
                writes: WriteFacts {
                    generates_integer_primary_keys: false,
                    ..FACTS.writes
                },
                ..FACTS
            };
            if self.generates_no_keys {
                &WITHOUT_GENERATED_KEYS
            } else {
                &FACTS
            }
        }

        fn typer<'a>(
            &'a self,
            _schema: Option<&'a turso_core::schema::Schema>,
        ) -> Option<&'a dyn DialectTyper> {
            Some(&self.typer)
        }

        // The test typer gives no call a schema.
        fn qualify_calls_in_ddl(
            &self,
            statement: &str,
            _calls: &[WrittenCall],
            _typer: &dyn DialectTyper,
        ) -> Result<String> {
            Ok(statement.to_string())
        }

        fn checks(&self) -> &dyn DialectChecks {
            self
        }

        fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
            self
        }
    }

    #[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
    impl turso_core::dialect::StoredSql for TypingDialect {
        // Stored tables get their column types from this dialect, not the forwarded one.
        // SQLite tables keep engine types, because untyped engine statements read them.
        fn parse_table_sql(
            &self,
            schema: &turso_core::schema::Schema,
            sql: &str,
            root_page: i64,
        ) -> Result<BTreeTable> {
            let Stmt::CreateTable { tbl_name, .. } = SqliteDialect.parse_table_sql_ast(sql)? else {
                unreachable!("parse_table_sql_ast gives only CREATE TABLE");
            };
            if turso_core::schema::is_system_table(tbl_name.name.as_str()) {
                return SqliteDialect.parse_table_sql(schema, sql, root_page);
            }
            BTreeTable::from_stored_sql(self, sql, root_page, false)
        }
    }

    #[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
    impl DialectChecks for TypingDialect {
        // As in PostgreSQL: a generated column or an index can call only immutable functions.
        fn check_schema_expression_is_immutable(
            &self,
            kind: SelfReference,
            calls_not_immutable: &dyn Fn() -> Result<bool>,
        ) -> Result<()> {
            let checked = matches!(
                kind,
                SelfReference::GeneratedColumn
                    | SelfReference::IndexExpression
                    | SelfReference::PartialIndexWhere
            );
            if checked && calls_not_immutable()? {
                return Err(LimboError::ParseError(format!("{kind:?} is not immutable")));
            }
            Ok(())
        }

        // The typer checks the types of the columns. The other checks are not made.
        fn check_new_foreign_key(
            &self,
            schema: &turso_core::schema::Schema,
            key: &turso_core::schema::ForeignKey,
            table: &BTreeTable,
            _references_new_table: bool,
            _check_privilege: &dyn Fn(&[&str]) -> Result<()>,
        ) -> Result<()> {
            let parent = schema.get_btree_table(key.parent_namespace, key.parent_table.as_str());
            let Some(parent) = parent else {
                return Ok(());
            };
            for (child, parent_column) in key.child_columns.iter().zip(&key.parent_columns) {
                let (_, child) = table.get_column(child).unwrap();
                let (_, parent_column) = parent.get_column(parent_column).unwrap();
                self.typer.foreign_key_comparison(
                    key,
                    table.name.as_str(),
                    &child.name,
                    child.value_type().unwrap(),
                    &parent_column.name,
                    parent_column.value_type().unwrap(),
                )?;
            }
            Ok(())
        }

        // The typer checks column types.
        fn check_column_type(
            &self,
            _column: &ast::ColumnDefinition,
            _table_name: &str,
            _is_strict: bool,
        ) -> Result<()> {
            Ok(())
        }

        // The typer has no types for a sequence's state.
        fn check_reads_sequence_as_relation(&self) -> Result<()> {
            Err(LimboError::NotSupported(
                "reading a sequence as a relation is not supported".to_string(),
            ))
        }

        // As in PostgreSQL: the name of a table is the row of the table.
        fn check_whole_row_reference(&self, _missing_column: Refusal<'_>) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct MockTyper {
        log: Arc<Mutex<Vec<String>>>,
        keeps_literals: std::sync::atomic::AtomicBool,
        calls: Calls,
        search_order: Mutex<Vec<turso_core::NamespaceRef>>,
    }

    impl DialectTyper for MockTyper {
        // The mock reads no role and no clock: it types no `s.f()` and no `'now'::date`.
        fn statement_typer(
            &self,
            search_order: &[turso_core::NamespaceRef],
            _usage_role: &turso_core::UsageRole,
            _clock: &turso_core::dialect::StatementClock,
        ) -> Box<dyn StatementTyper> {
            *self.search_order.lock().unwrap() = search_order.to_vec();
            Box::new(MockStatement {
                log: self.log.clone(),
                keeps_literals: self
                    .keeps_literals
                    .load(std::sync::atomic::Ordering::Relaxed),
                parameters: Vec::new(),
            })
        }

        fn type_of_declaration(
            &self,
            ty: &ast::Type,
            _collation: Option<&ast::Name>,
            search_order: &[turso_core::NamespaceRef],
            _usage_role: &turso_core::UsageRole,
        ) -> Result<ValueType> {
            *self.search_order.lock().unwrap() = search_order.to_vec();
            named_type(&ty.name)
                .map(plain)
                .ok_or_else(|| type_error(format!("type \"{}\" does not exist", ty.name)))
        }

        fn declaration_of_type(
            &self,
            column: &str,
            ty: ValueType,
        ) -> Result<turso_core::dialect::DeclaredType> {
            let name = match ty.ty.id {
                INT => "integer",
                TEXT => "text",
                BOOL => "boolean",
                VARCHAR => "varchar",
                PAIR => "pair",
                ABS => "absint",
                INT_ARRAY => "intarray",
                TEXT_ARRAY => "textarray",
                other => {
                    return Err(dialect_error(
                        "42P16",
                        format!("column \"{column}\" has the type {} of no column", other.0),
                    ))
                }
            };
            Ok(turso_core::dialect::DeclaredType {
                ty: ast::Type {
                    namespace: None,
                    name: name.to_string(),
                    size: None,
                    array_dimensions: 0,
                },
                collation: None,
            })
        }

        fn boolean_type(&self) -> TypeId {
            BOOL
        }

        fn function_info(&self, function: FunctionId) -> FunctionProperties {
            let function = find_function(function);
            FunctionProperties {
                strict: function.is_none_or(|function| function.strict),
                volatility: function.map_or(FunctionVolatility::Immutable, |function| {
                    function.volatility
                }),
                result: DialectType::plain(function.map_or(TypeId(0), |function| function.result)),
                // The test dialect has no function of a sequence.
                sequence: None,
            }
        }

        // Each function of the test dialect can fail.
        fn node_properties(&self, node: &Typed) -> NodeProperties {
            let volatility = |function: &FunctionId| self.function_info(*function).volatility;
            let mut volatilities: Vec<_> = node.functions().iter().map(volatility).collect();
            if let Typed::CoerceViaIo { source, ty, .. } = node {
                let io = self.io_coercion(*source, *ty);
                volatilities.extend([io.output, io.input].iter().map(volatility));
            }
            NodeProperties {
                volatility: if matches!(node, Typed::SqlValueFunction { .. }) {
                    FunctionVolatility::Stable
                } else {
                    volatilities
                        .iter()
                        .copied()
                        .max()
                        .unwrap_or(FunctionVolatility::Immutable)
                },
                can_fail: !volatilities.is_empty()
                    || matches!(
                        node,
                        Typed::ArrayCoerce { .. }
                            | Typed::CoerceToDomain { .. }
                            | Typed::Array {
                                multidims: true,
                                ..
                            }
                            | Typed::ArraySubLink { .. }
                            | Typed::InlinableCall { .. }
                    ),
            }
        }

        // The mock has no collations, as in type_of_declaration.
        fn type_with_collation(&self, ty: ValueType, _collation: &ast::Name) -> Result<ValueType> {
            Ok(ty)
        }

        fn key_order(&self, ty: ValueType, need: KeyRequirement) -> Result<KeyOrder> {
            let (family, equal, less, compare) = match ty.ty.id {
                INT => (INT_FAMILY, INT_EQ.0, INT_LT.0, INT_CMP),
                TEXT => (TEXT_FAMILY, TEXT_EQ.0, TEXT_LT.0, TEXT_CMP),
                ABS => (ABS_FAMILY, ABS_EQ.0, ABS_LT.0, ABS_CMP),
                BIG => (INT_FAMILY, BIG_EQ.0, BIG_LT.0, BIG_CMP),
                other => {
                    return Err(type_error(format!(
                        "could not identify an {} operator for type {}",
                        match need {
                            KeyRequirement::Order => "ordering",
                            KeyRequirement::Equality | KeyRequirement::RecursiveUnion => "equality",
                        },
                        type_name(other)
                    )))
                }
            };
            // ABSINT has no hash function.
            if need == KeyRequirement::RecursiveUnion && ty.ty.id == ABS {
                return Err(type_error(
                    "could not implement recursive UNION".to_string(),
                ));
            }
            Ok(KeyOrder {
                family: Some(family),
                equal,
                less: Some(less),
                compare: Some(compare),
                hash: None,
                collation: ty.collation,
                // SQLite orders integers as int_cmp does, but not as abs_cmp or text_cmp do.
                native_order: matches!(ty.ty.id, INT | BIG),
            })
        }

        fn key_search(
            &self,
            operator: OperatorId,
            input_collation: CollationId,
            key: ValueType,
            key_side: BinaryExprSide,
        ) -> Result<Option<KeySearch>> {
            // Each operator of a family: its operand types and what it tests.
            let members = [
                (INT_EQ.0, INT, INT, Strategy::Equal),
                (INT_LT.0, INT, INT, Strategy::Less),
                (BIG_EQ.0, BIG, BIG, Strategy::Equal),
                (BIG_LT.0, BIG, BIG, Strategy::Less),
                (BIG_INT_EQ.0, BIG, INT, Strategy::Equal),
                (BIG_INT_LT.0, BIG, INT, Strategy::Less),
                (INT_BIG_EQ.0, INT, BIG, Strategy::Equal),
                (INT_BIG_LT.0, INT, BIG, Strategy::Less),
                (TEXT_EQ.0, TEXT, TEXT, Strategy::Equal),
                (TEXT_LT.0, TEXT, TEXT, Strategy::Less),
                (ABS_EQ.0, ABS, ABS, Strategy::Equal),
                (ABS_LT.0, ABS, ABS, Strategy::Less),
            ];
            let Some((_, left, right, strategy)) =
                members.into_iter().find(|member| member.0 == operator)
            else {
                return Ok(None);
            };
            // `5 < key` tests `key > 5`.
            let (key_type, probe_type, strategy) = match key_side {
                BinaryExprSide::Lhs => (left, right, strategy),
                BinaryExprSide::Rhs => (
                    right,
                    left,
                    match strategy {
                        Strategy::Equal => Strategy::Equal,
                        Strategy::Less => Strategy::Greater,
                        other => unreachable!("the test dialect has no operator for {other:?}"),
                    },
                ),
            };
            // An operator is in the key's family only when it takes the key's type.
            if key.ty.id != key_type {
                return Ok(None);
            }
            let order = self.key_order(key, KeyRequirement::Order)?;
            if order.collation != input_collation {
                return Ok(None);
            }
            // Cross-type search works only for a BIGINT key and an INTEGER value, so a test sees
            // which answer the planner reads.
            if key_type != probe_type && (key_type, probe_type) != (BIG, INT) {
                return Ok(None);
            }
            Ok(Some(KeySearch { strategy, order }))
        }

        // The test dialect has no hash functions.
        fn hash_keys(
            &self,
            _operator: OperatorId,
            _input_collation: CollationId,
            _lhs: (&Expr, ValueType),
            _rhs: (&Expr, ValueType),
        ) -> Result<Option<HashKeys>> {
            Ok(None)
        }

        fn call_schema_qualifier(&self, _target: CallTarget) -> Option<String> {
            None
        }

        fn primary_key_is_row_id(&self, ty: ValueType) -> Result<bool> {
            // ABSINT stores an integer too, but its order is not the row id order.
            Ok(matches!(ty.ty.id, INT | BIG))
        }

        fn sql_function_body(
            &self,
            function: FunctionId,
        ) -> Result<Option<turso_core::dialect::SqlFunctionBody>> {
            Ok(
                sql_function_body(function).map(|body| turso_core::dialect::SqlFunctionBody {
                    name: find_function(function)
                        .expect("a function written in SQL is in FUNCTIONS")
                        .name
                        .to_string(),
                    body,
                }),
            )
        }

        // Compares stored values of two columns of the same type, and refuses two types.
        fn foreign_key_comparison(
            &self,
            _fk: &turso_core::schema::ForeignKey,
            _child_table: &str,
            child_column: &str,
            child: ValueType,
            parent_column: &str,
            parent: ValueType,
        ) -> Result<turso_core::dialect::ForeignKeyComparison> {
            if child.ty.id == parent.ty.id {
                return Ok(turso_core::dialect::ForeignKeyComparison::StoredValues);
            }
            Err(type_error(format!(
                "foreign key columns {child_column} and {parent_column} have other types"
            )))
        }

        fn scalar_func(&self, request: ScalarRequest) -> Result<Arc<dyn DialectScalarFunc>> {
            match request {
                ScalarRequest::Function(function) => match find_function(function) {
                    Some(function) if function.id != NOCODE => Ok(Arc::new(MockCode {
                        function,
                        calls: self.calls.clone(),
                    })),
                    _ => Err(LimboError::NotSupported(format!(
                        "the test dialect has no implementation for function {}",
                        function.0
                    ))),
                },
                ScalarRequest::Node(node) => {
                    let has_code = match node {
                        NodeOp::Array {
                            ty,
                            element,
                            multidims,
                        } => element_type(ty) == Some(element) && !multidims,
                        NodeOp::Row { ty, .. } => ty == RECORD,
                        NodeOp::RowNullTest { .. }
                        | NodeOp::LimitOffsetCheck { .. }
                        | NodeOp::NthValueCount
                        | NodeOp::Ntile
                        | NodeOp::FrameOffset { .. }
                        | NodeOp::RangeBound { .. } => true,
                        NodeOp::SqlValue { function, .. } => {
                            function == ast::SqlValueFunction::CurrentDate
                        }
                        NodeOp::Relabel { .. } => {
                            unreachable!("the test dialect converts no relabeled value")
                        }
                        NodeOp::Subscript { .. } => false,
                        NodeOp::DomainNotNull { .. } | NodeOp::DomainCheck { .. } => {
                            unreachable!("the test dialect has no domains")
                        }
                    };
                    if !has_code {
                        return Err(LimboError::NotSupported(format!(
                            "the test dialect has no implementation for {node:?}"
                        )));
                    }
                    Ok(Arc::new(MockNode {
                        node,
                        calls: self.calls.clone(),
                    }))
                }
            }
        }

        fn sequence_of(&self, _value: &ast::Datum) -> Result<(turso_core::NamespaceRef, String)> {
            unreachable!("the test dialect has no function of a sequence")
        }

        fn compare_func(&self, function: FunctionId) -> Result<Arc<dyn DialectCompareFunc>> {
            match function {
                INT_CMP | TEXT_CMP | ABS_CMP | BIG_CMP => Ok(Arc::new(MockComparison {
                    function,
                    calls: self.calls.clone(),
                })),
                other => unreachable!("{other:?} is no comparison function"),
            }
        }

        fn agg_func(&self, request: AggregateRequest) -> Result<Arc<dyn DialectAggFunc>> {
            match request {
                AggregateRequest::Function(
                    function @ (COUNT_STAR | COUNT | SUM | LIST | JOINED),
                )
                | AggregateRequest::Moving(function @ (COUNT_STAR | COUNT | SUM | LIST)) => {
                    Ok(Arc::new(MockAggregate {
                        function,
                        calls: self.calls.clone(),
                    }))
                }
                AggregateRequest::Function(other) | AggregateRequest::Moving(other) => {
                    Err(LimboError::NotSupported(format!(
                        "the test dialect has no implementation for aggregate {}",
                        other.0
                    )))
                }
                AggregateRequest::ArraySubLink { column } => {
                    Err(LimboError::NotSupported(format!(
                        "the test dialect has no ARRAY subquery of type {}",
                        type_name(column.ty.id)
                    )))
                }
            }
        }

        fn window_func(&self, function: FunctionId) -> Result<DialectWindowFunc> {
            let func = match function {
                RANK => WindowFunc::Rank,
                PREVIOUS => WindowFunc::Lag,
                FRAME_VALUE => WindowFunc::NthValue,
                other => {
                    return Err(LimboError::NotSupported(format!(
                        "the test dialect has no implementation for window function {}",
                        other.0
                    )))
                }
            };
            Ok(DialectWindowFunc {
                func,
                checks_ignored_frame: function == PREVIOUS,
            })
        }

        fn table_func(&self, function: FunctionId) -> Result<Arc<dyn DialectTableFunc>> {
            match function {
                SERIES => Ok(Arc::new(MockSeries {
                    calls: self.calls.clone(),
                })),
                other => Err(LimboError::NotSupported(format!(
                    "the test dialect has no implementation for function {} in FROM",
                    other.0
                ))),
            }
        }

        fn array_ops(&self, array: ValueType) -> Result<Arc<dyn DialectArrayOps>> {
            match element_type(array.ty.id) {
                Some(element) => Ok(Arc::new(MockArray {
                    element,
                    calls: self.calls.clone(),
                })),
                None => Err(LimboError::NotSupported(format!(
                    "the test dialect has no array code for type {}",
                    type_name(array.ty.id)
                ))),
            }
        }

        fn io_coercion(&self, source: TypeId, target: TypeId) -> IoCoercion {
            let output = match source {
                INT => INT_OUT,
                TEXT => TEXT_OUT,
                BOOL => BOOL_OUT,
                PAIR => PAIR_OUT,
                INT_ARRAY => INT_ARRAY_OUT,
                TEXT_ARRAY => TEXT_ARRAY_OUT,
                RECORD => RECORD_OUT,
                VARCHAR => VARCHAR_OUT,
                other => unreachable!("no cast reads type {}", type_name(other)),
            };
            let input = match target {
                INT => INT_IN,
                TEXT => TEXT_IN,
                PAIR => PAIR_IN,
                other => unreachable!("no cast gives type {}", type_name(other)),
            };
            IoCoercion {
                output,
                text: plain(CSTRING),
                input,
                input_arguments: vec![
                    (Datum::Integer(target.0.into()), plain(INT)),
                    (Datum::Integer(-1), plain(INT)),
                ],
            }
        }

        fn output_function(&self, ty: TypeId) -> (FunctionId, ValueType) {
            unreachable!(
                "the test dialect shows no values of a failed constraint, so it asks for no \
                 output function of type {}",
                type_name(ty)
            )
        }

        fn relabel_changes_stored_form(&self, _ty: TypeId) -> bool {
            // The relabeled types of the test dialect are text types with the same stored form.
            false
        }

        fn domain_constraints(
            &self,
            _domain: TypeId,
        ) -> turso_core::Result<turso_core::dialect::DomainConstraints> {
            unreachable!("the test dialect has no domains")
        }

        fn type_default(&self, _ty: TypeId) -> turso_core::Result<Option<Expr>> {
            // The types of the test dialect have no DEFAULT.
            Ok(None)
        }
    }

    struct MockStatement {
        log: Arc<Mutex<Vec<String>>>,
        keeps_literals: bool,
        /// The type of each parameter that an expression gave a type.
        parameters: Vec<Option<TypeId>>,
    }

    /// The arguments of the call `call`, which the typer replaces.
    fn take_arguments(call: &mut Expr) -> Vec<Expr> {
        match std::mem::take(call) {
            Expr::FunctionCall { args, .. } => args.into_iter().map(|arg| *arg).collect(),
            other => unreachable!("not a call with arguments: {other}"),
        }
    }

    fn typed(node: Typed) -> Expr {
        Expr::Typed(Box::new(node))
    }

    impl MockStatement {
        fn log(&self, entry: String) {
            self.log.lock().unwrap().push(entry);
        }

        fn type_of(&self, expr: &Expr, context: &dyn ColumnTypes) -> TypeId {
            self.value_type(expr, context).ty.id
        }

        /// Gives `expr` the type `ty`, when it is a constant or a parameter
        /// with no type yet. Returns the type that `expr` then has.
        fn settle(&mut self, expr: &mut Expr, ty: TypeId, context: &dyn ColumnTypes) -> TypeId {
            if let Expr::Typed(typed) = expr {
                match &mut **typed {
                    Typed::Const {
                        value,
                        ty: const_type,
                        ..
                    } if const_type.id == UNKNOWN => {
                        match (&*value, ty) {
                            (Datum::Text(text), INT | ABS | BIG) => {
                                *value = Datum::Integer(text.parse().unwrap_or(0));
                            }
                            (Datum::Text(text), BOOL) => {
                                *value = Datum::Integer(i64::from(text == "t"));
                            }
                            _ => {}
                        }
                        *const_type = DialectType::plain(ty);
                    }
                    Typed::Param {
                        parameter,
                        ty: param_type,
                        ..
                    } if param_type.id == UNKNOWN => {
                        *param_type = DialectType::plain(ty);
                        let index = parameter.index.get() as usize - 1;
                        if self.parameters.len() <= index {
                            self.parameters.resize(index + 1, None);
                        }
                        self.parameters[index] = Some(ty);
                    }
                    _ => {}
                }
            }
            self.type_of(expr, context)
        }

        /// Gives the common type of `exprs` to each untyped constant among them, and returns it.
        /// Fails when two of them have different types.
        fn settle_all(
            &mut self,
            exprs: &mut [Expr],
            what: &str,
            context: &dyn ColumnTypes,
        ) -> Result<TypeId> {
            let mut common = UNKNOWN;
            for expr in exprs.iter() {
                let ty = self.type_of(expr, context);
                if ty == UNKNOWN {
                    continue;
                }
                if common != UNKNOWN && common != ty {
                    return Err(type_error(format!(
                        "{what} types {} and {} cannot be matched",
                        type_name(common),
                        type_name(ty)
                    )));
                }
                common = ty;
            }
            if common == UNKNOWN {
                common = TEXT;
            }
            for expr in exprs.iter_mut() {
                self.settle(expr, common, context);
            }
            Ok(common)
        }

        /// The operator `name` for `left` and `right`. An untyped constant takes the other's type.
        fn choose_operator(
            &mut self,
            name: &str,
            left: &mut Expr,
            right: &mut Expr,
            context: &dyn ColumnTypes,
        ) -> Result<((OperatorId, FunctionId), TypeId)> {
            let (left_type, right_type) =
                (self.type_of(left, context), self.type_of(right, context));
            let wanted = match (left_type, right_type) {
                (UNKNOWN, UNKNOWN) => TEXT,
                (UNKNOWN, other) | (other, UNKNOWN) => other,
                (left, _) => left,
            };
            let mut left_type = self.settle(left, wanted, context);
            let mut right_type = self.settle(right, wanted, context);
            if (left_type, right_type) == (INT, ABS) {
                self.convert(left, ABS, context);
                left_type = ABS;
            } else if (left_type, right_type) == (ABS, INT) {
                self.convert(right, ABS, context);
                right_type = ABS;
            }
            match (name, left_type, right_type) {
                ("=", ABS, ABS) => Ok((ABS_EQ, BOOL)),
                ("<", ABS, ABS) => Ok((ABS_LT, BOOL)),
                ("=", BIG, BIG) => Ok((BIG_EQ, BOOL)),
                ("<", BIG, BIG) => Ok((BIG_LT, BOOL)),
                ("=", BIG, INT) => Ok((BIG_INT_EQ, BOOL)),
                ("<", BIG, INT) => Ok((BIG_INT_LT, BOOL)),
                ("=", INT, BIG) => Ok((INT_BIG_EQ, BOOL)),
                ("<", INT, BIG) => Ok((INT_BIG_LT, BOOL)),
                ("+", INT, INT) => Ok((INT_ADD, INT)),
                ("%", INT, INT) => Ok((INT_GLUE, INT)),
                ("=", INT, INT) => Ok((INT_EQ, BOOL)),
                ("<", INT, INT) => Ok((INT_LT, BOOL)),
                ("=", TEXT, TEXT) => Ok((TEXT_EQ, BOOL)),
                ("<", TEXT, TEXT) => Ok((TEXT_LT, BOOL)),
                ("||", TEXT, TEXT) => Ok((TEXT_CONCAT, TEXT)),
                _ => Err(type_error(format!(
                    "operator does not exist: {} {name} {}",
                    type_name(left_type),
                    type_name(right_type)
                ))),
            }
        }

        /// The collation a function uses: the one collation that an argument has.
        fn input_collation(&self, args: &[&Expr], context: &dyn ColumnTypes) -> CollationId {
            args.iter()
                .map(|arg| self.value_type(arg, context).collation)
                .find(|collation| *collation != CollationId::NONE)
                .unwrap_or(CollationId::NONE)
        }

        fn operator(
            &mut self,
            name: &str,
            left: Expr,
            right: Expr,
            context: &dyn ColumnTypes,
        ) -> Result<Expr> {
            let (mut left, mut right) = (left, right);
            let (ids, result) = self.choose_operator(name, &mut left, &mut right, context)?;
            let input_collation = self.input_collation(&[&left, &right], context);
            Ok(typed(Typed::Op {
                operator: ids.0,
                function: ids.1,
                args: vec![left, right],
                result,
                collation: CollationId::NONE,
                input_collation,
            }))
        }

        /// Converts `expr` to `target` as an assignment does. The only cast is integer to text,
        /// and text and varchar have the same stored form.
        fn convert(
            &mut self,
            expr: &mut Expr,
            target: TypeId,
            context: &dyn ColumnTypes,
        ) -> Option<()> {
            match self.settle(expr, target, context) {
                ty if ty == target => Some(()),
                INT if target == TEXT => {
                    let arg = std::mem::take(expr);
                    *expr = typed(Typed::Func {
                        function: INT_TO_TEXT,
                        args: vec![arg],
                        result: DialectType::plain(TEXT),
                        collation: CollationId::NONE,
                        input_collation: CollationId::NONE,
                        format: turso_core::ast::CoercionForm::ExplicitCall,
                    });
                    Some(())
                }
                INT if matches!(target, ABS | BIG) => {
                    let arg = std::mem::take(expr);
                    *expr = typed(Typed::Relabel {
                        arg,
                        ty: DialectType::plain(target),
                        collation: CollationId::NONE,
                        format: turso_core::ast::CoercionForm::ImplicitCast,
                    });
                    Some(())
                }
                TEXT | VARCHAR if matches!(target, TEXT | VARCHAR) => {
                    let arg = std::mem::take(expr);
                    *expr = typed(Typed::Relabel {
                        arg,
                        ty: DialectType::plain(target),
                        collation: CollationId::NONE,
                        format: turso_core::ast::CoercionForm::ImplicitCast,
                    });
                    Some(())
                }
                _ => None,
            }
        }

        /// `CAST(expr AS target)`.
        fn cast(
            &mut self,
            mut expr: Expr,
            target: TypeId,
            context: &dyn ColumnTypes,
        ) -> Result<Expr> {
            let source = self.settle(&mut expr, target, context);
            Ok(match (source, target) {
                (source, target) if source == target => expr,
                (TEXT | VARCHAR, TEXT | VARCHAR) => typed(Typed::Relabel {
                    arg: expr,
                    ty: DialectType::plain(target),
                    collation: CollationId::NONE,
                    format: turso_core::ast::CoercionForm::ImplicitCast,
                }),
                // An array cast converts each element, which the node reads as a CaseTest.
                (INT_ARRAY, TEXT_ARRAY) => typed(Typed::ArrayCoerce {
                    arg: expr,
                    element: typed(Typed::CoerceViaIo {
                        arg: typed(Typed::CaseTest {
                            ty: DialectType::plain(INT),
                            collation: CollationId::NONE,
                        }),
                        source: INT,
                        ty: TEXT,
                        collation: CollationId::NONE,
                        format: turso_core::ast::CoercionForm::ImplicitCast,
                    }),
                    ty: DialectType::plain(TEXT_ARRAY),
                    collation: CollationId::NONE,
                    format: turso_core::ast::CoercionForm::ImplicitCast,
                }),
                // The only cast function is the assignment cast, so other casts go through text.
                (_, INT | TEXT | PAIR) => typed(Typed::CoerceViaIo {
                    arg: expr,
                    source,
                    ty: target,
                    collation: CollationId::NONE,
                    format: turso_core::ast::CoercionForm::ImplicitCast,
                }),
                _ => {
                    return Err(type_error(format!(
                        "cannot cast type {} to {}",
                        type_name(source),
                        type_name(target)
                    )))
                }
            })
        }

        /// The typed node for a call that is not a function call, such as `nan()`.
        /// None for any other name.
        fn special_call(
            &mut self,
            name: &str,
            types: &[TypeId],
            call: &mut Expr,
            context: &dyn ColumnTypes,
        ) -> Result<Option<(Typed, TypeId)>> {
            let node = match (name, types) {
                ("arr", [_, ..]) => {
                    let mut elements = take_arguments(call);
                    let element = self.settle_all(&mut elements, "ARRAY", context)?;
                    let ty = match element {
                        INT => INT_ARRAY,
                        TEXT => TEXT_ARRAY,
                        other => {
                            return Err(type_error(format!(
                                "could not find array type for data type {}",
                                type_name(other)
                            )))
                        }
                    };
                    let node = Typed::Array {
                        ty,
                        element,
                        elements,
                        multidims: false,
                        collation: CollationId::NONE,
                    };
                    (node, ty)
                }
                // The float constant NaN.
                ("nan", []) => {
                    *call = Expr::default();
                    let node = Typed::Const {
                        value: Datum::Float(f64::NAN.to_bits()),
                        ty: DialectType::plain(FLOAT),
                        collation: CollationId::NONE,
                    };
                    (node, FLOAT)
                }
                // An array of integers with no element.
                ("arr0", []) => {
                    *call = Expr::default();
                    let node = Typed::Array {
                        ty: INT_ARRAY,
                        element: INT,
                        elements: vec![],
                        multidims: false,
                        collation: CollationId::NONE,
                    };
                    (node, INT_ARRAY)
                }
                // An array of arrays, for which the dialect has no function.
                ("arr2", [INT_ARRAY]) => {
                    let node = Typed::Array {
                        ty: INT_ARRAY,
                        element: INT,
                        elements: take_arguments(call),
                        multidims: true,
                        collation: CollationId::NONE,
                    };
                    (node, INT_ARRAY)
                }
                ("rec", [_, ..]) => {
                    let mut args = take_arguments(call);
                    for arg in &mut args {
                        self.settle(arg, TEXT, context);
                    }
                    (
                        Typed::Row {
                            args,
                            ty: RECORD,
                            format: turso_core::ast::CoercionForm::ImplicitCast,
                        },
                        RECORD,
                    )
                }
                ("row_is_null" | "row_is_not_null", [RECORD]) => {
                    let node = Typed::RowNullTest {
                        arg: take_arguments(call).remove(0),
                        is_null: name == "row_is_null",
                    };
                    (node, BOOL)
                }
                ("nullif", [_, _]) => {
                    let mut args = take_arguments(call);
                    let (mut right, mut left) = (args.pop().unwrap(), args.pop().unwrap());
                    let (ids, _) = self.choose_operator("=", &mut left, &mut right, context)?;
                    let ty = self.type_of(&left, context);
                    let input_collation = self.input_collation(&[&left, &right], context);
                    let node = Typed::NullIf {
                        operator: ids.0,
                        function: ids.1,
                        left,
                        right,
                        result: DialectType::plain(ty),
                        collation: CollationId::NONE,
                        input_collation,
                    };
                    (node, ty)
                }
                ("coalesce", [_, ..]) => {
                    let mut args = take_arguments(call);
                    let ty = self.settle_all(&mut args, "COALESCE", context)?;
                    let node = Typed::Coalesce {
                        ty,
                        collation: CollationId::NONE,
                        args,
                    };
                    (node, ty)
                }
                ("greatest" | "least", [_, ..]) => {
                    let mut args = take_arguments(call);
                    let ty = self.settle_all(&mut args, "GREATEST", context)?;
                    if ty != INT {
                        return Err(type_error(format!(
                            "could not identify a comparison function for type {}",
                            type_name(ty)
                        )));
                    }
                    let node = Typed::MinMax {
                        greatest: name == "greatest",
                        ty,
                        compare: INT_CMP,
                        args,
                        collation: CollationId::NONE,
                        input_collation: CollationId::NONE,
                    };
                    (node, ty)
                }
                // `row_lt(a, b, c, d)` is `(a, b) < (c, d)`, and so on.
                ("row_lt" | "row_le" | "row_ge" | "row_gt", [_, _, _, _]) => {
                    let mut args = take_arguments(call);
                    for arg in &mut args {
                        self.settle(arg, INT, context);
                    }
                    let right = args.split_off(2);
                    let strategy = match name {
                        "row_lt" => Strategy::Less,
                        "row_le" => Strategy::LessEqual,
                        "row_ge" => Strategy::GreaterEqual,
                        _ => Strategy::Greater,
                    };
                    let node = Typed::RowCompare {
                        strategy,
                        operators: vec![INT_LT.0; 2],
                        compares: vec![INT_CMP; 2],
                        input_collations: vec![CollationId::NONE; 2],
                        left: args,
                        right,
                    };
                    (node, BOOL)
                }
                (
                    "is_true" | "is_not_true" | "is_false" | "is_not_false" | "is_unknown"
                    | "is_not_unknown",
                    [BOOL | UNKNOWN],
                ) => {
                    let mut arg = take_arguments(call).remove(0);
                    self.settle(&mut arg, BOOL, context);
                    let test = match name {
                        "is_true" => ast::BooleanTest::IsTrue,
                        "is_not_true" => ast::BooleanTest::IsNotTrue,
                        "is_false" => ast::BooleanTest::IsFalse,
                        "is_not_false" => ast::BooleanTest::IsNotFalse,
                        "is_unknown" => ast::BooleanTest::IsUnknown,
                        _ => ast::BooleanTest::IsNotUnknown,
                    };
                    (Typed::BooleanTest { arg, test }, BOOL)
                }
                // `scalar = ANY (array)` and similar. `same` is an equality that is not strict.
                ("eq_any" | "eq_all" | "same_any" | "same_all", [INT | UNKNOWN, INT_ARRAY]) => {
                    let mut args = take_arguments(call);
                    let (array, mut scalar) = (args.pop().unwrap(), args.pop().unwrap());
                    self.settle(&mut scalar, INT, context);
                    let ids = if name.starts_with("eq") {
                        INT_EQ
                    } else {
                        INT_SAME
                    };
                    let node = Typed::ScalarArrayOp {
                        operator: ids.0,
                        function: ids.1,
                        any: name.ends_with("any"),
                        scalar,
                        array,
                        input_collation: CollationId::NONE,
                    };
                    (node, BOOL)
                }
                _ => return Ok(None),
            };
            Ok(Some(node))
        }
    }

    impl StatementTyper for MockStatement {
        fn type_node(&mut self, node: &mut Expr, context: &dyn ColumnTypes) -> Result<()> {
            let name: &'static str = (&*node).into();
            self.log(format!("type_node {name}"));
            if self.keeps_literals && matches!(node, Expr::Literal(_)) {
                return Ok(());
            }
            let constant = |value: Datum, ty: TypeId| {
                typed(Typed::Const {
                    value,
                    ty: DialectType::plain(ty),
                    collation: CollationId::NONE,
                })
            };
            match std::mem::take(node) {
                Expr::Literal(Literal::Numeric(number)) => {
                    *node = constant(Datum::Integer(number.parse().unwrap()), INT);
                }
                Expr::Literal(Literal::String(text)) => {
                    *node = constant(Datum::Text(text.trim_matches('\'').to_string()), UNKNOWN);
                }
                Expr::Literal(Literal::Null) => *node = constant(Datum::Null, UNKNOWN),
                Expr::Literal(Literal::CurrentDate) => {
                    *node = typed(Typed::SqlValueFunction {
                        function: ast::SqlValueFunction::CurrentDate,
                        ty: DialectType::plain(TEXT),
                    });
                }
                // A value function for which the dialect has no function.
                Expr::Literal(Literal::CurrentTime) => {
                    *node = typed(Typed::SqlValueFunction {
                        function: ast::SqlValueFunction::CurrentTime,
                        ty: DialectType::plain(TEXT),
                    });
                }
                Expr::Parameter(parameter) => {
                    *node = typed(Typed::Param {
                        parameter,
                        ty: DialectType::plain(UNKNOWN),
                        collation: CollationId::NONE,
                    });
                }
                Expr::Binary(left, operator @ (Operator::And | Operator::Or), right) => {
                    let (mut left, mut right) = (left, right);
                    for operand in [&mut left, &mut right] {
                        let ty = self.settle(operand, BOOL, context);
                        if ty != BOOL {
                            return Err(type_error(format!(
                                "argument of {operator} must be type boolean, not type {}",
                                type_name(ty)
                            )));
                        }
                    }
                    *node = Expr::Binary(left, operator, right);
                }
                // `left IS NOT right` is `left IS DISTINCT FROM right`.
                Expr::Binary(left, operator @ (Operator::Is | Operator::IsNot), right) => {
                    let (mut left, mut right) = (*left, *right);
                    let (ids, _) = self.choose_operator("=", &mut left, &mut right, context)?;
                    let input_collation = self.input_collation(&[&left, &right], context);
                    let distinct = typed(Typed::DistinctFrom {
                        operator: ids.0,
                        function: ids.1,
                        left,
                        right,
                        input_collation,
                    });
                    *node = if operator == Operator::Is {
                        Expr::Unary(ast::UnaryOperator::Not, Box::new(distinct))
                    } else {
                        distinct
                    };
                }
                Expr::Binary(left, operator, right) => {
                    let name = operator_name(operator).ok_or_else(|| {
                        type_error(format!("operator does not exist: {operator}"))
                    })?;
                    *node = self.operator(name, *left, *right, context)?;
                }
                // The equality of two columns that JOIN USING names.
                Expr::Unresolved(unresolved) => match *unresolved {
                    ast::Unresolved::Operator {
                        name,
                        left: Some(left),
                        right,
                    } => *node = self.operator(&name.name, left, right, context)?,
                    // The row of each table has the type record.
                    ast::Unresolved::WholeRow(row) => {
                        *node = typed(Typed::WholeRow {
                            table: row.table,
                            row_id: row.row_id,
                            fields: row.fields,
                            colnames: None,
                            ty: RECORD,
                        });
                    }
                    other => {
                        return Err(LimboError::NotSupported(format!(
                            "the test dialect does not type {other:?}"
                        )))
                    }
                },
                // The dialect has no `<=`, so `x BETWEEN a AND b` is `NOT x < a AND NOT b < x`.
                Expr::Between {
                    lhs,
                    not,
                    start,
                    end,
                } => {
                    let negate = |expr| Expr::Unary(ast::UnaryOperator::Not, Box::new(expr));
                    let low = self.operator("<", (*lhs).clone(), *start, context)?;
                    let high = self.operator("<", *end, *lhs, context)?;
                    let between =
                        Expr::Binary(Box::new(negate(low)), Operator::And, Box::new(negate(high)));
                    *node = if not { negate(between) } else { between };
                }
                // `x IN (a, b)` is `x = a OR x = b`.
                Expr::InList { lhs, not, rhs } => {
                    let mut any = None;
                    for value in rhs {
                        let equal = self.operator("=", (*lhs).clone(), *value, context)?;
                        any = Some(match any {
                            Some(any) => Expr::Binary(Box::new(any), Operator::Or, Box::new(equal)),
                            None => equal,
                        });
                    }
                    let any = any.expect("the parser refuses an empty list");
                    *node = if not {
                        Expr::Unary(ast::UnaryOperator::Not, Box::new(any))
                    } else {
                        any
                    };
                }
                Expr::Case {
                    base,
                    when_then_pairs,
                    else_expr,
                } => {
                    let mut base = base.map(|base| *base);
                    let base_type = base.as_mut().map(|base| self.settle(base, TEXT, context));
                    let mut conditions = Vec::new();
                    let mut results = Vec::new();
                    for (when, then) in when_then_pairs {
                        conditions.push(match base_type {
                            // Compare the CASE operand, computed once, with the value.
                            Some(ty) => {
                                let operand = typed(Typed::CaseTest {
                                    ty: DialectType::plain(ty),
                                    collation: CollationId::NONE,
                                });
                                self.operator("=", operand, *when, context)?
                            }
                            None => {
                                let mut when = *when;
                                let ty = self.settle(&mut when, BOOL, context);
                                if ty != BOOL {
                                    return Err(type_error(format!(
                                        "argument of CASE/WHEN must be type boolean, not type {}",
                                        type_name(ty)
                                    )));
                                }
                                when
                            }
                        });
                        results.push(*then);
                    }
                    let has_default = else_expr.is_some();
                    results.extend(else_expr.map(|default| *default));
                    let ty = self.settle_all(&mut results, "CASE", context)?;
                    let default = has_default.then(|| results.pop().unwrap());
                    *node = typed(Typed::Case {
                        ty,
                        collation: CollationId::NONE,
                        arg: base,
                        whens: conditions.into_iter().zip(results).collect(),
                        default,
                    });
                }
                Expr::Cast { expr, type_name } => {
                    let name = type_name.map(|ty| ty.name).unwrap_or_default();
                    let target = named_type(&name)
                        .ok_or_else(|| type_error(format!("type \"{name}\" does not exist")))?;
                    *node = self.cast(*expr, target, context)?;
                }
                Expr::Collate(arg, _name) => {
                    let mut arg = *arg;
                    let ty = self.settle(&mut arg, TEXT, context);
                    if ty != TEXT {
                        return Err(type_error(format!(
                            "collations are not supported by type {}",
                            type_name(ty)
                        )));
                    }
                    *node = typed(Typed::Collate {
                        arg,
                        ty: DialectType::plain(TEXT),
                        collation: EXACT,
                    });
                }
                // Compares the left side of IN with the subquery column, which is a CaseTest node.
                Expr::SubqueryResult {
                    subquery_id,
                    lhs: Some(lhs),
                    not_in,
                    query_type:
                        ast::SubqueryType::In {
                            cursor_id,
                            affinity_str,
                            tests: _tests,
                            scan,
                            row_test,
                        },
                } => {
                    let [column] = context.subquery_columns(subquery_id)[..] else {
                        return Err(LimboError::NotSupported(
                            "the test dialect compares one column of a subquery".to_string(),
                        ));
                    };
                    let column = typed(Typed::CaseTest {
                        ty: column.ty,
                        collation: column.collation,
                    });
                    let Expr::Typed(test) = self.operator("=", *lhs, column, context)? else {
                        unreachable!("operator makes a typed node");
                    };
                    let Typed::Op {
                        operator,
                        function,
                        mut args,
                        input_collation,
                        ..
                    } = *test
                    else {
                        unreachable!("operator makes an operator node");
                    };
                    let value = args.pop().unwrap();
                    let left = args.pop().unwrap();
                    *node = Expr::SubqueryResult {
                        subquery_id,
                        lhs: Some(Box::new(left)),
                        not_in,
                        query_type: ast::SubqueryType::In {
                            cursor_id,
                            affinity_str,
                            tests: vec![ast::InSubqueryColumnTest {
                                operator,
                                function,
                                input_collation,
                                value,
                            }],
                            scan,
                            row_test,
                        },
                    };
                }
                kept @ (Expr::Column { .. }
                | Expr::RowId { .. }
                | Expr::IsNull(_)
                | Expr::NotNull(_)
                | Expr::SubqueryResult { .. }
                | Expr::Unary(ast::UnaryOperator::Not, _)
                | Expr::Typed(_)) => *node = kept,
                other => {
                    return Err(LimboError::NotSupported(format!(
                        "the test dialect does not type {other}"
                    )))
                }
            }
            Ok(())
        }

        fn resolve_call(
            &mut self,
            call: &mut Expr,
            context: &dyn ColumnTypes,
        ) -> Result<CallResolution> {
            let (name, star, distinct, ordered, within_group, filter_over) = match &*call {
                Expr::FunctionCall {
                    name,
                    distinctness,
                    order_by,
                    within_group,
                    filter_over,
                    ..
                } => (
                    name,
                    false,
                    matches!(distinctness, Some(ast::Distinctness::Distinct)),
                    !order_by.is_empty(),
                    !within_group.is_empty(),
                    filter_over,
                ),
                Expr::FunctionCallStar {
                    name, filter_over, ..
                } => (name, true, false, false, false, filter_over),
                other => unreachable!("not a call: {other}"),
            };
            let name = name.as_str().to_lowercase();
            let filter = filter_over.filter_clause.is_some();
            let over = filter_over.over_clause.is_some();
            let nested = matches!(&*call, Expr::FunctionCall { args, .. } if args.iter().any(|arg| {
                matches!(&**arg, Expr::Typed(node) if matches!(**node, Typed::Aggregate { .. }))
            }));
            let types: Vec<TypeId> = match &*call {
                Expr::FunctionCall { args, .. } => {
                    args.iter().map(|arg| self.type_of(arg, context)).collect()
                }
                _ => vec![],
            };
            let names: Vec<&str> = types.iter().map(|ty| type_name(*ty)).collect();
            self.log(format!(
                "call {name}({}){}{}{}{}{}",
                if star {
                    "*".to_string()
                } else {
                    names.join(", ")
                },
                if distinct { " distinct" } else { "" },
                if ordered { " ordered" } else { "" },
                if filter { " filter" } else { "" },
                if over { " over" } else { "" },
                if within_group { " within_group" } else { "" },
            ));
            let aggregate = matches!(
                name.as_str(),
                "count" | "sum" | "list" | "joined" | "nocode_agg"
            );
            if nested && aggregate && !over {
                return Err(type_error(
                    "aggregate function calls cannot be nested".to_string(),
                ));
            }
            // A call with OVER is a window call, even for an aggregate function.
            let chosen = |function, kind, result| CallResolution {
                target: CallTarget::Function(function),
                kind: if over {
                    CallKind::Window {
                        aggregate: kind == CallKind::Aggregate,
                    }
                } else {
                    kind
                },
                result: plain(result),
                input_collation: CollationId::NONE,
            };
            // Gives the call's one argument the type `ty` when it is an untyped constant.
            let settle_argument = |typer: &mut Self, call: &mut Expr, ty: TypeId| {
                if let Expr::FunctionCall { args, .. } = call {
                    typer.settle(&mut args[0], ty, context);
                }
            };
            match (name.as_str(), types.as_slice()) {
                ("count", []) if star => return Ok(chosen(COUNT_STAR, CallKind::Aggregate, INT)),
                ("count", [_]) => {
                    settle_argument(self, call, TEXT);
                    return Ok(chosen(COUNT, CallKind::Aggregate, INT));
                }
                ("sum", [INT | UNKNOWN]) => {
                    settle_argument(self, call, INT);
                    return Ok(chosen(SUM, CallKind::Aggregate, INT));
                }
                ("list", [TEXT | UNKNOWN]) => {
                    settle_argument(self, call, TEXT);
                    // The values of a DISTINCT call come in the order of the type.
                    if let Expr::FunctionCall { args, order_by, .. } = &mut *call {
                        if distinct && !ordered {
                            order_by.push(ast::SortedColumn {
                                expr: args[0].clone(),
                                order: None,
                                nulls: Some(ast::NullsOrder::Last),
                            });
                        }
                    }
                    return Ok(chosen(LIST, CallKind::Aggregate, TEXT));
                }
                ("joined", [TEXT | UNKNOWN]) if within_group => {
                    settle_argument(self, call, TEXT);
                    return Ok(chosen(JOINED, CallKind::Aggregate, TEXT));
                }
                // An aggregate for which the dialect has no function.
                ("nocode_agg", [INT]) => return Ok(chosen(NOCODE_AGG, CallKind::Aggregate, INT)),
                ("rank", []) => {
                    return Ok(chosen(RANK, CallKind::Window { aggregate: false }, INT))
                }
                // Core keeps the call node and builds the scan of the function.
                ("series", [INT | UNKNOWN]) => {
                    settle_argument(self, call, INT);
                    return Ok(chosen(SERIES, CallKind::SetReturning, INT));
                }
                ("nocode_window", []) => {
                    return Ok(chosen(
                        NOCODE_WINDOW,
                        CallKind::Window { aggregate: false },
                        INT,
                    ))
                }
                ("previous", [INT]) => {
                    return Ok(chosen(PREVIOUS, CallKind::Window { aggregate: false }, INT))
                }
                ("frame_value", [INT, INT]) => {
                    return Ok(chosen(
                        FRAME_VALUE,
                        CallKind::Window { aggregate: false },
                        INT,
                    ))
                }
                _ => {}
            }
            if let Some((node, result)) = self.special_call(&name, &types, call, context)? {
                *call = typed(node);
                // A cast in call form: the name is the type name. It calls no function.
                return Ok(CallResolution {
                    target: CallTarget::Cast(result),
                    kind: CallKind::Scalar,
                    result: plain(result),
                    input_collation: CollationId::NONE,
                });
            }
            // A function matches by name and argument count, and each argument has its type or is
            // an untyped constant.
            let function = FUNCTIONS.iter().find(|function| {
                function.callable
                    && function.name == name
                    && function.args.len() == types.len()
                    && function
                        .args
                        .iter()
                        .zip(&types)
                        .all(|(wanted, ty)| ty == wanted || *ty == UNKNOWN)
            });
            let Some(function) = function else {
                return Err(type_error(format!(
                    "function {name}({}) does not exist",
                    names.join(", ")
                )));
            };
            let mut args = if types.is_empty() {
                *call = Expr::default();
                vec![]
            } else {
                take_arguments(call)
            };
            for (arg, ty) in args.iter_mut().zip(function.args) {
                self.settle(arg, *ty, context);
            }
            let arg_refs: Vec<&Expr> = args.iter().collect();
            let input_collation = self.input_collation(&arg_refs, context);
            *call = typed(Typed::Func {
                function: function.id,
                args,
                result: DialectType::plain(function.result),
                collation: CollationId::NONE,
                input_collation,
                format: turso_core::ast::CoercionForm::ExplicitCall,
            });
            Ok(chosen(function.id, CallKind::Scalar, function.result))
        }

        fn check_window_frame(
            &mut self,
            frame: &turso_core::ast::FrameClause,
            order_by: &[&Expr],
            _context: &dyn ColumnTypes,
        ) -> Result<()> {
            self.log(format!("window_frame {:?} {}", frame.mode, order_by.len()));
            Ok(())
        }

        fn window_frame_offset(
            &mut self,
            offset: &mut Expr,
            _mode: turso_core::ast::FrameMode,
            _order_by: &[&Expr],
            context: &dyn ColumnTypes,
        ) -> Result<()> {
            // An offset with no type, such as `?`, is an integer.
            self.settle(offset, INT, context);
            Ok(())
        }

        fn finish_expr(
            &mut self,
            expr: &mut Expr,
            place: ExprClauseKind,
            context: &dyn ColumnTypes,
        ) -> Result<()> {
            self.log(format!("finish {place:?}"));
            let wanted = match place {
                ExprClauseKind::Condition { clause } => Some((BOOL, clause)),
                ExprClauseKind::LimitOffset { clause } => Some((INT, clause)),
                _ => None,
            };
            if let Some((wanted, clause)) = wanted {
                let ty = self.settle(expr, wanted, context);
                if ty != wanted {
                    return Err(type_error(format!(
                        "argument of {clause} must be type {}, not type {}",
                        type_name(wanted),
                        type_name(ty)
                    )));
                }
            } else if matches!(place, ExprClauseKind::SortOrGroup) {
                self.settle(expr, TEXT, context);
            }
            Ok(())
        }

        fn coerce_to_column(
            &mut self,
            expr: &mut Expr,
            target: &AssignTarget<'_>,
            context: &dyn ColumnTypes,
        ) -> Result<()> {
            self.log(format!(
                "assign {} {} {:?}",
                target.column,
                type_name(target.ty.ty.id),
                target.kind
            ));
            let source = self.type_of(expr, context);
            self.convert(expr, target.ty.ty.id, context).ok_or_else(|| {
                type_error(format!(
                    "column \"{}\" is of type {} but expression is of type {}",
                    target.column,
                    type_name(target.ty.ty.id),
                    type_name(source)
                ))
            })
        }

        // The mock looks names up without a search path, so a body looks them up as its caller.
        fn enter_sql_body(&mut self, _function: FunctionId) {}

        fn leave_sql_body(&mut self) {}

        // The mock has no planner.
        fn simplify(&self, _expr: &mut Expr) {}

        fn coerce_sql_body_to_result(
            &mut self,
            body: &mut Expr,
            result: ValueType,
            context: &dyn ColumnTypes,
        ) -> Result<()> {
            let source = self.type_of(body, context);
            self.convert(body, result.ty.id, context).ok_or_else(|| {
                type_error(format!(
                    "return type mismatch in function declared to return {}",
                    type_name(result.ty.id)
                ))
            })?;
            self.log(format!("function result {}", type_name(source)));
            Ok(())
        }

        // A strict function gives NULL for any NULL argument, so a body that calls a non-strict
        // function gives its value only when no parameter is NULL.
        fn make_sql_body_strict(
            &mut self,
            body: &mut Expr,
            parameters: &[DialectType],
            context: &dyn ColumnTypes,
        ) -> Result<()> {
            let mut strict = true;
            turso_core::walk_expr(body, &mut |node: &Expr| {
                if let Expr::Typed(typed) = node {
                    // `(1, NULL) < (2, 0)` is true, so a row comparison is not strict.
                    strict &= !matches!(**typed, Typed::RowCompare { .. });
                    strict &= typed
                        .functions()
                        .iter()
                        .filter_map(|function| find_function(*function))
                        .all(|function| function.strict);
                }
                Ok(turso_core::WalkControl::Continue)
            })?;
            if strict {
                return Ok(());
            }
            let [parameter] = parameters else {
                unreachable!(
                    "each function of the test dialect that is written in SQL has one parameter"
                );
            };
            let ty = self.type_of(body, context);
            *body = typed(Typed::Case {
                ty,
                collation: CollationId::NONE,
                arg: None,
                whens: vec![(
                    Expr::NotNull(Box::new(typed(Typed::Param {
                        parameter: ast::Parameter {
                            index: std::num::NonZeroU32::new(1).unwrap(),
                            kind: ast::ParameterKind::Numbered,
                        },
                        ty: *parameter,
                        collation: CollationId::NONE,
                    }))),
                    std::mem::take(body),
                )],
                default: None,
            });
            Ok(())
        }

        fn unify(
            &mut self,
            inputs: &mut [&mut Expr],
            contexts: &[&dyn ColumnTypes],
            place: UnifyKind,
        ) -> Result<ValueType> {
            assert_eq!(inputs.len(), contexts.len());
            let types: Vec<TypeId> = inputs
                .iter()
                .zip(contexts)
                .map(|(input, context)| self.type_of(input, *context))
                .collect();
            self.log(format!(
                "unify {place:?} {}",
                types
                    .iter()
                    .map(|ty| type_name(*ty))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            let mut common = UNKNOWN;
            for ty in types.iter().copied().filter(|ty| *ty != UNKNOWN) {
                // An integer converts to ABSINT, as for an operator.
                if matches!((common, ty), (INT, ABS) | (ABS, INT)) {
                    common = ABS;
                    continue;
                }
                if common != UNKNOWN && common != ty {
                    return Err(type_error(format!(
                        "{place:?} types {} and {} cannot be matched",
                        type_name(common),
                        type_name(ty)
                    )));
                }
                common = ty;
            }
            if common == UNKNOWN {
                common = TEXT;
            }
            for (input, context) in inputs.iter_mut().zip(contexts) {
                self.convert(input, common, *context)
                    .expect("each input converts to the common type");
            }
            Ok(plain(common))
        }

        fn finish_result_list(
            &mut self,
            columns: &mut [&mut Expr],
            usage: ResultListUse,
            context: &dyn ColumnTypes,
        ) -> Result<()> {
            self.log(format!("finish_result_list {usage:?} {}", columns.len()));
            if usage == ResultListUse::Query {
                for column in columns.iter_mut() {
                    self.settle(column, TEXT, context);
                }
            }
            Ok(())
        }

        // One column with the call's type. Like PostgreSQL, the alias names the table and the
        // column: `FROM series(2) AS s`.
        fn function_columns(
            &self,
            call: &Expr,
            name: &str,
            alias: Option<&str>,
            columns: Option<&turso_core::ast::TableCallColumns>,
            _clause: ExprClauseKind,
            context: &dyn ColumnTypes,
        ) -> Result<(String, Vec<(String, ValueType)>)> {
            if columns.is_some() {
                return Err(LimboError::NotSupported(
                    "the test dialect has no column list for a function in FROM".to_string(),
                ));
            }
            let name = alias.unwrap_or(name).to_string();
            Ok((name.clone(), vec![(name, self.value_type(call, context))]))
        }

        fn value_type(&self, expr: &Expr, context: &dyn ColumnTypes) -> ValueType {
            match expr {
                // GREATEST and LEAST have the type of their arguments.
                Expr::Typed(typed) => match &**typed {
                    Typed::MinMax { args, .. } => self.value_type(&args[0], context),
                    _ => typed.value_type(BOOL),
                },
                Expr::Column { table, column, .. } => context.column_type(*table, *column),
                Expr::RowId { .. } => plain(INT),
                Expr::SubqueryResult {
                    subquery_id,
                    lhs: None,
                    query_type: ast::SubqueryType::RowValue { .. },
                    ..
                } => context.subquery_columns(*subquery_id)[0],
                Expr::Binary(..)
                | Expr::Unary(..)
                | Expr::IsNull(_)
                | Expr::NotNull(_)
                | Expr::SubqueryResult { .. } => plain(BOOL),
                other => unreachable!("the expression is not typed: {other}"),
            }
        }

        fn recursive_column_type(&self, non_recursive: ValueType) -> ValueType {
            if non_recursive.ty.id == UNKNOWN {
                plain(TEXT)
            } else {
                non_recursive
            }
        }

        fn check_recursive_column(
            &self,
            name: &str,
            index: usize,
            declared: ValueType,
            overall: ValueType,
        ) -> Result<()> {
            self.log(format!("check_recursive_column {name} {index}"));
            if declared != overall {
                return Err(type_error(format!(
                    "recursive query \"{name}\" column {} has type {} in non-recursive term but type {} overall",
                    index + 1,
                    type_name(declared.ty.id),
                    type_name(overall.ty.id)
                )));
            }
            Ok(())
        }

        fn finish_statement(&mut self) -> Result<Vec<DialectType>> {
            self.log("finish_statement".to_string());
            self.parameters
                .iter()
                .enumerate()
                .map(|(index, ty)| {
                    ty.map(DialectType::plain).ok_or_else(|| {
                        type_error(format!(
                            "could not determine data type of parameter ${}",
                            index + 1
                        ))
                    })
                })
                .collect()
        }
    }

    /// The name of the typer's operator for a SQLite binary operator, or None when the typer
    /// has no such operator.
    pub(super) fn operator_name(operator: Operator) -> Option<&'static str> {
        match operator {
            Operator::Add => Some("+"),
            Operator::Modulus => Some("%"),
            Operator::Equals => Some("="),
            Operator::Less => Some("<"),
            Operator::Concat => Some("||"),
            _ => None,
        }
    }
}

/// Creates `t(a INTEGER, b TEXT)` with a unique index on `a`, `u(a INTEGER, c TEXT)` and
/// `d(a INTEGER, b TEXT DEFAULT 8)` with the SQLite dialect. Returns the typed dialect.
fn typing_schema(io: &Arc<dyn IO>, path: &str) -> Arc<typing::TypingDialect> {
    let db = open_db(io, path, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
    conn.execute("CREATE TABLE u (a INTEGER, c TEXT)").unwrap();
    conn.execute("CREATE TABLE d (a INTEGER, b TEXT DEFAULT 8)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX t_a ON t (a)").unwrap();
    conn.close().unwrap();
    Arc::new(typing::TypingDialect::default())
}

/// The database of [typing_schema], opened with the typed dialect.
fn typing_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let dialect = typing_schema(&io, path);
    let db = open_db(&io, path, dialect.clone()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    dialect.take_log();
    (dialect, db, conn)
}

/// The error when a key's order is not SQLite's order of its stored values.
const NO_ENGINE_ORDER: &str = "a key that the engine cannot compare as the dialect does";

/// Prepares `sql`, checks the typer hooks that were called, and checks the error text.
#[track_caller]
fn assert_typer_hooks(
    dialect: &typing::TypingDialect,
    conn: &Arc<Connection>,
    sql: &str,
    hooks: &[&str],
    error: Option<&str>,
) {
    let actual_error = conn.prepare(sql).err().map(|error| error.to_string());
    assert_eq!(
        dialect.take_log(),
        hooks,
        "{sql}: the error is {actual_error:?}"
    );
    match (&actual_error, error) {
        (None, None) => {}
        (Some(actual), Some(error)) if actual.contains(error) => {}
        _ => panic!("{sql}: the error is {actual_error:?}, and the test expects {error:?}"),
    }
}

/// The typer converts a DEFAULT to the column's type when the schema loads.
#[test]
fn typer_converts_defaults_and_ends_the_statement() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let dialect = typing_schema(&io, "typer-defaults.db");
    let db = open_db(&io, "typer-defaults.db", dialect.clone()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        dialect.take_log(),
        [
            "type_node Literal",
            "assign b text Default",
            "finish Stored"
        ]
    );
    let statement = conn.prepare("SELECT a FROM d").unwrap();
    assert_eq!(dialect.take_log().last().unwrap(), "finish_statement");
    assert_eq!(statement.parameters().dialect_types(), Some(&[][..]));
}

/// The result list is completed last, as in PostgreSQL.
#[test]
fn typer_types_each_node_after_its_children_and_completes_each_clause() {
    let (dialect, _db, conn) =
        typing_db("typer_types_each_node_after_its_children_and_completes_each_clause.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT a + 1 FROM t WHERE a = 2",
        &[
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT b, count(*) FROM t WHERE a < 3 GROUP BY b HAVING count(*) = 1 ORDER BY b LIMIT 1 OFFSET 2",
        &["type_node Column", "call count(*)", "finish Result", "type_node Column", "type_node Literal", "type_node Binary", "finish Condition { clause: \"WHERE\" }", "call count(*)", "finish Result", "type_node Literal", "type_node Binary", "finish Condition { clause: \"HAVING\" }", "type_node Column", "finish SortOrGroup", "type_node Column", "finish SortOrGroup", "type_node Literal", "finish LimitOffset { clause: \"LIMIT\" }", "type_node Literal", "finish LimitOffset { clause: \"OFFSET\" }", "finish Result", "finish Result", "finish_result_list Query 2", "finish_statement"],
        None,
    );
    check(
        "SELECT a FROM t LIMIT 'x'",
        &[
            "type_node Column",
            "type_node Literal",
            "finish LimitOffset { clause: \"LIMIT\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t WHERE a IN (1, 2)",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "type_node Literal",
            "type_node InList",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t WHERE a BETWEEN 1 AND 3",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "type_node Literal",
            "type_node Between",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT (a) FROM t WHERE (a = 1)",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a AS x FROM t ORDER BY x",
        &[
            "type_node Column",
            "type_node Column",
            "finish SortOrGroup",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT length(b) FROM t",
        &[
            "type_node Column",
            "call length(text)",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT 'x'",
        &[
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT DISTINCT a FROM t",
        &[
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t",
        &[
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT rowid FROM t",
        &[
            "type_node RowId",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
}

/// No hook is called after a typer error.
#[test]
fn typer_errors_end_the_statement() {
    let (dialect, _db, conn) = typing_db("typer_errors_end_the_statement.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT a FROM t WHERE a",
        &[
            "type_node Column",
            "type_node Column",
            "finish Condition { clause: \"WHERE\" }",
        ],
        Some("argument of WHERE must be type boolean, not type integer"),
    );
    check(
        "SELECT a FROM t WHERE a = b",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Binary",
        ],
        Some("operator does not exist: integer = text"),
    );
    check(
        "SELECT a FROM t WHERE a < 1 AND b",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "type_node Column",
            "type_node Binary",
        ],
        Some("argument of AND must be type boolean, not type text"),
    );
    check(
        "DELETE FROM t WHERE b",
        &["type_node Column", "finish Condition { clause: \"WHERE\" }"],
        Some("argument of WHERE must be type boolean, not type text"),
    );
    check(
        "SELECT * FROM t JOIN u ON t.a",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "finish Condition { clause: \"JOIN/ON\" }",
        ],
        Some("argument of JOIN/ON must be type boolean, not type integer"),
    );
    check(
        "SELECT sum(b) FROM t",
        &["type_node Column", "call sum(text)"],
        Some("function sum(text) does not exist"),
    );
    check(
        "SELECT length(a) FROM t",
        &["type_node Column", "call length(integer)"],
        Some("function length(integer) does not exist"),
    );
}

/// A set operation with three arms is two operations, left first, as in PostgreSQL.
#[test]
fn typer_unifies_set_operations_and_values() {
    let (dialect, _db, conn) = typing_db("typer_unifies_set_operations_and_values.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT a FROM t UNION SELECT 1",
        &[
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify Union integer, integer",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT 1 UNION SELECT 2 EXCEPT SELECT 3",
        &[
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify Union integer, integer",
            "unify Except integer, integer, integer",
            "finish_statement",
        ],
        None,
    );
    // The place of each call is the operation of its last input.
    check(
        "SELECT 1 UNION ALL SELECT 2 UNION SELECT 3",
        &[
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify UnionAll integer, integer",
            "unify Union integer, integer, integer",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT 1 INTERSECT VALUES (2)",
        &[
            "type_node Literal",
            "type_node Literal",
            "unify Values integer",
            "finish ValuesRow",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify Intersect integer, integer",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t UNION SELECT b FROM t",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify Union integer, text",
        ],
        Some("Union types integer and text cannot be matched"),
    );
    check(
        "SELECT 'x' UNION SELECT a FROM t",
        &[
            "type_node Literal",
            "type_node Column",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify Union unknown, integer",
            "finish_statement",
        ],
        None,
    );
    check(
        "VALUES (1, 'x'), (2, 'y')",
        &[
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "unify Values integer, integer",
            "finish ValuesRow",
            "finish ValuesRow",
            "unify Values unknown, unknown",
            "finish ValuesRow",
            "finish ValuesRow",
            "finish_statement",
        ],
        None,
    );
    check(
        "VALUES (1), ('x'), (NULL)",
        &[
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "unify Values integer, unknown, unknown",
            "finish ValuesRow",
            "finish ValuesRow",
            "finish ValuesRow",
            "finish_statement",
        ],
        None,
    );
    check(
        "VALUES (1), (length('x') = 1)",
        &[
            "type_node Literal",
            "type_node Literal",
            "call length(unknown)",
            "type_node Literal",
            "type_node Binary",
            "unify Values integer, boolean",
        ],
        Some("Values types integer and boolean cannot be matched"),
    );
}

#[test]
fn typer_converts_the_values_of_insert() {
    let (dialect, _db, conn) = typing_db("typer_converts_the_values_of_insert.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "INSERT INTO t VALUES (1, 2)",
        &[
            "type_node Literal",
            "assign a integer Insert",
            "finish Stored",
            "type_node Literal",
            "assign b text Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    // `a` has no DEFAULT. The typer gets the NULL that the column stores, to check it against
    // the column's type.
    check(
        "INSERT INTO t (b) VALUES ('x')",
        &[
            "type_node Literal",
            "assign b text Insert",
            "finish Stored",
            "type_node Literal",
            "assign a integer Default",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO t VALUES (1, 'x'), (2, 3)",
        &[
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "type_node Literal",
            "assign a integer Insert",
            "finish Stored",
            "assign b text Insert",
            "finish Stored",
            "assign a integer Insert",
            "finish Stored",
            "assign b text Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO t SELECT a, c FROM u",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list InsertSource 2",
            "assign a integer Insert",
            "finish Stored",
            "assign b text Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO t SELECT a, a FROM u",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list InsertSource 2",
            "assign a integer Insert",
            "finish Stored",
            "assign b text Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO t SELECT c, a FROM u",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list InsertSource 2",
            "assign a integer Insert",
        ],
        Some("column \"a\" is of type integer but expression is of type text"),
    );
    check(
        "INSERT INTO t SELECT a, 'k' FROM u",
        &[
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish Result",
            "finish_result_list InsertSource 2",
            "assign a integer Insert",
            "finish Stored",
            "assign b text Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO d (a) SELECT a FROM u",
        &[
            "type_node Column",
            "finish Result",
            "finish_result_list InsertSource 1",
            "assign a integer Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO t SELECT a, c FROM u UNION SELECT a, c FROM u",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list SetOperationArm 2",
            "finish Result",
            "finish Result",
            "finish_result_list SetOperationArm 2",
            "unify Union integer, integer",
            "unify Union text, text",
        ],
        Some("does not type an INSERT whose source is a set operation yet"),
    );
    check(
        "INSERT INTO t SELECT DISTINCT a, c FROM u",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list InsertSource 2",
        ],
        Some("does not type an INSERT whose source is a SELECT DISTINCT yet"),
    );
}

/// Also in ON CONFLICT DO UPDATE, where the conflict target is completed as an index key.
#[test]
fn typer_converts_the_values_of_update() {
    let (dialect, _db, conn) = typing_db("typer_converts_the_values_of_update.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "UPDATE t SET b = a WHERE a = 1",
        &[
            "type_node Column",
            "assign b text Update",
            "finish Stored",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish_statement",
        ],
        None,
    );
    check(
        "UPDATE t SET (a, b) = (1, 'x')",
        &[
            "type_node Literal",
            "type_node Literal",
            "assign a integer Update",
            "finish Stored",
            "assign b text Update",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "UPDATE t SET a = 'x' || b",
        &[
            "type_node Literal",
            "type_node Column",
            "type_node Binary",
            "assign a integer Update",
        ],
        Some("column \"a\" is of type integer but expression is of type text"),
    );
    check(
        "UPDATE t SET a = 1 FROM u WHERE t.a = u.a",
        &[
            "type_node Literal",
            "assign a integer Update",
            "finish Stored",
            "type_node Column",
            "type_node Column",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish_statement",
        ],
        None,
    );
    // Each column of the subquery's row is cast to its own target column.
    check(
        "UPDATE t SET (a, b) = (SELECT a, c FROM u)",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list Query 2",
            "type_node SubqueryResult",
            "assign a integer Update",
            "finish Stored",
            "assign b text Update",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "UPDATE t SET (a, b) = (SELECT c, a FROM u)",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list Query 2",
            "type_node SubqueryResult",
            "assign a integer Update",
        ],
        Some("column \"a\" is of type integer but expression is of type text"),
    );
    check(
        "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.a WHERE t.a < 5",
        &[
            "type_node Literal",
            "assign a integer Insert",
            "finish Stored",
            "type_node Literal",
            "assign b text Insert",
            "finish Stored",
            "type_node Column",
            "finish IndexKey",
            "type_node Column",
            "assign b text Update",
            "finish Stored",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish_statement",
        ],
        None,
    );
}

/// A RETURNING list is completed like a query's result list.
#[test]
fn typer_completes_returning() {
    let (dialect, _db, conn) = typing_db("typer_completes_returning.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "DELETE FROM t WHERE a = 1 RETURNING a + 1",
        &[
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "INSERT INTO t SELECT a, c FROM u RETURNING a, 'k'",
        &[
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish Result",
            "finish_result_list Query 2",
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list InsertSource 2",
            "assign a integer Insert",
            "finish Stored",
            "assign b text Insert",
            "finish Stored",
            "finish_statement",
        ],
        None,
    );
    check(
        "UPDATE t SET a = a RETURNING b",
        &[
            "type_node Column",
            "assign a integer Update",
            "finish Stored",
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
}

/// Covers the equality of JOIN USING columns and the JOIN ON condition.
#[test]
fn typer_types_join_conditions() {
    let (dialect, _db, conn) = typing_db("typer_types_join_conditions.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT * FROM t JOIN u USING (a)",
        &[
            "type_node Unresolved",
            "finish Condition { clause: \"JOIN/USING\" }",
            "unify JoinUsing integer, integer",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "finish Condition { clause: \"JOIN/ON\" }",
            "finish Result",
            "finish Result",
            "finish Result",
            "finish_result_list Query 3",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT * FROM t JOIN u ON t.a = u.a AND c = b",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Binary",
            "finish Condition { clause: \"JOIN/ON\" }",
            "type_node Column",
            "type_node Column",
            "type_node Binary",
            "finish Condition { clause: \"JOIN/ON\" }",
            "finish Result",
            "finish Result",
            "finish Result",
            "finish Result",
            "finish_result_list Query 4",
            "finish_statement",
        ],
        None,
    );
}

/// The typer checks the type of each column of the first query against the common type.
#[test]
fn typer_checks_the_columns_of_a_recursive_cte() {
    let (dialect, _db, conn) = typing_db("typer_checks_the_columns_of_a_recursive_cte.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r",
        &["type_node Literal", "finish Result", "finish_result_list SetOperationArm 1", "type_node Column", "type_node Literal", "type_node Binary", "type_node Column", "type_node Literal", "type_node Binary", "finish Condition { clause: \"WHERE\" }", "finish Result", "finish_result_list SetOperationArm 1", "unify UnionAll integer, integer", "check_recursive_column r 0", "type_node Column", "finish Result", "finish_result_list Query 1", "finish_statement"],
        None,
    );
    check(
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT b FROM t, r) SELECT n FROM r",
        &[
            "type_node Literal",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "type_node Column",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify UnionAll integer, text",
        ],
        Some("UnionAll types integer and text cannot be matched"),
    );
    check(
        "WITH RECURSIVE r(n) AS (SELECT NULL UNION ALL SELECT a FROM t, r) SELECT n FROM r",
        &["type_node Literal", "finish Result", "finish_result_list SetOperationArm 1", "type_node Column", "finish Result", "finish_result_list SetOperationArm 1", "unify UnionAll unknown, integer", "check_recursive_column r 0"],
        Some("recursive query \"r\" column 1 has type text in non-recursive term but type integer overall"),
    );
    check(
        "WITH RECURSIVE r(n) AS (SELECT 'x' UNION ALL SELECT n || 'y' FROM r) SELECT n FROM r",
        &[
            "type_node Literal",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify UnionAll unknown, text",
            "check_recursive_column r 0",
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "WITH RECURSIVE r(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM r) SELECT n FROM r",
        &[
            "type_node Literal",
            "unify Values integer",
            "finish ValuesRow",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Result",
            "finish_result_list SetOperationArm 1",
            "unify UnionAll integer, integer",
            "check_recursive_column r 0",
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
}

/// A subquery is complete before the typer gets its result.
#[test]
fn typer_types_subqueries_in_every_clause() {
    let (dialect, _db, conn) = typing_db("typer_types_subqueries_in_every_clause.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "WITH c AS (SELECT a AS x FROM t) SELECT x + 1 FROM c",
        &[
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT x + 1 FROM (SELECT a AS x FROM t) s",
        &[
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT x || 'k' FROM (SELECT 'q' AS x) s",
        &[
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
        &[
            "type_node Column",
            "type_node Literal",
            "type_node Column",
            "type_node Column",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT (SELECT c FROM u WHERE u.a = t.a) FROM t",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Column",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t WHERE a IN (SELECT a FROM u)",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish_result_list Query 1",
            "type_node Column",
            "type_node SubqueryResult",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t WHERE a = (SELECT 1)",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t ORDER BY (SELECT 1)",
        &[
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "finish SortOrGroup",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t GROUP BY a HAVING a = (SELECT 1)",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "type_node Binary",
            "finish Condition { clause: \"HAVING\" }",
            "type_node Column",
            "finish SortOrGroup",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t LIMIT (SELECT 1)",
        &[
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "finish LimitOffset { clause: \"LIMIT\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT t.a FROM t JOIN u ON t.a = (SELECT 1)",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Literal",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "type_node Binary",
            "finish Condition { clause: \"JOIN/ON\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
}

/// The typer chooses an aggregate after its arguments, ORDER BY and FILTER are complete.
#[test]
fn typer_chooses_aggregates() {
    let (dialect, _db, conn) = typing_db("typer_chooses_aggregates.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT count(b), sum(a) FROM t",
        &[
            "type_node Column",
            "call count(text)",
            "finish Result",
            "type_node Column",
            "call sum(integer)",
            "finish Result",
            "finish Result",
            "finish Result",
            "finish_result_list Query 2",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT sum(a ORDER BY b) FILTER (WHERE a = 1) FROM t",
        &[
            "type_node Column",
            "type_node Column",
            "finish SortOrGroup",
            "type_node Column",
            "type_node Literal",
            "type_node Binary",
            "finish Condition { clause: \"FILTER\" }",
            "call sum(integer) ordered filter",
            "finish Result",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT sum(a) FILTER (WHERE a) FROM t",
        &[
            "type_node Column",
            "type_node Column",
            "finish Condition { clause: \"FILTER\" }",
        ],
        Some("argument of FILTER must be type boolean, not type integer"),
    );
    check(
        "SELECT count(DISTINCT b) FROM t",
        &[
            "type_node Column",
            "call count(text) distinct",
            "finish Result",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT sum(sum(a)) FROM t",
        &[
            "type_node Column",
            "call sum(integer)",
            "finish Result",
            "call sum(integer)",
        ],
        Some("aggregate function calls cannot be nested"),
    );
    check(
        "SELECT a FROM t WHERE sum(a) = 1",
        &["type_node Column", "type_node Column", "call sum(integer)"],
        Some("misuse of aggregate function sum()"),
    );
    check(
        "SELECT (SELECT sum(t.a) FROM u) FROM t",
        &[
            "type_node Column",
            "call sum(integer)",
            "finish Result",
            "finish Result",
            "finish_result_list Query 1",
            "type_node SubqueryResult",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
}

/// The typer picks the function and checks the window. Core binds the window.
#[test]
fn typer_chooses_window_calls() {
    let (dialect, _db, conn) = typing_db("typer_chooses_window_calls.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT rank() OVER (ORDER BY a) FROM t",
        &[
            "call rank() over",
            "type_node Column",
            "finish SortOrGroup",
            "finish Result",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    // Core asks for the code of a window function while it binds the window.
    check(
        "SELECT nocode_window() OVER (ORDER BY a) FROM t",
        &[
            "call nocode_window() over",
            "type_node Column",
            "finish SortOrGroup",
        ],
        Some("the test dialect has no implementation for window function 9133"),
    );
    // An aggregate with OVER is finished like a normal aggregate, after its window is bound.
    check(
        "SELECT sum(a) OVER () FROM t",
        &[
            "type_node Column",
            "call sum(integer) over",
            "finish Result",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    // Core binds the WINDOW clause first, and only once, also when a call builds on it. The typer
    // checks the frame, then gives the offset its type.
    check(
        "SELECT sum(a) OVER (w ROWS 1 PRECEDING) FROM t WINDOW w AS (PARTITION BY b ORDER BY a)",
        &[
            "type_node Column",
            "finish SortOrGroup",
            "type_node Column",
            "finish SortOrGroup",
            "type_node Column",
            "call sum(integer) over",
            "window_frame Rows 1",
            "type_node Literal",
            "finish Result",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    // The window does not exist. Core says so.
    check(
        "SELECT sum(a) OVER w FROM t",
        &["type_node Column", "call sum(integer) over"],
        Some("no such window: w"),
    );
    // A window call is not allowed here. Core says so before it looks at the window.
    check(
        "SELECT a FROM t WHERE rank() OVER (ORDER BY a) = 1",
        &["type_node Column", "call rank() over"],
        Some("misuse of a window function"),
    );
}

/// Core asks an aggregate for its value after each frame. The state lives on until the partition
/// ends. Each partition starts with a new one.
#[test]
fn typer_runs_aggregates_over_windows() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_aggregates_over_windows.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT a, sum(a) OVER (ORDER BY a), count(*) OVER () FROM t ORDER BY a",
        &["1|1|3", "2|3|3", "3|6|3"],
    );
    for (name, calls) in [
        ("sum.start", 1),
        ("sum.step", 3),
        ("sum.value", 3),
        ("sum.finish", 0),
        ("count_star.step", 3),
        // No ORDER BY, so all rows tie and share one frame.
        ("count_star.value", 1),
    ] {
        assert_eq!(dialect.calls(name), calls, "{name}");
    }
    conn.execute("INSERT INTO t VALUES (1, 'z'), (2, NULL)")
        .unwrap();
    dialect.reset_calls();
    check(
        "SELECT a, count(b) FILTER (WHERE a < 3) OVER (PARTITION BY a) FROM t ORDER BY a",
        &["1|2", "1|2", "2|1", "2|1", "3|0"],
    );
    // FILTER drops all rows of one partition. It still gets a value, from a new state.
    for (name, calls) in [("count.start", 3), ("count.step", 4), ("count.value", 3)] {
        assert_eq!(dialect.calls(name), calls, "{name}");
    }
    // You can compute with the result of a call with OVER, and sort by it.
    check(
        "SELECT a, sum(a) OVER (PARTITION BY a) + 1 FROM t ORDER BY sum(a) OVER (PARTITION BY a) + 1, a",
        &["1|3", "1|3", "3|4", "2|5", "2|5"],
    );
}

/// The engine runs the window functions that the dialect chooses.
#[test]
fn typer_runs_window_functions() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_window_functions.db");
    conn.execute("INSERT INTO t VALUES (1, 'z'), (2, NULL)")
        .unwrap();
    dialect.reset_calls();
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT a, rank() OVER (ORDER BY a) FROM t ORDER BY a",
        &["1|1", "1|1", "2|3", "2|3", "3|5"],
    );
    // This function ignores the frame.
    check(
        "SELECT a, b, rank() OVER (PARTITION BY a ORDER BY b ROWS CURRENT ROW) FROM t ORDER BY a, b",
        &["1|'z'|1", "1|'x'|2", "2|NULL|1", "2|'Y'|2", "3|NULL|1"],
    );
    // With no ORDER BY, all rows tie.
    check("SELECT DISTINCT rank() OVER () FROM t", &["1"]);
    // A window function and an aggregate can share one window. You can also compute with the
    // result.
    check(
        "SELECT a, rank() OVER w + 10, count(*) OVER w FROM t WINDOW w AS (ORDER BY a) ORDER BY a",
        &["1|11|2", "1|11|2", "2|13|4", "2|13|4", "3|15|5"],
    );
    // The function reads the argument of another row.
    check(
        "SELECT a, previous(a) OVER (ORDER BY a, b) FROM t ORDER BY a, b",
        &["1|NULL", "1|1", "2|1", "2|2", "3|2"],
    );
    check("SELECT rank() OVER () FROM t WHERE a < 0", &[]);
    // lag ignores its frame. Each offset is still checked, once for the query.
    dialect.reset_calls();
    check(
        "SELECT a, previous(a) OVER (ORDER BY a, b ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t \
         ORDER BY a, b",
        &["1|NULL", "1|1", "2|1", "2|2", "3|2"],
    );
    assert_eq!(dialect.calls("frame_offset"), 2);
}

/// A function that reads its frame gets the frame's rows, and the arguments of the current row.
#[test]
fn typer_runs_window_functions_that_read_the_frame() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_frame_window_functions.db");
    conn.execute("INSERT INTO t VALUES (1, 'z'), (2, NULL)")
        .unwrap();
    dialect.reset_calls();
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    // The default frame ends at the last row that ties with the current row.
    check(
        "SELECT a, frame_value(a, 1) OVER w, frame_value(a, 3) OVER w FROM t \
         WINDOW w AS (ORDER BY a) ORDER BY a",
        &["1|1|NULL", "1|1|NULL", "2|1|2", "2|1|2", "3|1|2"],
    );
    assert_eq!(dialect.calls("nth_value_count"), 10);
    // This frame ends at the current row.
    check(
        "SELECT a, b, frame_value(a, 2) OVER (ORDER BY a, b ROWS UNBOUNDED PRECEDING) FROM t \
         ORDER BY a, b",
        &["1|'z'|NULL", "1|'x'|1", "2|NULL|1", "2|'Y'|1", "3|NULL|1"],
    );
    // The position comes from the current row. The frame is the whole partition.
    check(
        "SELECT a, frame_value(a, a) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND \
         UNBOUNDED FOLLOWING) FROM t ORDER BY a",
        &["1|1", "1|1", "2|1", "2|1", "3|2"],
    );
    check(
        "SELECT a, frame_value(a, 2) OVER (PARTITION BY a) FROM t ORDER BY a",
        &["1|1", "1|1", "2|2", "2|2", "3|NULL"],
    );
    // An aggregate and a function that reads the partition can share one window.
    check(
        "SELECT a, frame_value(a, 4) OVER w, count(*) OVER w, rank() OVER w FROM t \
         WINDOW w AS (ORDER BY a) ORDER BY a",
        &["1|NULL|2|1", "1|NULL|2|1", "2|2|4|3", "2|2|4|3", "3|2|5|5"],
    );
}

/// When a row leaves the frame, core takes it out of the aggregate. It does not add up the rest of
/// the frame again, unless the aggregate cannot take the row out.
#[test]
fn typer_takes_rows_out_of_a_moving_aggregate() {
    let (dialect, _db, conn) = typed_tables_db("typer_takes_rows_out_of_a_moving_aggregate.db");
    conn.execute("DELETE FROM t").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'x'), (3, 'x'), (4, 'x')")
        .unwrap();
    let check = |sql: &str, rows: &[&str], calls: [(&str, usize); 3]| {
        dialect.reset_calls();
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
        for (name, count) in calls {
            assert_eq!(dialect.calls(name), count, "{name}: {sql}");
        }
    };
    let to_the_end = "SELECT a, sum(a) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND UNBOUNDED \
                      FOLLOWING) FROM t ORDER BY a";
    check(
        to_the_end,
        &["1|10", "2|9", "3|7", "4|4"],
        [("sum.start", 1), ("sum.step", 4), ("sum.remove", 3)],
    );
    // No row is in two frames, so there is nothing to take out.
    check(
        "SELECT a, sum(a) OVER (ORDER BY a ROWS CURRENT ROW) FROM t ORDER BY a",
        &["1|1", "2|2", "3|3", "4|4"],
        [("sum.start", 4), ("sum.step", 4), ("sum.remove", 0)],
    );
    // `list` cannot take out rows. It adds 4, 3, 2 and 1 rows.
    check(
        "SELECT a, list(b) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM t ORDER BY a",
        &["1|'x,x,x,x'", "2|'x,x,x'", "3|'x,x'", "4|'x'"],
        [("list.start", 4), ("list.step", 10), ("list.remove", 0)],
    );
    // `sum` cannot take out 100. It starts again with the two rows that are left.
    conn.execute("UPDATE t SET a = a + 98").unwrap();
    check(
        to_the_end,
        &["99|402", "100|303", "101|203", "102|102"],
        [("sum.start", 2), ("sum.step", 6), ("sum.remove", 3)],
    );
}

/// Each offset is checked once, before the first row. For RANGE, the dialect says which rows are
/// inside. When the first row of the frame moves, core takes the rows that leave out of the sum.
#[test]
fn typer_runs_window_frames_with_offsets() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_window_frames_with_offsets.db");
    conn.execute("INSERT INTO t VALUES (1, 'z'), (2, NULL)")
        .unwrap();
    dialect.reset_calls();
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT a, sum(a) OVER (PARTITION BY a ORDER BY a ROWS 1 PRECEDING) FROM t ORDER BY a, 2",
        &["1|1", "1|2", "2|2", "2|4", "3|3"],
    );
    // One offset check for the query, one state for each partition, and one step for each row.
    for (name, calls) in [("frame_offset", 1), ("sum.start", 3), ("sum.step", 5)] {
        assert_eq!(dialect.calls(name), calls, "{name}");
    }
    check(
        "SELECT a, count(*) OVER (ORDER BY a GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t \
         ORDER BY a",
        &["1|4", "1|4", "2|5", "2|5", "3|3"],
    );
    check(
        "SELECT a, sum(a) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED \
         FOLLOWING EXCLUDE CURRENT ROW) FROM t ORDER BY a",
        &["1|8", "1|8", "2|7", "2|7", "3|6"],
    );
    // A function that reads its frame gets the right rows.
    check(
        "SELECT a, frame_value(a, 1) OVER w, frame_value(a, 2) OVER w FROM t \
         WINDOW w AS (ORDER BY a ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) ORDER BY a, 2",
        &["1|1|2", "1|2|2", "2|2|3", "2|3|NULL", "3|NULL|NULL"],
    );
    check(
        "SELECT a, frame_value(a, 1) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND UNBOUNDED \
         FOLLOWING EXCLUDE GROUP) FROM t ORDER BY a",
        &["1|2", "1|2", "2|3", "2|3", "3|NULL"],
    );
    // The dialect says which rows are inside the RANGE.
    dialect.reset_calls();
    check(
        "SELECT a, count(*) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t \
         ORDER BY a",
        &["1|4", "1|4", "2|5", "2|5", "3|3"],
    );
    assert_eq!(dialect.calls("frame_offset"), 2);
    assert!(dialect.calls("range_bound") > 0);
    check(
        "SELECT a, count(*) OVER (ORDER BY a RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING), \
         count(*) OVER (ORDER BY a DESC RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM u \
         ORDER BY a",
        &["NULL|1|1", "1|2|1", "3|1|0"],
    );
    // A bad offset fails even when there are no rows. We pass -1 as a parameter, because the test
    // dialect has no negative numbers.
    for sql in [
        "SELECT sum(a) OVER (ORDER BY a ROWS ? PRECEDING) FROM t",
        "SELECT sum(a) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND ? FOLLOWING) FROM t WHERE a < 0",
    ] {
        let mut statement = conn.prepare(sql).unwrap();
        statement
            .bind_at(
                std::num::NonZero::new(1).unwrap(),
                Value::Numeric(Numeric::Integer(-1)),
            )
            .unwrap();
        match statement.run_collect_rows() {
            Err(LimboError::Dialect(error)) => {
                assert_eq!(error.to_string(), "wrong frame offset", "{sql}")
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    let sql = "SELECT sum(a) OVER (ORDER BY a, b ROWS (SELECT 1) PRECEDING) FROM t ORDER BY a, b";
    assert_eq!(typed_rows(&conn, sql), ["1", "2", "3", "4", "5"], "{sql}");
    let sql = "SELECT sum(a) OVER (ORDER BY a ROWS a PRECEDING) FROM t";
    let message = typed_error(&conn, sql).to_string();
    assert!(
        message.ends_with("an offset of a window frame that reads a column is not supported"),
        "{sql}: {message}"
    );
}

/// The typer gives each parameter a type.
#[test]
fn typer_types_parameters() {
    let (dialect, _db, conn) = typing_db("typer_types_parameters.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT ? FROM t",
        &[
            "type_node Parameter",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
    check(
        "SELECT a FROM t WHERE b = ?",
        &[
            "type_node Column",
            "type_node Column",
            "type_node Parameter",
            "type_node Binary",
            "finish Condition { clause: \"WHERE\" }",
            "finish Result",
            "finish_result_list Query 1",
            "finish_statement",
        ],
        None,
    );
}

/// A node that the typer did not replace is a typer bug, so binding panics.
#[test]
#[should_panic(expected = "the dialect's typer left the Literal node in a bound expression")]
fn typer_must_replace_each_node() {
    let (dialect, _db, conn) = typing_db("typer-invariant.db");
    dialect.keep_literals();
    let _ = conn.prepare("SELECT 'x'");
}

/// A new empty database with the typed dialect.
fn typed_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let dialect = Arc::new(typing::TypingDialect::default());
    let db = open_db(&io, path, dialect.clone()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (dialect, db, conn)
}

/// A typed database with `t(a INTEGER, b TEXT)` and rows `(1, 'x')`, `(2, 'Y')`, `(3, NULL)`.
fn typed_table_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let (dialect, db, conn) = typed_db(path);
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'Y'), (3, NULL)")
        .unwrap();
    dialect.take_log();
    dialect.reset_calls();
    (dialect, db, conn)
}

/// Each row as text: `|` between columns, `NULL`, texts in quotes, blobs as `x'..'`.
/// It shows stored values, which is what a typed dialect returns.
fn rows_as_text(rows: &[Vec<Value>]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_string(),
                    Value::Numeric(Numeric::Integer(value)) => value.to_string(),
                    Value::Numeric(Numeric::Float(value)) => format!("{:?}", f64::from(*value)),
                    Value::Text(text) => format!("'{}'", text.as_str()),
                    Value::Blob(bytes) => format!(
                        "x'{}'",
                        bytes
                            .iter()
                            .map(|byte| format!("{byte:02x}"))
                            .collect::<String>()
                    ),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

/// Runs `sql` and returns its rows as [rows_as_text] writes them.
#[track_caller]
fn typed_rows(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let rows = statement
        .run_collect_rows()
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    rows_as_text(&rows)
}

/// The error of `sql`, from its preparation or from its run.
#[track_caller]
fn typed_error(conn: &Arc<Connection>, sql: &str) -> LimboError {
    match conn.prepare(sql) {
        Err(error) => error,
        Ok(mut statement) => statement
            .run_collect_rows()
            .expect_err(&format!("{sql} must fail")),
    }
}

/// The code of `error`, if the code of the test dialect raised it.
fn dialect_code(error: &LimboError) -> Option<&'static str> {
    let LimboError::Dialect(error) = error else {
        return None;
    };
    Some(typing::TestError::decode(error).code)
}

/// Checks that preparing `sql` fails with SQLSTATE 0A000 and a message that has `message`.
#[track_caller]
fn assert_not_supported(conn: &Arc<Connection>, sql: &str, message: &str) {
    match conn.prepare(sql).err() {
        Some(LimboError::NotSupported(actual)) if actual.contains(message) => {}
        other => panic!("{sql}: the error is {other:?}, and the test expects {message}"),
    }
}

/// SQLite would say `3 % 4` is 3, `'ab' = 'AB'` is false, and 5 in a text column is `'5'`.
#[test]
fn typer_runs_the_code_of_the_dialect_and_no_engine_rule() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_the_code_of_the_dialect.db");
    assert_eq!(
        typed_rows(&conn, "SELECT 1 + 2, 'x' || 'y', 3 % 4, 'ab' = 'AB', 1 < 0"),
        ["3|'xy'|34|1|0"]
    );
    for name in ["int_add", "text_concat", "int_glue", "text_eq", "int_lt"] {
        assert_eq!(dialect.calls(name), 1, "{name}");
    }
    assert_eq!(
        typed_rows(&conn, "SELECT a % 7, b = 'y', a + a FROM t"),
        ["17|0|2", "27|1|4", "37|NULL|6"]
    );
    // A condition runs the same code.
    assert_eq!(typed_rows(&conn, "SELECT a FROM t WHERE b = 'X'"), ["1"]);
    assert_eq!(typed_rows(&conn, "SELECT a FROM t WHERE a % 1 = 21"), ["2"]);
    // The dialect's assignment cast writes the stored value.
    conn.execute("INSERT INTO t VALUES (4, 5)").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT b FROM t WHERE a = 4"), ["'#5'"]);
    assert_eq!(dialect.calls("int_to_text"), 1);
}

/// The typer reads each column back with the type it was declared with.
#[test]
fn typer_declares_the_columns_of_create_table_as() {
    let (_dialect, _db, conn) = typed_table_db("typer_declares_create_table_as.db");
    conn.execute("CREATE TABLE u AS SELECT a, b, a < 2 AS c, a + a AS d FROM t")
        .unwrap();
    // `+` takes only integers, `||` only text, and WHERE only a boolean.
    assert_eq!(
        typed_rows(&conn, "SELECT a + d, b || 'z' FROM u WHERE c"),
        ["3|'xz'"]
    );
}

/// A collation that SQLite does not have is no error.
#[test]
fn typer_reads_the_collation_of_a_column() {
    let (_dialect, _db, conn) = typed_db("typer_reads_the_collation_of_a_column.db");
    conn.execute(r#"CREATE TABLE c (v TEXT COLLATE "C")"#)
        .unwrap();
    conn.execute("INSERT INTO c VALUES ('x')").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT v || 'y' FROM c"), ["'xy'"]);
}

/// A call is replaced with the function's body, with the arguments in place of the
/// parameters. A strict function is not called with a NULL argument.
#[test]
fn typer_inlines_a_function_written_in_sql() {
    let (dialect, _db, conn) = typed_table_db("typer_inlines_a_function_written_in_sql.db");
    assert_eq!(
        typed_rows(&conn, "SELECT add_one(a) FROM t WHERE 2 < add_one(a)"),
        ["3", "4"]
    );
    // Three rows for WHERE, and two for the select list.
    assert_eq!(dialect.calls("int_add"), 5);
    // The argument can be an aggregate, and a call of another such function.
    assert_eq!(typed_rows(&conn, "SELECT add_one(count(*)) FROM t"), ["4"]);
    assert_eq!(
        typed_rows(&conn, "SELECT add_self(add_one(a)) FROM t WHERE a = 1"),
        ["4"]
    );
    // PostgreSQL calls the function instead of inlining it in these cases.
    for (sql, message) in [
        (
            "SELECT add_self(tick(a)) FROM t",
            "that reads a volatile argument more than once",
        ),
        ("SELECT forever(1)", "that calls itself"),
        (
            "SELECT plus_stamp(1)",
            "whose body is more volatile than the function",
        ),
    ] {
        let err = conn.prepare(sql).unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }
    // A strict function gives NULL for a NULL argument, even when its body calls a
    // non-strict function.
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT strict_nz(nullif(a, 1)) FROM t"),
        ["NULL", "2", "3"]
    );
    assert_eq!(dialect.calls("nz"), 2);
    conn.close().unwrap();
}

/// The arguments go into the subquery before it is planned, so each call reads its own
/// row and two calls do not share a result.
#[test]
fn typer_puts_the_arguments_in_a_subquery_of_a_function_body() {
    let (_dialect, _db, conn) =
        typed_tables_db("typer_puts_the_arguments_in_a_subquery_of_a_function_body.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT a, c_of(a) FROM t",
        &["1|'one'", "2|NULL", "3|'three'"],
    );
    check(
        "SELECT c_of(1), c_of(3), c_of(NULL)",
        &["'one'|'three'|NULL"],
    );
    check("SELECT a FROM t WHERE c_of(a) = 'three'", &["3"]);
    check("SELECT c_of(a + 2) FROM t WHERE a = 1", &["'three'"]);
    // The body's subquery has its own copy of the argument's subquery.
    check("SELECT c_of((SELECT 1))", &["'one'"]);
    check(
        "SELECT a, c_of((SELECT t.a)) FROM t",
        &["1|'one'", "2|NULL", "3|'three'"],
    );
    // The subquery computes the argument for each row it reads, so an argument that must
    // run only once is refused.
    for (sql, message) in [
        (
            "SELECT c_of(tick(a)) FROM t",
            "that reads a volatile argument in a subquery of its body",
        ),
        (
            "SELECT c_of((SELECT tick(a))) FROM t",
            "that reads a volatile argument in a subquery of its body",
        ),
        (
            "SELECT c_of(count(*)) FROM t",
            "that reads an argument with an aggregate call in a subquery of its body",
        ),
        (
            "CREATE TABLE d (x INTEGER, y TEXT DEFAULT (c_of(1)))",
            "whose body has a subquery, in an expression that cannot have a subquery,",
        ),
    ] {
        let err = conn.prepare(sql).unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }
    conn.close().unwrap();
}

/// The body of `deep` has 40 call levels. Calling it 40 levels deep makes 80 levels,
/// which do not fit in a 2 MiB stack, so the call is refused.
#[test]
fn typer_refuses_a_deep_inlined_call() {
    let run = || {
        let (_dialect, _db, conn) = typed_db("typer_refuses_a_deep_inlined_call.db");
        let nested = |levels: usize| {
            format!(
                "SELECT {}deep(1){}",
                "counted(".repeat(levels),
                ")".repeat(levels)
            )
        };
        assert_eq!(typed_rows(&conn, &nested(4)), ["1"]);
        let err = conn.prepare(nested(40)).unwrap_err();
        assert!(err.to_string().contains("nested more than"), "{err}");
        conn.close().unwrap();
    };
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn typer_runs_a_strict_function_on_no_null() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_a_strict_function_on_no_null.db");
    assert_eq!(
        typed_rows(&conn, "SELECT length(b), nz(nullif(a, 1)) FROM t"),
        ["1|0", "1|2", "NULL|3"]
    );
    assert_eq!(dialect.calls("length"), 2);
    assert_eq!(dialect.calls("nz"), 3);
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT length(NULL), nz(NULL), NULL + 1"),
        ["NULL|0|NULL"]
    );
    assert_eq!(dialect.calls("length"), 0);
    assert_eq!(dialect.calls("nz"), 1);
    assert_eq!(dialect.calls("int_add"), 0);
}

/// Volatile and stable functions run for each row. An immutable function on constants
/// runs once, as in PostgreSQL.
#[test]
fn typer_runs_a_function_as_often_as_its_volatility_says() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_a_function_as_often.db");
    assert_eq!(typed_rows(&conn, "SELECT next() FROM t"), ["1", "2", "3"]);
    assert_eq!(dialect.calls("next"), 3);
    assert_eq!(
        typed_rows(&conn, "SELECT stamp(), a FROM t"),
        ["1|1", "2|2", "3|3"]
    );
    assert_eq!(typed_rows(&conn, "SELECT stamp() FROM t"), ["4", "5", "6"]);
    assert_eq!(dialect.calls("stamp"), 6);
    assert_eq!(
        typed_rows(&conn, "SELECT counted(7) FROM t"),
        ["7", "7", "7"]
    );
    assert_eq!(dialect.calls("counted"), 1);
    assert_eq!(typed_rows(&conn, "SELECT tick(7) FROM t"), ["7", "7", "7"]);
    assert_eq!(dialect.calls("tick"), 3);
    // A cast through text is as volatile as its two functions.
    dialect.reset_calls();
    typed_rows(&conn, "SELECT CAST(7 AS TEXT) FROM t");
    assert_eq!(dialect.calls("int_out"), 1);
    typed_rows(&conn, "SELECT CAST(rec(7, NULL) AS TEXT) FROM t");
    assert_eq!(dialect.calls("record_out"), 3);
    // A volatile function in a condition runs for each row too.
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT a FROM t WHERE next() < 3"),
        ["1", "2"]
    );
    assert_eq!(dialect.calls("next"), 3);
    // The value function of a keyword is stable, so it runs for each row.
    assert_eq!(
        typed_rows(&conn, "SELECT current_date FROM t"),
        ["'today'", "'today'", "'today'"]
    );
    assert_eq!(dialect.calls("sql_value"), 3);
}

#[test]
fn typer_passes_the_errors_of_the_code_on() {
    let (_dialect, _db, conn) = typed_table_db("typer_passes_the_errors_of_the_code_on.db");
    let check = |sql: &str, code: &str, message: &str| {
        let error = typed_error(&conn, sql);
        assert_eq!(dialect_code(&error), Some(code), "{sql}: {error:?}");
        assert_eq!(error.to_string(), message, "{sql}");
    };
    check("SELECT fail(a) FROM t", "P0001", "fail(1)");
    check("SELECT a FROM t WHERE fail(a + 1) = 1", "P0001", "fail(2)");
    check("SELECT 2147483647 + 1", "22003", "integer out of range");
    check(
        "SELECT CAST('1' || 'x' AS INTEGER)",
        "22P02",
        "invalid input syntax for type integer: \"1x\"",
    );
}

/// The statement fails when it is prepared, with the dialect's error.
#[test]
fn typer_refuses_a_statement_whose_code_the_dialect_does_not_have() {
    let (_dialect, _db, conn) = typed_table_db("typer_refuses_a_statement_with_no_code.db");
    assert_not_supported(
        &conn,
        "SELECT nocode(1)",
        "no implementation for function 9108",
    );
    assert_not_supported(
        &conn,
        "SELECT a FROM t WHERE nocode(a) = 1",
        "no implementation for function",
    );
    assert_not_supported(
        &conn,
        "SELECT current_time",
        "no implementation for SqlValue",
    );
    assert_not_supported(&conn, "SELECT arr2(arr(1))", "no implementation for Array");
    assert_not_supported(
        &conn,
        "SELECT CAST(a AS PAIR) FROM t",
        "no implementation for function 9124",
    );
    assert_not_supported(
        &conn,
        "SELECT CAST(CAST(b AS VARCHAR) AS INTEGER) FROM t",
        "no implementation for function 9125",
    );
}

/// IS DISTINCT FROM and NULLIF call the equality function only on two non-NULL values.
#[test]
fn typer_runs_distinct_and_nullif() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_distinct_and_nullif.db");
    // `x IS NOT y` is `x IS DISTINCT FROM y` in the test dialect.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT 1 IS NOT 2, 1 IS NOT 1, nullif(1, 1) IS NOT 1, 1 IS NOT nullif(1, 1), \
             nullif(1, 1) IS NOT nullif(2, 2), 'a' IS NOT 'A', 1 IS 1"
        ),
        ["1|0|1|1|0|0|1"]
    );
    dialect.reset_calls();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT b IS NOT 'X', nullif(a, 2), nullif(b, 'X') FROM t"
        ),
        ["0|1|NULL", "1|NULL|'Y'", "1|3|NULL"]
    );
    // The third row has a NULL text: no call for it.
    assert_eq!(dialect.calls("text_eq"), 4);
    assert_eq!(dialect.calls("int_eq"), 3);
}

/// `x = ANY (array)` and `x = ALL (array)` stop at the element that decides the result,
/// and follow PostgreSQL's NULL rules.
#[test]
fn typer_runs_scalar_array_operators() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_scalar_array_operators.db");
    let check = |sql: &str, rows: &[&str], function: &str, calls: usize| {
        dialect.reset_calls();
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
        assert_eq!(dialect.calls(function), calls, "{sql}");
    };
    // ANY is true at the first true element.
    check("SELECT eq_any(2, arr(1, 2, 3))", &["1"], "int_eq", 2);
    check("SELECT eq_any(5, arr(1, 2))", &["0"], "int_eq", 2);
    // A NULL element gives NULL when no element is true. The strict function skips it.
    check("SELECT eq_any(5, arr(1, NULL, 2))", &["NULL"], "int_eq", 2);
    check("SELECT eq_any(2, arr(1, NULL, 2))", &["1"], "int_eq", 2);
    // ALL is false at the first false element.
    check("SELECT eq_all(1, arr(1, 1))", &["1"], "int_eq", 2);
    check("SELECT eq_all(1, arr(1, 2, 1))", &["0"], "int_eq", 2);
    check("SELECT eq_all(1, arr(1, NULL))", &["NULL"], "int_eq", 1);
    check("SELECT eq_all(1, arr(NULL, 2))", &["0"], "int_eq", 1);
    // A NULL scalar gives NULL for a strict function, with no call.
    check("SELECT eq_any(NULL, arr(1, 2))", &["NULL"], "int_eq", 0);
    // An empty array gives false for ANY and true for ALL, even for a NULL scalar.
    check(
        "SELECT eq_any(1, arr0()), eq_all(1, arr0())",
        &["0|1"],
        "int_eq",
        0,
    );
    check(
        "SELECT eq_any(NULL, arr0()), eq_all(NULL, arr0())",
        &["0|1"],
        "int_eq",
        0,
    );
    // A NULL array gives NULL.
    check(
        "SELECT eq_any(1, CAST(NULL AS INTARRAY))",
        &["NULL"],
        "int_eq",
        0,
    );
    // A non-strict function runs on a NULL scalar and on a NULL element.
    check(
        "SELECT same_any(NULL, arr(1, NULL, 2))",
        &["1"],
        "int_same",
        2,
    );
    check(
        "SELECT same_all(NULL, arr(nullif(1, 1), NULL))",
        &["1"],
        "int_same",
        2,
    );
    check(
        "SELECT a, eq_any(a, arr(3, 1)) FROM t",
        &["1|1", "2|0", "3|1"],
        "int_eq",
        5,
    );
    // The dialect gives the elements once per row.
    assert_eq!(dialect.calls("array_elements"), 3);
}

/// A cast that keeps the stored value runs no code. A cast through text runs the source
/// type's output function and the target type's input function.
#[test]
fn typer_runs_casts() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_casts.db");
    assert_eq!(
        typed_rows(&conn, "SELECT CAST(b AS VARCHAR), CAST(a AS TEXT) FROM t"),
        ["'x'|'1'", "'Y'|'2'", "NULL|'3'"]
    );
    assert_eq!(dialect.calls("int_out"), 3);
    assert_eq!(dialect.calls("text_in"), 3);
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT CAST('1' || '2' AS INTEGER) + 1"),
        ["13"]
    );
    assert_eq!((dialect.calls("text_out"), dialect.calls("int_in")), (1, 1));
    // The output function skips NULL. The input function runs on NULL only when not strict.
    dialect.reset_calls();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CAST(nullif(1, 1) AS TEXT), CAST(nullif('a', 'a') AS INTEGER)"
        ),
        ["NULL|NULL"]
    );
    assert_eq!((dialect.calls("int_out"), dialect.calls("text_in")), (0, 1));
    assert_eq!((dialect.calls("text_out"), dialect.calls("int_in")), (0, 0));
    // An expression's collation is the collation of the call site.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT 'a' = 'A', 'a' COLLATE exact = 'A', collation_of('a' COLLATE exact), \
             collation_of('a')"
        ),
        ["1|0|'exact'|'none'"]
    );
    assert_eq!(
        typed_rows(&conn, "SELECT a FROM t WHERE b COLLATE exact = 'y'"),
        [] as [&str; 0]
    );
}

/// The dialect builds arrays, rows and blob values, and the engine reads none of their
/// bytes. An array cast casts each element, NULL too.
#[test]
fn typer_runs_arrays_rows_and_blob_values() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_arrays_rows_and_blob_values.db");
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT arr(1, NULL), pair(1, 2), pair_first(pair(a, 7)) FROM t WHERE a = 3"
        ),
        ["x'010000000100'|x'0000000100000002'|3"]
    );
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CAST(arr(a, 5) AS TEXT), CAST(pair(a, a) AS TEXT), CAST(arr('p', b) AS TEXT) FROM t"
        ),
        [
            "'{1,5}'|'(1,1)'|'{p,x}'",
            "'{2,5}'|'(2,2)'|'{p,Y}'",
            "'{3,5}'|'(3,3)'|'{p,NULL}'"
        ]
    );
    dialect.reset_calls();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CAST(CAST(arr(1, NULL, 3) AS TEXTARRAY) AS TEXT), \
             CAST(CAST(CAST(NULL AS INTARRAY) AS TEXTARRAY) AS TEXT)"
        ),
        ["'{1,NULL,3}'|NULL"]
    );
    assert_eq!(dialect.calls("array_elements"), 1);
    assert_eq!(dialect.calls("array_with_elements"), 1);
    // The output function runs for the two non-NULL elements, and the input function, which
    // is not strict, for all three. The two casts to text run the input function too.
    assert_eq!((dialect.calls("int_out"), dialect.calls("text_in")), (2, 5));
    assert_eq!(dialect.calls("text_array_out"), 1);
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CAST(CAST(arr(a, 0) AS TEXTARRAY) AS TEXT) FROM t"
        ),
        ["'{1,0}'", "'{2,0}'", "'{3,0}'"]
    );
    // A row, and the test of a row for NULL.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CAST(rec(a, b, NULL) AS TEXT), row_is_null(rec(b, NULL)), \
             row_is_not_null(rec(a, b)) FROM t"
        ),
        ["'(1,x,)'|0|1", "'(2,Y,)'|0|1", "'(3,,)'|1|0"]
    );
}

/// CASE computes its operand once, and stops at the first true condition.
#[test]
fn typer_runs_case() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_case.db");
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CASE WHEN a < 2 THEN 'low' WHEN a < 3 THEN 'mid' ELSE 'high' END FROM t"
        ),
        ["'low'", "'mid'", "'high'"]
    );
    assert_eq!(dialect.calls("int_lt"), 5);
    dialect.reset_calls();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CASE tick(a) WHEN 1 THEN 'one' WHEN 2 THEN 'two' END FROM t"
        ),
        ["'one'", "'two'", "NULL"]
    );
    assert_eq!((dialect.calls("tick"), dialect.calls("int_eq")), (3, 5));
    dialect.reset_calls();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CASE WHEN a = 1 THEN tick(10) ELSE tick(20) END FROM t"
        ),
        ["10", "20", "20"]
    );
    assert_eq!(dialect.calls("tick"), 3);
    // A CASE in a CASE: each reads its own operand.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CASE a WHEN 1 THEN CASE b WHEN 'X' THEN 'in' ELSE 'out' END \
             WHEN 2 THEN CASE a WHEN 2 THEN b END END FROM t"
        ),
        ["'in'", "'Y'", "NULL"]
    );
    // A CASE of constants, with a NULL condition.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT CASE WHEN nullif(1, 1) = 1 THEN 1 WHEN 2 = 2 THEN 2 END, \
             CASE 5 WHEN 6 THEN 1 END"
        ),
        ["2|NULL"]
    );
}

/// COALESCE stops at the first non-NULL argument. GREATEST and LEAST skip NULLs.
#[test]
fn typer_runs_coalesce_greatest_and_least() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_coalesce_greatest_and_least.db");
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT coalesce(nullif(a, 1), tick(100), tick(200)) FROM t"
        ),
        ["100", "2", "3"]
    );
    assert_eq!(dialect.calls("tick"), 1);
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT coalesce(b, 'none'), coalesce(NULL, NULL) FROM t"
        ),
        ["'x'|NULL", "'Y'|NULL", "'none'|NULL"]
    );
    dialect.reset_calls();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT greatest(1, 3, 2), least(3, 1, 2), greatest(nullif(1, 1), 2), \
             least(2, nullif(1, 1)), greatest(nullif(1, 1), nullif(2, 2))"
        ),
        ["3|1|2|2|NULL"]
    );
    assert_eq!(dialect.calls("int_cmp"), 4);
    assert_eq!(
        typed_rows(&conn, "SELECT greatest(a, 2), least(a, 2) FROM t"),
        ["2|1", "2|2", "3|2"]
    );
}

/// Rows compare pair by pair, and the first pair that is not equal decides.
/// A NULL in a pair that the comparison reaches returns NULL. Later pairs are not compared.
#[test]
fn typer_runs_row_comparisons() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_row_comparisons.db");
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT row_lt(1, 2, 1, 3), row_lt(1, 3, 1, 3), row_le(1, 3, 1, 3), \
             row_ge(1, 3, 1, 3), row_gt(1, 3, 1, 3), row_gt(2, 0, 1, 9), row_le(2, 0, 1, 9)"
        ),
        ["1|0|1|1|0|1|0"]
    );
    assert_eq!(dialect.calls("int_cmp"), 12);
    dialect.reset_calls();
    // The first pair decides before the NULL of the second pair.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT row_lt(1, nullif(1, 1), 2, 0), row_lt(1, nullif(1, 1), 1, 0), \
             row_lt(nullif(1, 1), 0, 1, 0)"
        ),
        ["1|NULL|NULL"]
    );
    assert_eq!(dialect.calls("int_cmp"), 2);
    assert_eq!(
        typed_rows(&conn, "SELECT a FROM t WHERE row_ge(a, 0, 2, 0)"),
        ["2", "3"]
    );
}

/// AND, OR, NOT and boolean tests follow SQL three-valued logic on stored booleans,
/// and skip the right operand when the left decides.
#[test]
fn typer_runs_boolean_logic() {
    let (_dialect, _db, conn) = typed_table_db("typer_runs_boolean_logic.db");
    // Each test's operand is true, false and NULL.
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT is_true(b = 'x'), is_not_true(b = 'x'), is_false(b = 'x'), \
             is_not_false(b = 'x'), is_unknown(b = 'x'), is_not_unknown(b = 'x') FROM t"
        ),
        ["1|0|0|1|0|1", "0|1|1|0|0|1", "0|1|0|1|1|0"]
    );
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT NOT b = 'x', b = 'x' AND a < 3, b = 'x' OR a < 3, b = 'x' AND a < 1, \
             b = 'x' OR a < 4 FROM t"
        ),
        ["0|1|1|0|1", "1|0|1|0|1", "NULL|0|NULL|0|1"]
    );
    assert_eq!(
        typed_rows(&conn, "SELECT b IS NULL, b IS NOT NULL, a IS NULL FROM t"),
        ["0|1|0", "0|1|0", "1|0|0"]
    );
}

/// A parameter's value is read in the stored form of its typed type.
#[test]
fn typer_runs_parameters() {
    let (dialect, _db, conn) = typed_table_db("typer_runs_parameters.db");
    let mut statement = conn
        .prepare("SELECT ? + 1, length(?), a FROM t WHERE a = ?")
        .unwrap();
    let one = std::num::NonZero::new(1).unwrap();
    statement
        .bind_at(one, Value::Numeric(Numeric::Integer(41)))
        .unwrap();
    statement
        .bind_at(one.saturating_add(1), Value::build_text("four"))
        .unwrap();
    statement
        .bind_at(one.saturating_add(2), Value::Numeric(Numeric::Integer(2)))
        .unwrap();
    assert_eq!(
        rows_as_text(&statement.run_collect_rows().unwrap()),
        ["42|4|2"]
    );
    // The parameters are constants of the statement.
    assert_eq!((dialect.calls("int_add"), dialect.calls("length")), (1, 1));
}

/// The float NaN too.
#[test]
fn typer_runs_constants_in_stored_form() {
    let (_dialect, _db, conn) = typed_table_db("typer_runs_constants_in_stored_form.db");
    assert_eq!(
        typed_rows(&conn, "SELECT 7, 'k', NULL, nan() FROM t WHERE a = 1"),
        ["7|'k'|NULL|NaN"]
    );
}

/// PostgreSQL sends these types to the client.
#[test]
fn typer_gives_the_type_of_each_result_column() {
    let (_dialect, _db, conn) = typed_tables_db("typer_gives_result_column_types.db");
    let check = |sql: &str, types: &[turso_core::ast::TypeId]| {
        let statement = conn
            .prepare(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let actual: Vec<_> = (0..statement.num_columns())
            .map(|index| {
                statement
                    .get_column_type_info(index)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"))
                    .and_then(|info| info.dialect_type)
                    .map(|ty| ty.id)
            })
            .collect();
        let expected: Vec<_> = types.iter().copied().map(Some).collect();
        assert_eq!(actual, expected, "{sql}");
    };
    use typing::{BOOL, INT, TEXT};
    check("SELECT 1 + 1, 'k', 1 < 2", &[INT, TEXT, BOOL]);
    check("SELECT *, b || 'x' FROM t", &[INT, TEXT, TEXT]);
    check("SELECT s.* FROM (SELECT b, a FROM t) AS s", &[TEXT, INT]);
    check(
        "SELECT count(*), (SELECT c FROM u LIMIT 1) FROM t",
        &[INT, TEXT],
    );
    check("VALUES (1, 'x'), (2, NULL)", &[INT, TEXT]);
    check("INSERT INTO t VALUES (4, 'z') RETURNING *", &[INT, TEXT]);
    check("UPDATE t SET a = 5 RETURNING b, a < 3", &[TEXT, BOOL]);
    check("DELETE FROM t RETURNING b, a", &[TEXT, INT]);
    check("DELETE FROM t", &[]);
}

/// As [typed_table_db], plus the table `u(a INTEGER, c TEXT)` with the rows `(1, 'one')`,
/// `(3, 'three')` and `(NULL, 'none')`.
fn typed_tables_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let (dialect, db, conn) = typed_table_db(path);
    conn.execute("CREATE TABLE u (a INTEGER, c TEXT)").unwrap();
    conn.execute("INSERT INTO u VALUES (1, 'one'), (3, 'three'), (NULL, 'none')")
        .unwrap();
    dialect.take_log();
    dialect.reset_calls();
    (dialect, db, conn)
}

/// The name of a table of the query that no column has is the row of the table, when the dialect
/// accepts it. The code of the dialect makes the value from the columns. The value is NULL for a
/// row that an outer join left out, also in a query that groups its rows.
#[test]
fn typer_reads_the_row_of_a_table() {
    let (dialect, _db, conn) = typed_tables_db("typer_reads_the_row_of_a_table.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT CAST(t AS TEXT) FROM t",
        &["'(1,x)'", "'(2,Y)'", "'(3,)'"],
    );
    assert_eq!(dialect.calls("row"), 3);
    // The name that the query gives the table, and a column before a table.
    check(
        "SELECT CAST(x AS TEXT) FROM t AS x WHERE a = 1",
        &["'(1,x)'"],
    );
    check("SELECT CAST(a AS TEXT) FROM t AS a WHERE a = 1", &["'1'"]);
    // The row of a table of the query around a subquery.
    check(
        "SELECT (SELECT CAST(t AS TEXT)) FROM t WHERE a = 2",
        &["'(2,Y)'"],
    );
    // A row that the outer join found is not NULL, and a row that it left out is NULL: the
    // code of the row does not run for it.
    dialect.reset_calls();
    check(
        "SELECT t.a, CAST(u AS TEXT), row_is_null(u) FROM t LEFT JOIN u ON t.a = u.a",
        &["1|'(1,one)'|0", "2|NULL|1", "3|'(3,three)'|0"],
    );
    assert_eq!(dialect.calls("row"), 4);
    // A query that groups its rows computes the row from the row that it sorted, which has the
    // row id of the table.
    check(
        "SELECT t.a, count(u), list(CAST(u AS TEXT)) FROM t LEFT JOIN u ON t.a = u.a GROUP BY t.a",
        &["1|1|'(1,one)'", "2|0|NULL", "3|1|'(3,three)'"],
    );
    // A subquery in FROM has a row too. A row that the outer join left out is NULL, and a row of
    // NULLs that the subquery returned is a row.
    check(
        "SELECT CAST(s AS TEXT) FROM (SELECT a, c FROM u WHERE a = 1) AS s",
        &["'(1,one)'"],
    );
    dialect.reset_calls();
    check(
        "SELECT CAST(s AS TEXT) FROM t LEFT JOIN (SELECT a, c FROM u) AS s ON t.a = s.a",
        &["'(1,one)'", "NULL", "'(3,three)'"],
    );
    assert_eq!(dialect.calls("row"), 2);
    check(
        "SELECT CAST(s AS TEXT) FROM t LEFT JOIN (SELECT NULL AS n) AS s ON t.a = 1",
        &["'()'", "NULL", "NULL"],
    );
    // A result column that is the row of a table has the name of the table in the query.
    for (sql, name) in [("SELECT t FROM t", "t"), ("SELECT x FROM t AS x", "x")] {
        let statement = conn.prepare(sql).unwrap();
        assert_eq!(statement.get_column_name(0), name, "{sql}");
    }
}

/// A condition keeps a row only when it is true, not when it is false or NULL.
#[test]
fn typer_runs_conditions() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_conditions.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check("SELECT a FROM t WHERE b = 'x' OR a < 3", &["1", "2"]);
    check("SELECT a FROM t WHERE NOT b = 'x'", &["2"]);
    check("SELECT a FROM t WHERE b = 'x' AND a < 3", &["1"]);
    check("SELECT a FROM t WHERE NOT (b = 'x' AND a < 3)", &["2", "3"]);
    check("SELECT a FROM t WHERE NOT (b = 'x' OR a < 3)", &[]);
    check("SELECT a FROM t WHERE b IS NULL", &["3"]);
    check("SELECT a FROM t WHERE b IS NOT NULL AND NOT a = 1", &["2"]);
    check("SELECT a FROM t WHERE is_not_true(b = 'x')", &["2", "3"]);
    check("SELECT a FROM t WHERE a BETWEEN 2 AND 3", &["2", "3"]);
    check("SELECT a FROM t WHERE a NOT BETWEEN 2 AND 3", &["1"]);
    check("SELECT a FROM t WHERE a IN (1, 3)", &["1", "3"]);
    check("SELECT a FROM t WHERE b NOT IN ('X', 'z')", &["2"]);
    check(
        "SELECT a FROM t WHERE CASE WHEN a = 1 THEN b = 'X' ELSE a < 3 END",
        &["1", "2"],
    );
    check(
        "SELECT a FROM t WHERE coalesce(b = 'y', a = 3)",
        &["2", "3"],
    );
    check("SELECT a FROM t WHERE eq_any(a, arr(3, 1))", &["1", "3"]);
    check("SELECT a FROM t WHERE b IS NOT 'x'", &["2", "3"]);
    // A constant condition.
    check("SELECT a FROM t WHERE 1 = 2", &[]);
    check("SELECT a FROM t WHERE 'a' = 'A'", &["1", "2", "3"]);
    check("SELECT a FROM t WHERE nullif(1, 1) = 1", &[]);
    // JOIN ON, JOIN USING, and a join with its condition in WHERE.
    check(
        "SELECT t.a, u.c FROM t JOIN u ON t.a = u.a",
        &["1|'one'", "3|'three'"],
    );
    check(
        "SELECT t.a, u.c FROM t LEFT JOIN u ON t.a = u.a AND u.c = 'ONE'",
        &["1|'one'", "2|NULL", "3|NULL"],
    );
    check(
        "SELECT t.b, u.c FROM t JOIN u USING (a)",
        &["'x'|'one'", "NULL|'three'"],
    );
    check(
        "SELECT t.a, u.c FROM t, u WHERE t.a + 2 = u.a",
        &["1|'three'"],
    );
}

/// LIMIT and OFFSET read a count that the dialect's function computed.
#[test]
fn typer_runs_limit_and_offset() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_limit_and_offset.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check("SELECT a FROM t LIMIT 2", &["1", "2"]);
    check("SELECT a FROM t LIMIT 1 + 1 OFFSET 0 + 1", &["2", "3"]);
    check("SELECT a FROM t LIMIT 0", &[]);
    let mut statement = conn.prepare("SELECT a FROM t LIMIT ? OFFSET ?").unwrap();
    let one = std::num::NonZero::new(1).unwrap();
    statement
        .bind_at(one, Value::Numeric(Numeric::Integer(1)))
        .unwrap();
    statement
        .bind_at(one.saturating_add(1), Value::Numeric(Numeric::Integer(2)))
        .unwrap();
    assert_eq!(rows_as_text(&statement.run_collect_rows().unwrap()), ["3"]);
}

/// A scalar subquery and EXISTS, with and without a read of the outer query.
#[test]
fn typer_runs_subqueries() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_subqueries.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT a, (SELECT c FROM u WHERE u.a = t.a) FROM t",
        &["1|'one'", "2|NULL", "3|'three'"],
    );
    check(
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
        &["1", "3"],
    );
    check(
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
        &["2"],
    );
    check(
        "SELECT a, EXISTS (SELECT 1 FROM u WHERE u.c = 'ONE') FROM t WHERE a = 1",
        &["1|1"],
    );
    check(
        "SELECT a FROM t WHERE a + 2 = (SELECT a FROM u WHERE c = 'THREE')",
        &["1"],
    );
    check(
        "SELECT (SELECT a + 1 FROM u WHERE c = 'one') % 5, (SELECT a FROM u WHERE a = 7)",
        &["25|NULL"],
    );
    // A subquery in FROM.
    check(
        "SELECT s.x % 1 FROM (SELECT a + 1 AS x FROM t WHERE a < 3) AS s",
        &["21", "31"],
    );
}

/// `series(n)` returns 1 to n. Core runs it as a scan in FROM, and runs a call in a select list
/// as a join with that scan.
#[test]
fn typer_runs_a_set_returning_function() {
    let (dialect, _db, conn) = typed_db("typer_runs_a_set_returning_function.db");
    conn.execute("CREATE TABLE t (a INTEGER)").unwrap();
    conn.execute("INSERT INTO t VALUES (10), (20)").unwrap();
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT * FROM series(3)"),
        ["1", "2", "3"]
    );
    assert_eq!(
        typed_rows(&conn, "SELECT s FROM series(2) AS s"),
        ["1", "2"]
    );
    assert_eq!(dialect.calls("series"), 2);
    // The scan is the inner loop, so the rows of one row of t come together.
    assert_eq!(
        typed_rows(&conn, "SELECT a, series(2) FROM t"),
        ["10|1", "10|2", "20|1", "20|2"]
    );
    assert_eq!(dialect.calls("series"), 4);
    assert_eq!(typed_rows(&conn, "SELECT series(2)"), ["1", "2"]);
}

#[test]
fn typer_refuses_a_set_returning_call_that_core_cannot_run() {
    let (_dialect, _db, conn) = typed_db("typer_refuses_a_set_returning_call.db");
    conn.execute("CREATE TABLE t (a INTEGER)").unwrap();
    assert_not_supported(
        &conn,
        "SELECT series(2), series(3)",
        "more than one set-returning function in a select list is not supported",
    );
    for sql in [
        "SELECT a FROM t WHERE series(2) = 1",
        "SELECT nz(series(2))",
    ] {
        assert_not_supported(
            &conn,
            sql,
            "a set-returning function is supported only in FROM and as a column of a select list",
        );
    }
}

/// INSERT, UPDATE and DELETE store and read each value through the dialect's functions.
#[test]
fn typer_runs_insert_update_and_delete() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_insert_update_and_delete.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    conn.execute("CREATE TABLE d (a INTEGER, b TEXT DEFAULT 8, c INTEGER DEFAULT (2 % 3))")
        .unwrap();
    // The dialect's cast converts the DEFAULT of a text column.
    conn.execute("INSERT INTO d (a) VALUES (1)").unwrap();
    conn.execute("INSERT INTO d VALUES (2, 7, 5 + 1), (3, 'k', NULL)")
        .unwrap();
    conn.execute("INSERT INTO d DEFAULT VALUES").unwrap();
    check(
        "SELECT a, b, c FROM d",
        &["1|'#8'|23", "2|'#7'|6", "3|'k'|NULL", "NULL|'#8'|23"],
    );
    // INSERT from a query: the dialect's cast converts an integer to text.
    conn.execute("DELETE FROM d").unwrap();
    conn.execute("INSERT INTO d (a, b) SELECT a % 2, a FROM t WHERE b = 'X' OR a = 3")
        .unwrap();
    conn.execute("INSERT INTO d (b, a) SELECT c, a FROM u")
        .unwrap();
    check(
        "SELECT a, b, c FROM d",
        &[
            "12|'#1'|23",
            "32|'#3'|23",
            "1|'one'|23",
            "3|'three'|23",
            "NULL|'none'|23",
        ],
    );
    // UPDATE with a dialect condition and dialect values.
    dialect.reset_calls();
    conn.execute("UPDATE d SET b = a, c = c % 1 WHERE b = 'ONE' OR a IS NULL")
        .unwrap();
    assert_eq!(dialect.calls("int_to_text"), 1);
    check(
        "SELECT a, b, c FROM d",
        &[
            "12|'#1'|23",
            "32|'#3'|23",
            "1|'#1'|231",
            "3|'three'|23",
            "NULL|NULL|231",
        ],
    );
    conn.execute("UPDATE d SET a = a + 1").unwrap();
    check("SELECT a FROM d", &["13", "33", "2", "4", "NULL"]);
    // DELETE with a dialect condition.
    conn.execute("DELETE FROM d WHERE b = 'THREE' OR a < 3")
        .unwrap();
    check("SELECT a FROM d", &["13", "33", "NULL"]);
    // An error of the code ends the statement, and it changes no row.
    assert!(matches!(
        typed_error(&conn, "UPDATE d SET a = a + 2147483640"),
        LimboError::Dialect(_)
    ));
    check("SELECT a FROM d", &["13", "33", "NULL"]);
}

/// ADD COLUMN writes the converted DEFAULT of a typed column into each existing row, also a
/// DEFAULT that SQLite accepts only for an empty table.
#[test]
fn typer_converts_the_default_of_add_column_for_existing_rows() {
    let (_dialect, _db, conn) = typed_table_db("typer_converts_the_default_of_add_column.db");
    conn.execute("ALTER TABLE t ADD COLUMN c TEXT DEFAULT 8")
        .unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN d INTEGER DEFAULT (2 % 3)")
        .unwrap();
    conn.execute("INSERT INTO t (a) VALUES (4)").unwrap();
    assert_eq!(
        typed_rows(&conn, "SELECT a, c, d FROM t"),
        ["1|'#8'|23", "2|'#8'|23", "3|'#8'|23", "4|'#8'|23"]
    );
    typed_error(&conn, "ALTER TABLE t ADD COLUMN e INTEGER NOT NULL");
}

/// RETURNING uses the dialect's functions, on the row that was written or deleted.
#[test]
fn typer_runs_returning() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_returning.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "INSERT INTO t VALUES (4, 9), (5, 'z') RETURNING a % 1, b || '!'",
        &["41|'#9!'", "51|'z!'"],
    );
    check(
        "UPDATE t SET a = a + 10 WHERE b = 'Z' RETURNING a, length(b)",
        &["15|1"],
    );
    check(
        "DELETE FROM t WHERE a < 3 RETURNING a + 1, b = 'X'",
        &["2|1", "3|0"],
    );
    check(
        "INSERT INTO t SELECT a, c FROM u WHERE a = 1 RETURNING a, 'k'",
        &["1|'k'"],
    );
    check("SELECT a FROM t", &["3", "4", "15", "1"]);
}

/// CHECK constraints and partial index conditions use the dialect's rules.
#[test]
fn typer_runs_check_constraints_and_partial_indexes() {
    let (_dialect, _db, conn) = typed_db("typer_runs_check_constraints.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    conn.execute(
        "CREATE TABLE c (a INTEGER CHECK (a < 10), b TEXT, CHECK (b = 'ok' OR a % 1 = 11))",
    )
    .unwrap();
    // The dialect's equality ignores case, and a CHECK accepts a NULL condition.
    conn.execute("INSERT INTO c VALUES (2, 'OK'), (1, 'no'), (NULL, NULL), (3, NULL)")
        .unwrap();
    for sql in [
        "INSERT INTO c VALUES (10, 'ok')",
        "INSERT INTO c VALUES (2, 'no')",
        "UPDATE c SET a = a + 8 WHERE a = 2",
        "UPDATE c SET b = 'bad' WHERE a = 2",
    ] {
        let error = typed_error(&conn, sql);
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "{sql}: {error}"
        );
    }
    check(
        "SELECT a, b FROM c",
        &["2|'OK'", "1|'no'", "NULL|NULL", "3|NULL"],
    );
    // A partial index keeps the rows for which its condition is true.
    conn.execute("CREATE INDEX c_a ON c (a) WHERE b = 'ok'")
        .unwrap();
    conn.execute("INSERT INTO c VALUES (4, 'Ok'), (5, NULL)")
        .unwrap();
    conn.execute("UPDATE c SET b = 'ok' WHERE a = 1").unwrap();
    conn.execute("DELETE FROM c WHERE a = 2").unwrap();
    check(
        "SELECT a, b FROM c",
        &["1|'ok'", "NULL|NULL", "3|NULL", "4|'Ok'", "5|NULL"],
    );
    check("PRAGMA integrity_check", &["'ok'"]);
}

/// SQLite's affinity converts no value. With it, the first row would be `12|'1'|7|5.0`.
#[test]
fn typer_stores_each_value_in_the_stored_form_of_the_dialect() {
    let (_dialect, _db, conn) = typed_table_db("typer_stores_each_value.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    conn.execute("CREATE TABLE s (x LABEL, y CHARFLAG, z INTLABEL, r FLOATY, p PAIR, q INTARRAY)")
        .unwrap();
    conn.execute(
        "INSERT INTO s VALUES ('12', 't', '7', 5, pair(1, 2), arr(1, 2)), \
         ('1e3', 'f', '0x10', 6, NULL, NULL)",
    )
    .unwrap();
    conn.execute("INSERT INTO s (x, z, r) SELECT '34', b || '5', a FROM t WHERE a = 1")
        .unwrap();
    let rows = [
        "'12'|1|'7'|5|x'0000000100000002'|x'01000000010100000002'",
        "'1e3'|0|'0x10'|6|NULL|NULL",
        "'34'|NULL|'x5'|1|NULL|NULL",
    ];
    check("SELECT x, y, z, r, p, q FROM s", &rows);
    // Each code fails on a value that is not in its type's stored form.
    check(
        "SELECT length(x), is_true(y), z || '!', r + 1, pair_first(p), eq_any(2, q) FROM s",
        &[
            "2|1|'7!'|6|1|1",
            "3|0|'0x10!'|7|NULL|NULL",
            "2|0|'x5!'|2|NULL|NULL",
        ],
    );
    conn.execute("UPDATE s SET x = '56', z = '78', y = 't', r = r + 1 WHERE r = 1")
        .unwrap();
    check(
        "SELECT x, y, z, r FROM s WHERE x = '56'",
        &["'56'|1|'78'|2"],
    );
    check(
        "UPDATE s SET r = 9 WHERE z = '78' RETURNING x, y, z, r",
        &["'56'|1|'78'|9"],
    );
}

/// A NULL LIMIT or OFFSET means none. A scalar subquery keeps its constant LIMIT.
#[test]
fn typer_runs_null_and_subquery_limits() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_null_and_subquery_limits.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check("SELECT a FROM t LIMIT nullif(1, 1)", &["1", "2", "3"]);
    check("SELECT a FROM t LIMIT 2 OFFSET nullif(1, 1)", &["1", "2"]);
    check("SELECT a FROM t LIMIT nullif(1, 1) OFFSET 2", &["3"]);
    check(
        "SELECT (SELECT c FROM u LIMIT 1), (SELECT c FROM u LIMIT 0)",
        &["'one'|NULL"],
    );
    check(
        "SELECT (SELECT c FROM u LIMIT 1 + 1), (SELECT c FROM u LIMIT nullif(1, 1) OFFSET 1)",
        &["'one'|'three'"],
    );
    check(
        "SELECT a FROM t LIMIT (SELECT 2) OFFSET (SELECT 1)",
        &["2", "3"],
    );
}

/// The dialect tests each LIMIT and OFFSET, OFFSET first, wherever the query is.
#[test]
fn typer_tests_the_count_of_limit_and_offset() {
    let (dialect, _db, conn) = typed_tables_db("typer_tests_the_count_of_limit.db");
    // Each parameter is -1: the test dialect has no negative constant.
    let fails = |sql: &str, clause: &str| {
        let mut statement = conn.prepare(sql).unwrap();
        for index in 1..=statement.parameters_count() {
            statement
                .bind_at(
                    std::num::NonZero::new(index).unwrap(),
                    Value::Numeric(Numeric::Integer(-1)),
                )
                .unwrap();
        }
        match statement.run_collect_rows() {
            Err(LimboError::Dialect(error)) => {
                assert_eq!(error.to_string(), format!("negative {clause}"), "{sql}")
            }
            other => panic!("{sql}: {other:?}"),
        }
    };
    for (sql, clause) in [
        ("SELECT 1 LIMIT ?", "LIMIT"),
        ("SELECT 1 LIMIT 1 OFFSET ?", "OFFSET"),
        ("SELECT a FROM t LIMIT ? OFFSET ?", "OFFSET"),
        ("SELECT a FROM t LIMIT (SELECT 0 + ?)", "LIMIT"),
        ("SELECT (SELECT a FROM t LIMIT ?)", "LIMIT"),
        ("SELECT 1 WHERE EXISTS (SELECT a FROM t LIMIT ?)", "LIMIT"),
        (
            "SELECT 1 WHERE EXISTS (SELECT a FROM t LIMIT 1 OFFSET ?)",
            "OFFSET",
        ),
        ("SELECT 1 WHERE 1 IN (SELECT a FROM t LIMIT ?)", "LIMIT"),
        ("SELECT * FROM (SELECT a FROM t LIMIT ?) AS s", "LIMIT"),
        ("SELECT count(*) FROM t LIMIT ?", "LIMIT"),
    ] {
        fails(sql, clause);
    }
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT a FROM t LIMIT 2 OFFSET 1"),
        ["2", "3"]
    );
    assert_eq!((dialect.calls("LIMIT"), dialect.calls("OFFSET")), (1, 1));
}

/// `x IN (subquery)` uses the typer's `=`. When no index search can run that operator in both
/// directions, as for INTEGER against BIGINT, the probe calls it on each stored value. Two types
/// with no `=` get the dialect's error.
#[test]
fn typer_runs_in_subquery_only_with_the_equality_of_the_dialect() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_in_subquery.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check("SELECT a FROM t WHERE a IN (SELECT a FROM u)", &["1", "3"]);
    check(
        "SELECT a FROM t WHERE a + 2 IN (SELECT a % 0 + 1 FROM u)",
        &[],
    );
    check(
        "SELECT a, a + 2 IN (SELECT a FROM u WHERE a = 3) FROM t",
        &["1|1", "2|0", "3|0"],
    );
    check("SELECT a FROM t WHERE a NOT IN (SELECT a FROM u)", &[]);
    dialect.reset_calls();
    check(
        "SELECT a FROM t WHERE b IN (SELECT 'X' UNION ALL SELECT c FROM u)",
        &["1"],
    );
    assert!(dialect.calls("text_cmp.keys") > 0);
    check(
        "SELECT a, b NOT IN (SELECT 'y' UNION ALL SELECT c FROM u) FROM t",
        &["1|1", "2|0", "3|NULL"],
    );
    // SQLite's order is stated only for a BIGINT key and an INTEGER value, but the optimizer
    // could search an index on `a` with each stored BIGINT.
    conn.execute("CREATE TABLE big (b BIGINT)").unwrap();
    conn.execute("INSERT INTO big VALUES (2), (NULL)").unwrap();
    check("SELECT a FROM t WHERE a IN (SELECT b FROM big)", &["2"]);
    check(
        "SELECT a, a NOT IN (SELECT b FROM big) FROM t",
        &["1|NULL", "2|0", "3|NULL"],
    );
    match conn
        .prepare("SELECT a FROM t WHERE CAST(b AS VARCHAR) IN (SELECT a FROM u)")
        .err()
    {
        Some(LimboError::ParseError(message)) => {
            assert_eq!(message, "operator does not exist: varchar = integer")
        }
        other => panic!("the error is {other:?}"),
    }
}

/// A VALUES column in IN has the type that the typer gave it.
#[test]
fn typer_runs_in_of_values() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_in_of_values.db");
    assert_eq!(
        typed_rows(&conn, "SELECT 1 IN (VALUES (1)), 2 IN (VALUES (1), (3))"),
        ["1|0"]
    );
}

/// The test dialect has no generate_series, so the call fails, and SQLite's
/// generate_series module does not run.
#[test]
fn typer_chooses_a_function_in_from() {
    let (_dialect, _db, conn) = typed_tables_db("typer_chooses_a_function_in_from.db");
    match conn.prepare("SELECT * FROM generate_series(1, 3)").err() {
        Some(LimboError::ParseError(message)) => assert_eq!(
            message,
            "function generate_series(integer, integer) does not exist"
        ),
        other => panic!("the error is {other:?}"),
    }
}

/// A module with the columns of `schema` and the rows of [TestCatalogTable].
#[derive(Debug)]
struct DeclaredColumns(&'static str);

impl VirtualTableModule for DeclaredColumns {
    type Table = TestCatalogTable;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(self.0.to_string())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(TestCatalogTable)
    }
}

/// A typed database with the module `declared`, whose columns `schema` declares.
fn typed_db_with_module(schema: &'static str) -> Arc<Connection> {
    let options = OpenOptions::new(Arc::new(typing::TypingDialect::default())).native_module(
        "declared",
        turso_ext::VTabKind::VirtualTable,
        DeclaredColumns(schema),
    );
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

/// The error names the table and the column. The table does not get an untyped column.
#[test]
fn typer_refuses_a_virtual_table_column_with_a_type_it_does_not_have() {
    let conn = typed_db_with_module("CREATE TABLE x (value INTEGER, other REAL)");
    match conn.execute("CREATE VIRTUAL TABLE v USING declared") {
        Err(LimboError::NotSupported(message)) => assert!(
            message.contains("column \"other\" of virtual table \"v\""),
            "{message}"
        ),
        other => panic!("the error is {other:?}"),
    }
}

/// HIDDEN marks the column, and the typer types the rest of the declared type.
#[test]
fn typer_types_a_hidden_column_of_a_virtual_table() {
    let conn = typed_db_with_module("CREATE TABLE x (value INTEGER, arg INTEGER HIDDEN)");
    conn.execute("CREATE VIRTUAL TABLE v USING declared")
        .unwrap();
    assert_eq!(typed_rows(&conn, "SELECT value, arg FROM v"), ["42|NULL"]);
}

/// A statement and a column definition get the connection's search order.
#[test]
fn typer_gets_the_search_order_of_the_statement() {
    let (dialect, _db, conn) = typed_tables_db("typer_gets_the_search_order.db");
    let main = vec![turso_core::NamespaceRef::root_of(turso_core::MAIN_DB_ID)];
    typed_rows(&conn, "SELECT a FROM t");
    assert_eq!(dialect.search_order(), main);
    // A search path with no namespace that exists finds no name.
    conn.set_search_path(Some(vec!["nosuch".to_string()]));
    typed_rows(&conn, "SELECT 1");
    assert_eq!(dialect.search_order(), Vec::new());
    conn.set_search_path(None);
    conn.execute("CREATE TABLE k (a INTEGER)").unwrap();
    assert_eq!(dialect.search_order(), main);
    conn.set_search_path(Some(vec!["nosuch".to_string()]));
    let _ = conn.execute("CREATE TABLE n (a INTEGER)");
    assert_eq!(dialect.search_order(), Vec::new());
}

/// The engine starts a state for each group, gives it each row that FILTER and DISTINCT
/// keep, and asks for the value once.
#[test]
fn typer_runs_aggregates() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_aggregates.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT count(*), count(b), sum(a), list(b) FROM t",
        &["3|2|6|'x,Y'"],
    );
    for (name, calls) in [
        ("count_star.start", 1),
        ("count_star.step", 3),
        ("count_star.finish", 1),
        // The code gets a NULL argument too, and decides what to do with it.
        ("count.step", 3),
        ("list.step", 3),
        ("sum.finish", 1),
    ] {
        assert_eq!(dialect.calls(name), calls, "{name}");
    }
    // A group with no row has the value of a new state.
    dialect.reset_calls();
    check(
        "SELECT count(*), sum(a), list(b) FROM t WHERE a = 9",
        &["0|NULL|NULL"],
    );
    assert_eq!(
        (dialect.calls("sum.start"), dialect.calls("sum.step")),
        (1, 0)
    );
    // An aggregate's value is an operand of the dialect's code.
    check("SELECT sum(a) % 1, length(list(b)) + 1 FROM t", &["61|4"]);
    check(
        "SELECT sum(a) FILTER (WHERE b = 'X'), count(*) FILTER (WHERE a < 3), \
         sum(a) FILTER (WHERE a = 9) FROM t",
        &["1|2|NULL"],
    );
    check("SELECT a FROM t WHERE a = (SELECT count(*) FROM u)", &["3"]);
    check(
        "SELECT a, (SELECT sum(u.a) FROM u WHERE u.a < t.a + 1) FROM t",
        &["1|1", "2|1", "3|4"],
    );
    // Groups. SQLite's order of stored integers is the dialect's order.
    conn.execute("INSERT INTO t VALUES (1, 'z'), (2, NULL)")
        .unwrap();
    dialect.reset_calls();
    check(
        "SELECT a, count(*), list(b), sum(a + 1) FROM t GROUP BY a",
        &["1|2|'x,z'|4", "2|2|'Y'|6", "3|1|NULL|4"],
    );
    assert_eq!(
        (
            dialect.calls("list.start"),
            dialect.calls("list.step"),
            dialect.calls("list.finish")
        ),
        (3, 5, 3)
    );
    check(
        "SELECT a, sum(a) FROM t GROUP BY a HAVING count(b) = 1 AND sum(a) < 5",
        &["2|4"],
    );
    // DISTINCT in a call, on a type whose equality is SQLite's.
    check(
        "SELECT count(DISTINCT a), sum(DISTINCT a), count(a) FROM t",
        &["3|6|5"],
    );
}

#[test]
fn typer_refuses_aggregate_calls_that_the_engine_cannot_run() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_aggregate_calls.db");
    assert_not_supported(
        &conn,
        "SELECT nocode_agg(a) FROM t",
        "no implementation for aggregate 9131",
    );
    let error = typed_error(&conn, "SELECT a FROM t WHERE sum(a) = 1");
    assert!(error.to_string().contains("misuse of aggregate"), "{error}");
    let error = typed_error(&conn, "CREATE TABLE c (a INTEGER CHECK (sum(a) > 0))");
    assert!(
        matches!(error, LimboError::MisusedAggregate(_)),
        "{error:?}"
    );
}

/// The table `k(a INTEGER, n ABSINT, b TEXT)`. SQLite cannot order `n` (by absolute value)
/// or `b` (reversed, case ignored) as the dialect does.
fn typed_keys_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let (dialect, db, conn) = typed_db(path);
    conn.execute("CREATE TABLE k (a INTEGER, n ABSINT, b TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO k VALUES (1, '-3', 'b'), (2, 2, 'C'), (3, 3, 'B'), (4, NULL, 'a'), \
         (5, '-1', NULL), (6, '-2', 'c')",
    )
    .unwrap();
    dialect.reset_calls();
    (dialect, db, conn)
}

/// SQLite decides only where NULLs go.
#[test]
fn typer_sorts_with_the_comparison_of_the_dialect() {
    let (dialect, _db, conn) = typed_keys_db("typer_sorts_with_the_comparison.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    // Rows with equal keys keep the order of the scan.
    check(
        "SELECT a FROM k ORDER BY n",
        &["4", "5", "2", "6", "1", "3"],
    );
    assert!(dialect.calls("abs_cmp.keys") > 0);
    check(
        "SELECT a FROM k ORDER BY n DESC",
        &["1", "3", "2", "6", "5", "4"],
    );
    check(
        "SELECT a FROM k ORDER BY b",
        &["5", "2", "6", "1", "3", "4"],
    );
    check(
        "SELECT a FROM k ORDER BY b NULLS LAST",
        &["2", "6", "1", "3", "4", "5"],
    );
    check(
        "SELECT a FROM k ORDER BY b DESC NULLS FIRST",
        &["5", "4", "1", "3", "2", "6"],
    );
    check(
        "SELECT a FROM k ORDER BY b, n",
        &["5", "2", "6", "1", "3", "4"],
    );
    check(
        "SELECT a FROM k ORDER BY n, b, a DESC",
        &["4", "5", "6", "2", "3", "1"],
    );
    // SQLite's order for an integer key together with a dialect key.
    check(
        "SELECT a FROM k ORDER BY n DESC, a DESC",
        &["3", "1", "6", "2", "5", "4"],
    );
    // A LIMIT sorts in an index of the first rows, and not in a sorter.
    check("SELECT a FROM k ORDER BY n LIMIT 3", &["4", "5", "2"]);
    check(
        "SELECT a FROM k ORDER BY n DESC LIMIT 2 OFFSET 1",
        &["3", "2"],
    );
    check("SELECT a FROM k ORDER BY b LIMIT 4", &["5", "2", "6", "1"]);
    // An expression, the number of a result column, and an alias.
    check(
        "SELECT a FROM k ORDER BY b || 'z'",
        &["5", "2", "6", "1", "3", "4"],
    );
    check(
        "SELECT a, b AS x FROM k WHERE a < 4 ORDER BY 2",
        &["2|'C'", "1|'b'", "3|'B'"],
    );
    check(
        "SELECT a, b AS x FROM k WHERE a < 4 ORDER BY x DESC",
        &["1|'b'", "3|'B'", "2|'C'"],
    );
    // The key's collation reaches the comparison: with `exact`, case counts.
    check(
        "SELECT b FROM k ORDER BY b COLLATE exact NULLS LAST",
        &["'c'", "'b'", "'a'", "'C'", "'B'", "NULL"],
    );
    // A key of a subquery.
    check(
        "SELECT a FROM (SELECT a, b FROM k ORDER BY b LIMIT 3) AS s",
        &["5", "2", "6"],
    );
    check(
        "SELECT a, (SELECT b FROM k AS i WHERE i.a < k.a ORDER BY b LIMIT 1) FROM k",
        &["1|NULL", "2|'b'", "3|'C'", "4|'C'", "5|'C'", "6|NULL"],
    );
}

/// A group has the values of its first row in scan order.
#[test]
fn typer_groups_and_deduplicates_with_the_comparison_of_the_dialect() {
    let (dialect, _db, conn) = typed_keys_db("typer_groups_and_deduplicates.db");
    let check = |sql: &str, rows: &[&str]| {
        dialect.reset_calls();
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
        let calls = dialect.calls("abs_cmp.keys") + dialect.calls("text_cmp.keys");
        assert!(calls > 0, "{sql} does not call the dialect's comparison");
    };
    check(
        "SELECT n, count(*), sum(a) FROM k GROUP BY n",
        &["NULL|1|4", "-1|1|5", "2|2|8", "-3|2|4"],
    );
    check(
        "SELECT b, count(*) FROM k GROUP BY b",
        &["NULL|1", "'C'|2", "'b'|2", "'a'|1"],
    );
    check(
        "SELECT count(*) FROM k GROUP BY b || 'z' HAVING count(*) < 2",
        &["1", "1"],
    );
    check(
        "SELECT n, b, count(*) FROM k WHERE a < 4 GROUP BY n, b",
        &["2|'C'|1", "-3|'b'|2"],
    );
    check(
        "SELECT n, count(*) FROM k GROUP BY n ORDER BY n DESC",
        &["-3|2", "2|2", "-1|1", "NULL|1"],
    );
    check(
        "SELECT b, sum(a) FROM k GROUP BY b ORDER BY sum(a) DESC, b",
        &["'C'|8", "NULL|5", "'b'|4", "'a'|4"],
    );
    check(
        "SELECT a FROM k GROUP BY a ORDER BY list(b) LIMIT 2",
        &["5", "2"],
    );
    check("SELECT DISTINCT n FROM k", &["-3", "2", "NULL", "-1"]);
    check("SELECT DISTINCT b FROM k", &["'b'", "'C'", "'a'", "NULL"]);
    check(
        "SELECT DISTINCT b || 'z' FROM k WHERE a < 4",
        &["'bz'", "'Cz'"],
    );
    check(
        "SELECT DISTINCT n, b FROM k WHERE a < 4",
        &["-3|'b'", "2|'C'"],
    );
    check(
        "SELECT DISTINCT b FROM k ORDER BY b LIMIT 2",
        &["NULL", "'C'"],
    );
    // With the collation of the key, the case of a letter counts.
    check(
        "SELECT DISTINCT b COLLATE exact FROM k WHERE a < 4",
        &["'b'", "'C'", "'B'"],
    );
    // A DISTINCT aggregate gets its values in the type's order, and the first of equal values.
    check(
        "SELECT count(DISTINCT n), count(DISTINCT b), list(DISTINCT b) FROM k",
        &["3|3|'C,b,a'"],
    );
    // Two NULL keys are one key.
    conn.execute("INSERT INTO k VALUES (8, NULL, NULL)")
        .unwrap();
    assert_eq!(
        typed_rows(&conn, "SELECT DISTINCT n FROM k WHERE 3 < a"),
        ["NULL", "-1", "-2"]
    );
    assert_eq!(
        typed_rows(&conn, "SELECT b, count(*) FROM k WHERE 3 < a GROUP BY b"),
        ["NULL|2", "'c'|1", "'a'|1"]
    );
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT count(DISTINCT n), list(DISTINCT b) FROM k WHERE 3 < a"
        ),
        ["2|'c,a'"]
    );
    conn.execute("DELETE FROM k WHERE a = 8").unwrap();
    // Keys in one group are not duplicates of keys in another group.
    conn.execute("CREATE TABLE g (id INTEGER, n ABSINT)")
        .unwrap();
    conn.execute("INSERT INTO g VALUES (1, 5), (2, '-5'), (1, '-5'), (2, 6)")
        .unwrap();
    check(
        "SELECT id, count(DISTINCT n) FROM g GROUP BY id",
        &["1|1", "2|2"],
    );
    // A subquery that runs for each row starts with no key.
    check(
        "SELECT a, (SELECT count(*) FROM (SELECT DISTINCT b FROM k AS i WHERE i.a < k.a) AS s) FROM k WHERE a < 4",
        &["1|0", "2|1", "3|2"],
    );
}

/// UNION ALL compares no rows, so a column can have a type with no equality.
#[test]
fn typer_runs_union_all() {
    let (dialect, _db, conn) = typed_keys_db("typer_runs_union_all.db");
    let check = |sql: &str, rows: &[&str]| {
        dialect.reset_calls();
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    };
    check(
        "SELECT a FROM k WHERE a < 3 UNION ALL SELECT a FROM k WHERE a < 2",
        &["1", "2", "1"],
    );
    check(
        "SELECT b FROM k WHERE a < 3 UNION ALL SELECT 'x' UNION ALL SELECT NULL",
        &["'b'", "'C'", "'x'", "NULL"],
    );
    // The typer converts the untyped constant and the integer arm to the other arm's type.
    check(
        "SELECT n FROM k WHERE a = 1 UNION ALL SELECT '-7' UNION ALL SELECT a FROM k WHERE a = 2",
        &["-3", "-7", "2"],
    );
    check("SELECT 1 UNION ALL VALUES (2), (3)", &["1", "2", "3"]);
    // A type with no equality and no order.
    check(
        "SELECT pair_first(p) FROM (SELECT pair(a, a) AS p FROM k WHERE a < 3 UNION ALL SELECT pair(7, 8)) AS s",
        &["1", "2", "7"],
    );
    assert_eq!(dialect.calls("abs_cmp.keys"), 0);
    assert_eq!(dialect.calls("text_cmp.keys"), 0);
    // LIMIT and OFFSET count the rows of all arms.
    check(
        "SELECT a FROM k WHERE a < 3 UNION ALL SELECT a FROM k WHERE 4 < a LIMIT 2 OFFSET 1",
        &["2", "5"],
    );
    // ORDER BY: ABSINT by absolute value, TEXT reversed and case ignored. Equal keys keep the
    // order of the arms.
    check(
        "SELECT n, a FROM k WHERE a < 3 UNION ALL SELECT n, a FROM k WHERE 4 < a ORDER BY n",
        &["-1|5", "2|2", "-2|6", "-3|1"],
    );
    assert!(dialect.calls("abs_cmp.keys") > 0);
    check(
        "SELECT b FROM k WHERE a < 3 UNION ALL SELECT b FROM k WHERE 4 < a ORDER BY b DESC NULLS LAST",
        &["'b'", "'C'", "'c'", "NULL"],
    );
    assert!(dialect.calls("text_cmp.keys") > 0);
    check(
        "SELECT n, a FROM k WHERE a < 3 UNION ALL SELECT n, a FROM k WHERE 4 < a ORDER BY 1 DESC, 2 DESC LIMIT 3",
        &["-3|1", "-2|6", "2|2"],
    );
    // A sort key of a type with no order gets the dialect's error.
    let error = typed_error(
        &conn,
        "SELECT pair(a, a) FROM k UNION ALL SELECT pair(1, 2) ORDER BY 1",
    );
    assert!(
        error
            .to_string()
            .contains("could not identify an ordering operator for type pair"),
        "{error}"
    );
}

/// `3` and `-3` are one ABSINT value, `b` and `B` are one text, and two NULLs are one value.
/// Both journal modes are tested, because the rows go in temporary indexes.
#[test]
fn typer_removes_duplicates_of_set_operations_with_the_comparison_of_the_dialect() {
    for mvcc in [false, true] {
        let (dialect, _db, conn) = typed_db(&format!("typer_removes_duplicates_{mvcc}.db"));
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        conn.execute("CREATE TABLE k (a INTEGER, n ABSINT, b TEXT)")
            .unwrap();
        conn.execute(
            "INSERT INTO k VALUES (1, '-3', 'b'), (2, 2, 'C'), (3, 3, 'B'), (4, NULL, 'a'), \
             (5, '-1', NULL), (6, '-2', 'c')",
        )
        .unwrap();
        let check = |sql: &str, rows: &[&str]| {
            dialect.reset_calls();
            assert_eq!(typed_rows(&conn, sql), rows, "mvcc {mvcc}: {sql}");
            let calls = dialect.calls("abs_cmp.keys") + dialect.calls("text_cmp.keys");
            assert!(calls > 0, "{sql} does not call the dialect's comparison");
        };
        // Rows come out in the dialect's order, and the first of equal rows is kept.
        check(
            "SELECT n FROM k WHERE a < 4 UNION SELECT n FROM k WHERE 3 < a",
            &["NULL", "-1", "2", "-3"],
        );
        check(
            "SELECT b FROM k WHERE a < 3 UNION SELECT b FROM k WHERE 2 < a",
            &["NULL", "'C'", "'b'", "'a'"],
        );
        check(
            "SELECT n, b FROM k WHERE a < 4 UNION SELECT n, b FROM k",
            &["NULL|'a'", "-1|NULL", "2|'C'", "-3|'b'"],
        );
        check(
            "SELECT n FROM k WHERE a < 3 INTERSECT SELECT n FROM k WHERE 2 < a",
            &["2", "-3"],
        );
        check(
            "SELECT n FROM k EXCEPT SELECT n FROM k WHERE a = 3 OR a = 5",
            &["NULL", "2"],
        );
        check(
            "SELECT b FROM k EXCEPT SELECT 'A' EXCEPT SELECT NULL",
            &["'C'", "'b'"],
        );
        // Each operator works on the rows of the operators before it.
        check(
            "SELECT n FROM k WHERE a < 3 UNION ALL SELECT n FROM k WHERE a = 3 UNION SELECT '1'",
            &["1", "2", "-3"],
        );
        check(
            "SELECT n FROM k WHERE a < 3 UNION SELECT n FROM k WHERE a = 6 UNION ALL SELECT n FROM k WHERE a = 3",
            &["2", "-3", "3"],
        );
        check(
            "SELECT n FROM k INTERSECT SELECT n FROM k WHERE a < 4 EXCEPT SELECT '2'",
            &["-3"],
        );
        // ORDER BY, LIMIT and OFFSET work on the rows that are left.
        check(
            "SELECT n FROM k UNION SELECT n FROM k ORDER BY n DESC LIMIT 2 OFFSET 1",
            &["2", "-1"],
        );
        check(
            "SELECT b FROM k UNION SELECT b FROM k ORDER BY 1 NULLS LAST",
            &["'C'", "'b'", "'a'", "NULL"],
        );
        check(
            "SELECT n FROM k UNION SELECT n FROM k LIMIT 2 OFFSET 1",
            &["-1", "2"],
        );
        // A set operation in a subquery and in a CTE.
        check(
            "SELECT count(*) FROM (SELECT n FROM k UNION SELECT n FROM k) AS s",
            &["4"],
        );
        check(
            "WITH c AS (SELECT b FROM k INTERSECT SELECT b FROM k WHERE a < 4) SELECT count(*) FROM c",
            &["2"],
        );
        check(
            "SELECT a FROM k WHERE EXISTS (SELECT n FROM k AS i WHERE i.a = k.a EXCEPT SELECT '3') ORDER BY a",
            &["2", "4", "5", "6"],
        );
        // SQLite's integer order needs no call.
        dialect.reset_calls();
        assert_eq!(
            typed_rows(
                &conn,
                "SELECT a FROM k WHERE a < 3 UNION SELECT a FROM k WHERE a < 4"
            ),
            ["1", "2", "3"],
            "mvcc {mvcc}"
        );
        assert_eq!(dialect.calls("int_cmp.keys"), 0);
        // The typer converts the integer arm to ABSINT, so its `-3` is a duplicate of `3`.
        conn.execute("CREATE TABLE m (i INTEGER)").unwrap();
        conn.execute("INSERT INTO m VALUES ('-3'), ('-1'), (7)")
            .unwrap();
        check(
            "SELECT n FROM k WHERE a = 3 UNION SELECT i FROM m",
            &["-1", "3", "7"],
        );
        // The first operator removes integer duplicates, but the second makes the column ABSINT,
        // and the engine would then remove duplicates as ABSINT values.
        assert_not_supported(
            &conn,
            "SELECT i FROM m UNION SELECT i FROM m UNION ALL SELECT n FROM k",
            "a set operation that removes duplicates before a later set operation changes the type",
        );
        assert_eq!(
            typed_rows(
                &conn,
                "SELECT a FROM k WHERE a < 3 UNION ALL SELECT a FROM k WHERE a < 2 UNION SELECT n FROM k WHERE a = 6"
            ),
            ["1", "2"],
            "mvcc {mvcc}"
        );
        // A type with no equality gets the dialect's error.
        let error = typed_error(&conn, "SELECT pair(a, a) FROM k UNION SELECT pair(1, 2)");
        assert!(
            error
                .to_string()
                .contains("could not identify an equality operator for type pair"),
            "{error}"
        );
    }
}

/// UNION ALL compares no rows. UNION finds rows that it gave before with the type's
/// comparison, so `b` and `B` are one text. Both journal modes are tested.
#[test]
fn typer_runs_recursive_ctes() {
    for mvcc in [false, true] {
        let (dialect, _db, conn) = typed_db(&format!("typer_runs_recursive_ctes_{mvcc}.db"));
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        conn.execute("CREATE TABLE e (a INTEGER, b TEXT, c TEXT, n ABSINT)")
            .unwrap();
        conn.execute(
            "INSERT INTO e VALUES (1, 'a', 'B', 1), (2, 'b', 'c', '-1'), (3, 'C', 'a', 2), (4, 'c', 'D', NULL)",
        )
        .unwrap();
        let check = |sql: &str, rows: &[&str]| {
            dialect.reset_calls();
            assert_eq!(typed_rows(&conn, sql), rows, "mvcc {mvcc}: {sql}");
        };
        check(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT n FROM r",
            &["1", "2", "3", "4"],
        );
        // The first query is a VALUES list, and a set operation.
        check(
            "WITH RECURSIVE r(n) AS (VALUES (1), (10) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            &["1", "10", "2", "3"],
        );
        check(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            &["1", "2", "3"],
        );
        // A constant with no type is a text for the recursive query.
        check(
            "WITH RECURSIVE r(s) AS (SELECT 'x' UNION ALL SELECT s || 'y' FROM r WHERE length(s) < 3) SELECT s FROM r",
            &["'x'", "'xy'", "'xyy'"],
        );
        assert_eq!(dialect.calls("text_cmp.keys"), 0);
        // The edges a -> B, b -> c, C -> a and c -> D make a cycle when the
        // case of a letter does not count. UNION ends it: `B` is the row `b`.
        check(
            "WITH RECURSIVE r(x) AS (SELECT 'b' UNION SELECT e.c FROM e, r WHERE e.b = r.x) SELECT x FROM r",
            &["'b'", "'c'", "'a'", "'D'"],
        );
        assert!(dialect.calls("text_cmp.keys") > 0);
        // Two NULLs are one row.
        check(
            "WITH RECURSIVE r(x) AS (SELECT b FROM e WHERE a = 5 UNION SELECT NULL FROM e, r) SELECT x FROM r",
            &[],
        );
        check(
            "WITH RECURSIVE r(x, i) AS (SELECT NULL, 1 UNION SELECT NULL, 1 FROM e, r) SELECT x, i FROM r",
            &["NULL|1"],
        );
        // LIMIT of the query that reads the CTE ends the recursion.
        check(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT n FROM r LIMIT 3",
            &["1", "2", "3"],
        );
        // A recursive CTE in a subquery and in a join.
        check(
            "SELECT a FROM e WHERE a IN (WITH RECURSIVE r(n) AS (SELECT 2 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r) ORDER BY a",
            &["2", "3"],
        );
        // A recursive UNION needs a hash function, and ABSINT has none.
        let error = typed_error(
            &conn,
            "WITH RECURSIVE r(n) AS (SELECT n FROM e UNION SELECT r.n FROM r) SELECT n FROM r",
        );
        assert!(
            error
                .to_string()
                .contains("could not implement recursive UNION"),
            "{error}"
        );
        check(
            "WITH RECURSIVE r(n, i) AS (SELECT n, 1 FROM e WHERE a = 2 UNION ALL SELECT n, i + 1 FROM r WHERE i < 2) SELECT n, i FROM r",
            &["-1|1", "-1|2"],
        );
        check(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + (SELECT count(*) FROM e WHERE a < 2) FROM r WHERE n < 3) SELECT n FROM r",
            &["1", "2", "3"],
        );
        assert_not_supported(
            &conn,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 ORDER BY 1) SELECT n FROM r",
            "ORDER BY in a recursive query is not implemented",
        );
    }
}

/// Without RECURSIVE, a WITH query sees only earlier queries. Its own name and later
/// names mean tables, or queries of an outer WITH.
#[test]
fn plain_with_query_sees_only_the_queries_before_it() {
    let (_dialect, _db, conn) = typed_db("plain_with_query_sees_only_the_queries_before_it.db");
    conn.execute("CREATE TABLE x (n INTEGER)").unwrap();
    conn.execute("INSERT INTO x VALUES (10), (20)").unwrap();
    conn.execute("CREATE TABLE b (v INTEGER)").unwrap();
    conn.execute("INSERT INTO b VALUES (7)").unwrap();
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    // The query reads the table with its own name.
    check(
        "WITH x AS (SELECT n + 1 AS n FROM x) SELECT n FROM x",
        &["11", "21"],
    );
    // `a` reads the table `b`. The outer SELECT reads the query `b`.
    check(
        "WITH a AS (SELECT v FROM b), b AS (SELECT 1 AS v) SELECT a.v, b.v FROM a, b",
        &["7|1"],
    );
    // No table has the name.
    for sql in [
        "WITH y(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM y WHERE n < 3) SELECT n FROM y",
        "WITH a AS (SELECT v FROM c), c AS (SELECT 1 AS v) SELECT v FROM a",
    ] {
        let error = conn.prepare(sql).err().map(|error| error.to_string());
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains("no such table")),
            "{sql}: {error:?}"
        );
    }
    // With RECURSIVE each query sees all queries.
    check(
        "WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 3) SELECT n FROM x",
        &["1", "2", "3"],
    );
    check(
        "WITH RECURSIVE a AS (SELECT v FROM b), b AS (SELECT 1 AS v) SELECT v FROM a",
        &["1"],
    );
    // A later name is an outer WITH query before it is a table.
    check(
        "WITH b AS (SELECT 5 AS v) SELECT av, bv FROM (WITH a AS (SELECT v FROM b), b AS (SELECT 6 AS v) SELECT a.v AS av, b.v AS bv FROM a, b) s",
        &["5|6"],
    );
    // The inner `x` reads the outer `x`.
    check(
        "WITH x AS (SELECT 1 AS n) SELECT n FROM (WITH x AS (SELECT n + 1 AS n FROM x) SELECT n FROM x) s",
        &["2"],
    );
}

/// The engine compiles a parenthesized join as a subquery. Its result has a hidden column for the
/// row id of each table, which `*` does not expand to.
#[test]
fn typer_completes_the_result_list_of_a_parenthesized_join() {
    let (_dialect, _db, conn) =
        typed_db("typer_completes_the_result_list_of_a_parenthesized_join.db");
    for sql in [
        "CREATE TABLE a (x INTEGER)",
        "CREATE TABLE b (y INTEGER, s TEXT)",
        "CREATE TABLE c (z INTEGER, x INTEGER)",
        "INSERT INTO a VALUES (1), (5)",
        "INSERT INTO b VALUES (2, 'two'), (4, 'four')",
        "INSERT INTO c VALUES (3, 1)",
    ] {
        conn.execute(sql).unwrap();
    }
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT * FROM a JOIN (b JOIN c ON b.y < c.z) ON a.x < b.y",
        &["1|2|'two'|3|1"],
    );
    check(
        "SELECT a.x, b.s, c.z FROM a LEFT JOIN (b JOIN c ON b.y < c.z) ON a.x < b.y",
        &["1|'two'|3", "5|NULL|NULL"],
    );
    // The column that USING merges is one column of the join.
    check(
        "SELECT * FROM b JOIN (a JOIN c USING (x)) ON b.y < c.z",
        &["2|'two'|1|3"],
    );
    check(
        "SELECT b.rowid, b.y FROM a JOIN (b JOIN c ON c.z < b.y) ON a.x < b.y",
        &["2|4"],
    );
    // FIXME(pg-typer-hooks): a FULL JOIN USING column needs a typed COALESCE, so `*` refuses it.
    for sql in [
        "SELECT * FROM a FULL JOIN c USING (x)",
        "SELECT b.y FROM b JOIN (a FULL JOIN c USING (x)) ON true",
    ] {
        let error = typed_error(&conn, sql);
        assert!(
            matches!(error, LimboError::NotSupported(_)),
            "{sql}: {error}"
        );
    }
}

/// A GROUP BY or ORDER BY alias of a column with a subquery copies the value, and the
/// copy's subquery gets a new id. The typer must read the copy's column types by that id.
#[test]
fn typer_types_a_copy_of_an_alias_with_a_subquery() {
    let (_dialect, _db, conn) = typed_table_db("typer_types_a_copy_of_an_alias_with_a_subquery.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    // The alias, the number of the column and the same expression.
    for key in ["k", "1", "(SELECT 7)"] {
        check(
            &format!("SELECT (SELECT 7) AS k, count(*) FROM t GROUP BY {key}"),
            &["7|3"],
        );
    }
    check(
        "SELECT (SELECT u.a FROM t u WHERE u.a = t.a) AS k, count(*) FROM t GROUP BY k",
        &["1|1", "2|1", "3|1"],
    );
    check(
        "SELECT a, (SELECT u.a FROM t u WHERE u.a + t.a = 4) AS k FROM t ORDER BY k",
        &["3|1", "2|2", "1|3"],
    );
}

/// A compound ORDER BY term can be limited to a column number or a column name of the
/// first SELECT.
#[test]
fn compound_order_by_names_a_column_of_the_first_select() {
    let (_dialect, _db, conn) =
        typed_table_db("compound_order_by_names_a_column_of_the_first_select.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT a AS x FROM t UNION ALL SELECT 0 AS y ORDER BY x",
        &["0", "1", "2", "3"],
    );
    check(
        "SELECT a AS x FROM t UNION ALL SELECT 0 AS y ORDER BY 1 DESC",
        &["3", "2", "1", "0"],
    );
    for (sql, error) in [
        // A column name of the second SELECT.
        (
            "SELECT a AS x FROM t UNION ALL SELECT 0 AS y ORDER BY y",
            "column \"y\" does not exist",
        ),
        // A table column name that the result column does not have.
        (
            "SELECT a AS x FROM t UNION ALL SELECT 0 ORDER BY a",
            "column \"a\" does not exist",
        ),
        (
            "SELECT a AS x, a AS x FROM t UNION ALL SELECT 0, 0 ORDER BY x",
            "ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT a AS x FROM t UNION ALL SELECT 0 ORDER BY x + 1",
            "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
        ),
        (
            "SELECT b AS x FROM t UNION ALL SELECT 'q' ORDER BY x COLLATE nocase",
            "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
        ),
    ] {
        let found = typed_error(&conn, sql).to_string();
        assert!(found.contains(error), "{sql}: {found}");
    }
}

/// ORDER BY in an aggregate call feeds the rows in the dialect's order.
#[test]
fn typer_runs_ordered_aggregates() {
    let (_dialect, _db, conn) = typed_keys_db("typer_runs_ordered_aggregates.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT list(b ORDER BY b), list(b ORDER BY b DESC), list(b ORDER BY n), list(b ORDER BY a DESC) FROM k",
        &["'C,c,b,B,a'|'a,b,B,C,c'|'a,C,c,b,B'|'c,a,B,C,b'"],
    );
    check(
        "SELECT list(b ORDER BY n DESC NULLS LAST, a DESC) FROM k",
        &["'B,b,c,C,a'"],
    );
    // DISTINCT keeps the first of the equal values.
    check(
        "SELECT list(DISTINCT b ORDER BY b), list(DISTINCT b ORDER BY b DESC) FROM k",
        &["'C,b,a'|'a,b,C'"],
    );
    conn.execute("CREATE TABLE g (id INTEGER, b TEXT)").unwrap();
    conn.execute("INSERT INTO g VALUES (1, 'a'), (2, 'C'), (1, 'B'), (2, NULL), (2, 'd')")
        .unwrap();
    check(
        "SELECT id, list(b ORDER BY b), count(*) FROM g GROUP BY id",
        &["1|'B,a'|2", "2|'d,C'|3"],
    );
    check(
        "SELECT list(b ORDER BY b) FILTER (WHERE a < 4), list(b ORDER BY a) FROM k WHERE a < 5",
        &["'C,b,B'|'b,C,B,a'"],
    );
    check("SELECT list(b ORDER BY b) FROM k WHERE a = 9", &["NULL"]);
}

/// A WITHIN GROUP call gets the group's rows in key order, and then its direct arguments, also for
/// a group with no rows.
#[test]
fn typer_runs_ordered_set_aggregates() {
    let (dialect, _db, conn) = typed_keys_db("typer_runs_ordered_set_aggregates.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check(
        "SELECT joined('-') WITHIN GROUP (ORDER BY b), joined('+') WITHIN GROUP (ORDER BY b DESC), \
         list(b ORDER BY a), count(*) FROM k",
        &["'-:C-c-b-B-a'|'+:a+b+B+C+c'|'b,C,B,a,c'|6"],
    );
    assert_eq!(dialect.calls("joined.start"), 2);
    assert_eq!(dialect.calls("joined.step"), 2 * 6);
    // A group with no rows gets its direct argument too.
    check(
        "SELECT joined('-') WITHIN GROUP (ORDER BY b) FROM k WHERE a = 9",
        &["'-:'"],
    );
    check(
        "SELECT joined('-') WITHIN GROUP (ORDER BY b) FILTER (WHERE a < 4) FROM k",
        &["'-:C-b-B'"],
    );
    conn.execute("CREATE TABLE g (id INTEGER, b TEXT)").unwrap();
    conn.execute("INSERT INTO g VALUES (1, 'a'), (2, 'C'), (1, 'B'), (2, NULL), (2, 'd')")
        .unwrap();
    check(
        "SELECT id, joined('/') WITHIN GROUP (ORDER BY b), list(b ORDER BY b DESC) FROM g GROUP BY id",
        &["1|'/:B/a'|'a,B'", "2|'/:d/C'|'C,d'"],
    );
    // A direct argument can read a GROUP BY value, and no other column.
    check(
        "SELECT joined(b) WITHIN GROUP (ORDER BY b) FROM g WHERE b IS NOT NULL GROUP BY b",
        &["'d:d'", "'C:C'", "'B:B'", "'a:a'"],
    );
    assert_not_supported(
        &conn,
        "SELECT joined(b) WITHIN GROUP (ORDER BY b) FROM k",
        "a direct argument of an ordered-set aggregate that reads a column outside GROUP BY",
    );
}

#[test]
fn typer_passes_the_errors_of_the_comparison_on() {
    let (_dialect, _db, conn) = typed_keys_db("typer_passes_the_errors_of_the_comparison_on.db");
    conn.execute("INSERT INTO k VALUES (7, 9, '!')").unwrap();
    for sql in [
        "SELECT a FROM k ORDER BY b",
        "SELECT a FROM k ORDER BY b LIMIT 2",
        "SELECT b FROM k GROUP BY b",
        "SELECT DISTINCT b FROM k",
        "SELECT count(DISTINCT b) FROM k",
        "SELECT list(b ORDER BY b) FROM k",
    ] {
        let error = typed_error(&conn, sql);
        assert!(dialect_code(&error) == Some("22000"), "{sql}: {error:?}");
    }
    // The key is compared with no other key.
    assert_eq!(
        typed_rows(&conn, "SELECT b FROM k WHERE a = 7 ORDER BY b"),
        ["'!'"]
    );
    assert_eq!(typed_rows(&conn, "SELECT count(*) FROM k"), ["7"]);
}

/// A sort that spills to disk merges its chunks with the dialect's comparison too, and a
/// comparison error in the merge ends the statement.
#[test]
fn typer_merges_sorted_chunks_with_the_comparison_of_the_dialect() {
    let (dialect, _db, conn) = typed_keys_db("typer_merges_sorted_chunks.db");
    conn.execute("CREATE TABLE big (a INTEGER, n ABSINT, b TEXT)")
        .unwrap();
    const ROWS: i64 = 600;
    let filler = "x".repeat(1000);
    for first in (0..ROWS).step_by(100) {
        // Each `n` from 0 to 599 once, half of them negative, not sorted.
        let rows: Vec<String> = (first..first + 100)
            .map(|a| {
                let n = (a * 7) % ROWS;
                let sign = if a % 2 == 0 { "-" } else { "" };
                format!("({a}, '{sign}{n}', '{filler}{n:04}')")
            })
            .collect();
        conn.execute(format!("INSERT INTO big VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute("PRAGMA cache_size = -100").unwrap();
    let values = |sql: &str| -> Vec<i64> {
        typed_rows(&conn, sql)
            .iter()
            .map(|row| row.parse::<i64>().unwrap().abs())
            .collect()
    };
    dialect.reset_calls();
    // `b` is in the record of the sorter, and makes it large.
    let sorted: Vec<i64> = (0..ROWS).collect();
    assert_eq!(
        values("SELECT n FROM (SELECT n, b FROM big ORDER BY n) AS s WHERE length(b) = 1004"),
        sorted
    );
    assert!(dialect.calls("abs_cmp.keys") > 0);
    let reversed: Vec<i64> = (0..ROWS).rev().collect();
    assert_eq!(values("SELECT n FROM big ORDER BY b"), reversed);
    assert_eq!(values("SELECT n FROM big ORDER BY n DESC, b"), reversed);
    // The last row is alone or nearly alone in its chunk, so the merge compares it.
    conn.execute("INSERT INTO big VALUES (600, 600, '!')")
        .unwrap();
    let error = typed_error(&conn, "SELECT n FROM big ORDER BY b");
    assert!(dialect_code(&error) == Some("22000"), "{error:?}");
}

/// A type with no order and no equality gets the dialect's error.
#[test]
fn typer_refuses_keys_of_a_type_with_no_order() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_keys_with_no_order.db");
    for (sql, error) in [
        (
            "SELECT a FROM t ORDER BY pair(a, a)",
            "could not identify an ordering operator for type pair",
        ),
        (
            "SELECT DISTINCT pair(a, a) FROM t",
            "could not identify an equality operator for type pair",
        ),
        (
            "SELECT count(*) FROM t GROUP BY pair(a, a)",
            "could not identify an equality operator for type pair",
        ),
    ] {
        let actual = conn.prepare(sql).err().map(|error| error.to_string());
        assert!(
            actual
                .as_deref()
                .is_some_and(|actual| actual.contains(error)),
            "{sql}: {actual:?}"
        );
    }
}

/// Such a key works when SQLite's comparison is its type's order, and then the dialect's
/// comparison code does not run.
#[test]
fn typer_runs_keys_of_expressions_with_the_engine_order_of_their_type() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_keys_of_expressions.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    conn.execute("INSERT INTO t VALUES (2, 'z'), (1, NULL)")
        .unwrap();
    dialect.reset_calls();
    check("SELECT DISTINCT a + 1 FROM t", &["2", "3", "4"]);
    check(
        "SELECT a + 1, count(*) FROM t GROUP BY a + 1",
        &["2|2", "3|2", "4|1"],
    );
    check(
        "SELECT a, b FROM t ORDER BY a % 2 DESC, a + 1",
        &["3|NULL", "2|'Y'", "2|'z'", "1|'x'", "1|NULL"],
    );
    check(
        "SELECT a FROM t GROUP BY a ORDER BY count(*), a DESC",
        &["3", "2", "1"],
    );
    check("SELECT a FROM t ORDER BY a DESC LIMIT 2", &["3", "2"]);
    for name in ["int_cmp", "int_cmp.keys", "int_eq", "int_lt"] {
        assert_eq!(dialect.calls(name), 0, "{name}");
    }
}

/// SQLite's own column type rules, such as arrays only in STRICT tables, do not apply.
#[test]
fn typer_decides_the_types_of_columns() {
    let (_dialect, _db, conn) = typed_tables_db("typer_decides_the_types_of_columns.db");
    conn.execute("CREATE TABLE k (a INTARRAY, p PAIR)").unwrap();
    conn.execute("INSERT INTO k VALUES (arr(1, 2), pair(3, 4))")
        .unwrap();
    assert_eq!(
        typed_rows(&conn, "SELECT CAST(a AS TEXT), CAST(p AS TEXT) FROM k"),
        typed_rows(
            &conn,
            "SELECT CAST(arr(1, 2) AS TEXT), CAST(pair(3, 4) AS TEXT)"
        )
    );
    for sql in [
        "CREATE TABLE n (a nosuch)",
        "ALTER TABLE k ADD COLUMN z nosuch",
        "ALTER TABLE k ALTER COLUMN p TO p nosuch",
    ] {
        let error = typed_error(&conn, sql).to_string();
        assert!(
            error.contains("type \"nosuch\" does not exist"),
            "{sql}: {error}"
        );
    }
}

/// STRICT tables are a SQLite feature. Typed dialects cannot have STRICT tables.
/// A table from CREATE TABLE AS is not STRICT either.
#[test]
fn typer_refuses_a_strict_table() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_a_strict_table.db");
    for sql in [
        "CREATE TABLE s (a INTEGER) STRICT",
        "CREATE TABLE s (a INTEGER PRIMARY KEY, b TEXT) STRICT",
        "CREATE TABLE s (a nosuch) STRICT",
    ] {
        assert_not_supported(&conn, sql, "a STRICT table with typed columns");
    }
    let sql = "CREATE TABLE s STRICT AS SELECT a FROM t";
    let error = typed_error(&conn, sql);
    assert!(matches!(error, LimboError::LexerError(_)), "{sql}: {error}");
    conn.execute("CREATE TABLE c AS SELECT a, b FROM t")
        .unwrap();
    conn.execute("INSERT INTO c VALUES (4, 'w')").unwrap();
    assert_eq!(
        typed_rows(&conn, "SELECT a, b FROM c WHERE a = 4"),
        ["4|'w'"]
    );
}

/// UNIQUE and PRIMARY KEY find the keys that the dialect calls equal, such as `'b'` and
/// `'B'`, or `3` and `-3` as ABSINT. SQLite's comparison calls them different.
#[test]
fn typer_keeps_index_keys_in_the_order_of_the_dialect() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = "typer_keeps_index_keys.db";
    let constraint = |conn: &Arc<Connection>, sql: &str| {
        let error = typed_error(conn, sql);
        assert!(matches!(error, LimboError::Constraint(_)), "{sql}: {error}");
    };
    {
        let dialect = Arc::new(typing::TypingDialect::default());
        let db = open_db(&io, path, dialect.clone()).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE k (a INTEGER, n ABSINT UNIQUE, b TEXT PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE INDEX k_bn ON k (b DESC, n)").unwrap();
        conn.execute(
            "INSERT INTO k VALUES (1, '-3', 'b'), (2, 2, 'C'), (3, NULL, 'a'), (4, NULL, 'x')",
        )
        .unwrap();
        dialect.reset_calls();
        constraint(&conn, "INSERT INTO k VALUES (9, 3, 'z')");
        assert!(dialect.calls("abs_cmp.keys") > 0);
        dialect.reset_calls();
        constraint(&conn, "INSERT INTO k VALUES (9, 7, 'B')");
        assert!(dialect.calls("text_cmp.keys") > 0);
        // A row can get a key that is equal to its own key.
        conn.execute("UPDATE k SET n = '-2', b = 'c' WHERE a = 2")
            .unwrap();
        constraint(&conn, "UPDATE k SET b = 'C' WHERE a = 1");
        constraint(&conn, "UPDATE k SET n = '-2' WHERE a = 1");
        // The key of a deleted row is free.
        conn.execute("DELETE FROM k WHERE a = 1").unwrap();
        conn.execute("INSERT INTO k VALUES (5, 3, 'B')").unwrap();
        // A conflict clause replaces or updates the row whose key the dialect calls equal.
        conn.execute("INSERT OR REPLACE INTO k VALUES (6, '-3', 'q')")
            .unwrap();
        conn.execute("INSERT INTO k VALUES (7, 7, 'Q') ON CONFLICT (b) DO UPDATE SET a = 60")
            .unwrap();
        conn.execute("INSERT INTO k VALUES (8, 8, 'A') ON CONFLICT DO NOTHING")
            .unwrap();
        assert_eq!(
            typed_rows(&conn, "SELECT a, n, b FROM k ORDER BY a"),
            ["2|-2|'c'", "3|NULL|'a'", "4|NULL|'x'", "60|-3|'q'"]
        );
        conn.execute("REINDEX").unwrap();
        // An index on existing rows is in the same order, and a unique one finds their equal keys.
        conn.execute("CREATE TABLE d (n ABSINT)").unwrap();
        conn.execute("INSERT INTO d VALUES (4), ('-5'), (1), ('-4')")
            .unwrap();
        constraint(&conn, "CREATE UNIQUE INDEX d_n ON d (n)");
        conn.execute("CREATE INDEX d_n ON d (n)").unwrap();
        assert_eq!(
            typed_rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "integrity_check"
        );
        // A comparison function's error is the statement's error.
        let error = typed_error(&conn, "INSERT INTO k VALUES (6, 6, '!')");
        assert!(dialect_code(&error) == Some("22000"), "{error:?}");
        assert_eq!(
            typed_rows(&conn, "SELECT a, n, b FROM k ORDER BY a"),
            ["2|-2|'c'", "3|NULL|'a'", "4|NULL|'x'", "60|-3|'q'"]
        );
        conn.close().unwrap();
    }
    // A reopened database asks the dialect for each index's order, and gets the order that
    // the index was written in.
    let dialect = Arc::new(typing::TypingDialect::default());
    let db = open_db(&io, path, dialect.clone()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    constraint(&conn, "INSERT INTO k VALUES (9, 3, 'z')");
    constraint(&conn, "INSERT INTO k VALUES (9, 7, 'C')");
    assert!(dialect.calls("abs_cmp.keys") > 0);
    assert!(dialect.calls("text_cmp.keys") > 0);
    conn.execute("INSERT INTO k VALUES (9, '-7', 'Z')").unwrap();
    conn.execute("INSERT INTO d VALUES (2), ('-9')").unwrap();
    assert_eq!(
        typed_rows(&conn, "PRAGMA integrity_check"),
        ["'ok'"],
        "integrity_check"
    );
}

/// The text of each plan step of `sql`.
#[track_caller]
fn typed_plan(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    let mut statement = conn
        .prepare(format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let rows = statement
        .run_collect_rows()
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    rows.iter()
        .map(|row| match row.last() {
            Some(Value::Text(text)) => text.as_str().to_string(),
            other => panic!("{sql}: a step of the plan is {other:?}"),
        })
        .collect()
}

/// A comparison with an operator in an index column's family is an index search, and the
/// search uses the family's comparison function. SQLite's order would find other rows.
#[test]
fn typer_searches_an_index_with_the_operators_of_its_family() {
    let (dialect, _db, conn) = typed_db("typer_searches_an_index.db");
    conn.execute("CREATE TABLE k (a INTEGER, n ABSINT UNIQUE, b TEXT PRIMARY KEY, c INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX k_a ON k (a)").unwrap();
    conn.execute("CREATE TABLE r (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO k VALUES (1, '-3', 'b', 1), (2, 2, 'C', 2), (3, NULL, 'a', 3), \
         (4, NULL, 'x', 4), (5, 1, 'D', 5)",
    )
    .unwrap();
    conn.execute("INSERT INTO r VALUES (1, 'one'), (2, 'two'), (3, 'three'), (5, 'five')")
        .unwrap();
    dialect.reset_calls();
    let check = |sql: &str, plan: &[&str], rows: &[&str]| {
        assert_eq!(typed_plan(&conn, sql), plan, "{sql}");
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    };
    const N: &str = "SEARCH k USING INDEX sqlite_autoindex_k_1";
    const B: &str = "SEARCH k USING INDEX sqlite_autoindex_k_2";
    const A: &str = "SEARCH k USING COVERING INDEX k_a";
    const R: &str = "SEARCH r USING INTEGER PRIMARY KEY";
    // The operand on the other side of the column is the key of the search.
    check(
        "SELECT a FROM k WHERE n = 3",
        &[&format!("{N} (n=?)")],
        &["1"],
    );
    check(
        "SELECT a FROM k WHERE 3 = n",
        &[&format!("{N} (n=?)")],
        &["1"],
    );
    check(
        "SELECT a FROM k WHERE n < 3",
        &[&format!("{N} (n<?)")],
        &["5", "2"],
    );
    check(
        "SELECT a FROM k WHERE 1 < n",
        &[&format!("{N} (n>?)")],
        &["2", "1"],
    );
    check(
        "SELECT a FROM k WHERE 1 < n AND n < 3",
        &[&format!("{N} (n>? AND n<?)")],
        &["2"],
    );
    assert!(dialect.calls("abs_cmp.keys") > 0);
    check(
        "SELECT a FROM k WHERE b = 'c'",
        &[&format!("{B} (b=?)")],
        &["2"],
    );
    check(
        "SELECT a FROM k WHERE b < 'c'",
        &[&format!("{B} (b<?)")],
        &["4", "5"],
    );
    check(
        "SELECT a FROM k WHERE 'c' < b",
        &[&format!("{B} (b>?)")],
        &["1", "3"],
    );
    assert!(dialect.calls("text_cmp.keys") > 0);
    // A key in SQLite's order, and the row id.
    check(
        "SELECT a FROM k WHERE a = 3",
        &[&format!("{A} (a=?)")],
        &["3"],
    );
    check(
        "SELECT a FROM k WHERE 3 < a",
        &[&format!("{A} (a>?)")],
        &["4", "5"],
    );
    check(
        "SELECT a FROM k WHERE a = 2 OR a = 4",
        &["MULTI-INDEX OR k (k_a, k_a)"],
        &["2", "4"],
    );
    check(
        "SELECT v FROM r WHERE id = 3",
        &[&format!("{R} (rowid=?)")],
        &["'three'"],
    );
    check(
        "SELECT v FROM r WHERE id < 3",
        &[&format!("{R} (rowid<?)")],
        &["'one'", "'two'"],
    );
    // A list of values is one search per value. The dialect writes `a IN (3, 1)` as
    // `a = ANY (array)`.
    check(
        "SELECT a FROM k WHERE eq_any(a, arr(3, 1, 3, NULL))",
        &[&format!("{A} (a=?)")],
        &["1", "3"],
    );
    check(
        "SELECT a FROM k WHERE eq_any(a, arr0())",
        &[&format!("{A} (a=?)")],
        &[],
    );
    check(
        "SELECT v FROM r WHERE eq_any(id, arr(5, 2, 7))",
        &[&format!("{R} (rowid=?)")],
        &["'two'", "'five'"],
    );
    check(
        "SELECT k.a, r.v FROM k JOIN r ON eq_any(r.id, arr(k.a, k.c + 1)) WHERE k.a < 3",
        &["SEARCH k USING INDEX k_a (a<?)", &format!("{R} (rowid=?)")],
        &["1|'one'", "1|'two'", "2|'two'", "2|'three'"],
    );
    // No operator of a family is true for a NULL.
    check(
        "SELECT a FROM k WHERE n = NULL",
        &[&format!("{N} (n=?)")],
        &[],
    );
    check(
        "SELECT a FROM k WHERE a = NULL",
        &[&format!("{A} (a=?)")],
        &[],
    );
    // The key of a join.
    check(
        "SELECT k.a, r.v FROM k JOIN r ON k.a = r.id WHERE k.a < 3",
        &[&format!("{A} (a<?)"), &format!("{R} (rowid=?)")],
        &["1|'one'", "2|'two'"],
    );
    check(
        "SELECT k.a, j.a FROM k JOIN k AS j ON k.n = j.n",
        &["SCAN k", "SEARCH j USING INDEX sqlite_autoindex_k_1 (n=?)"],
        &["1|1", "2|2", "5|5"],
    );
    // UPDATE and DELETE find their rows with the same search.
    assert_eq!(
        typed_plan(&conn, "UPDATE k SET c = 30 WHERE n = '-1'"),
        ["SEARCH k USING COVERING INDEX sqlite_autoindex_k_1 (n=?)"]
    );
    conn.execute("UPDATE k SET c = 30 WHERE n = '-1'").unwrap();
    conn.execute("DELETE FROM k WHERE b = 'X'").unwrap();
    check(
        "SELECT a, c FROM k WHERE 0 < a",
        &["SEARCH k USING INDEX k_a (a>?)"],
        &["1|1", "2|2", "3|3", "5|30"],
    );
    // These comparisons are no search:
    // - the operator compares with another collation than the index
    check(
        "SELECT a FROM k WHERE b = 'c' COLLATE exact",
        &["SCAN k"],
        &[],
    );
    // - the operand is no column
    check("SELECT a FROM k WHERE b || '' = 'c'", &["SCAN k"], &["2"]);
    // - the operator is not in the column's operator family
    check(
        "SELECT a FROM k WHERE same_any(a, arr(3, 1))",
        &["SCAN k USING COVERING INDEX k_a"],
        &["1", "3"],
    );
    // - the column has no index
    check("SELECT a FROM k WHERE c = 3", &["SCAN k"], &["3"]);
    // - the operator compares another type than the column. Here the dialect casts `r.id` to
    //   ABSINT, so `r`'s row id is no key, and the cast value is the key for `k`.
    check(
        "SELECT r.id FROM k JOIN r ON r.id = k.n WHERE k.a = 1",
        &["SCAN r", "SEARCH k USING INDEX sqlite_autoindex_k_1 (n=?)"],
        &["3"],
    );
    // A comparison function's error is the statement's error.
    let error = typed_error(&conn, "SELECT a FROM k WHERE b = '!'");
    assert!(dialect_code(&error) == Some("22000"), "{error:?}");
}

/// An MVCC database keeps a key whose comparison is total, and uses the index as a WAL
/// database does. ABSINT's comparison (by absolute value) is total.
#[test]
fn typer_keeps_keys_with_a_total_comparison_in_each_journal_mode() {
    for mvcc in [false, true] {
        let (dialect, _db, conn) = typed_db(&format!("typer_keeps_total_keys_{mvcc}.db"));
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let check = |sql: &str, plan: &[&str], rows: &[&str]| {
            assert_eq!(typed_plan(&conn, sql), plan, "mvcc {mvcc}: {sql}");
            assert_eq!(typed_rows(&conn, sql), rows, "mvcc {mvcc}: {sql}");
        };
        let constraint = |sql: &str| {
            let error = typed_error(&conn, sql);
            assert!(
                matches!(error, LimboError::Constraint(_)),
                "mvcc {mvcc}: {sql}: {error}"
            );
        };
        conn.execute("CREATE TABLE m (id INTEGER, n ABSINT UNIQUE, c ABSINT)")
            .unwrap();
        conn.execute("CREATE INDEX m_c ON m (c DESC, n)").unwrap();
        conn.execute("INSERT INTO m VALUES (1, '-3', 7), (2, 2, '-8'), (3, 5, '-7'), (4, NULL, 1)")
            .unwrap();
        dialect.reset_calls();
        constraint("INSERT INTO m VALUES (9, 3, 0)");
        constraint("INSERT INTO m VALUES (9, '-5', 0)");
        // Rows before the checkpoint are in each index's tree, and rows after it are not yet.
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("INSERT INTO m VALUES (5, '-4', 8), (6, 1, NULL)")
            .unwrap();
        conn.execute("UPDATE m SET c = '-9' WHERE n = 3").unwrap();
        conn.execute("DELETE FROM m WHERE n = '-2'").unwrap();
        constraint("INSERT INTO m VALUES (9, 4, 0)");
        constraint("INSERT INTO m VALUES (9, '-1', 0)");
        constraint("UPDATE m SET n = '-5' WHERE id = 1");
        conn.execute("INSERT INTO m VALUES (7, '-2', 2)").unwrap();
        check(
            "SELECT id, n, c FROM m ORDER BY id",
            &["SCAN m", "USE SORTER FOR ORDER BY"],
            &[
                "1|-3|-9", "3|5|-7", "4|NULL|1", "5|-4|8", "6|1|NULL", "7|-2|2",
            ],
        );
        check(
            "SELECT n FROM m ORDER BY n",
            &["SCAN m USING COVERING INDEX sqlite_autoindex_m_1"],
            &["NULL", "1", "-2", "-3", "-4", "5"],
        );
        check(
            "SELECT c, n FROM m ORDER BY c DESC, n",
            &["SCAN m USING COVERING INDEX m_c"],
            &["-9|-3", "8|-4", "-7|5", "2|-2", "1|NULL", "NULL|1"],
        );
        check(
            "SELECT id FROM m WHERE n = 4",
            &["SEARCH m USING INDEX sqlite_autoindex_m_1 (n=?)"],
            &["5"],
        );
        check(
            "SELECT id FROM m WHERE n < 3",
            &["SEARCH m USING INDEX sqlite_autoindex_m_1 (n<?)"],
            &["6", "7"],
        );
        check(
            "SELECT id FROM m WHERE 3 < n",
            &["SEARCH m USING INDEX sqlite_autoindex_m_1 (n>?)"],
            &["5", "3"],
        );
        check(
            "SELECT id FROM m WHERE c = '-8'",
            &["SEARCH m USING INDEX m_c (c=?)"],
            &["5"],
        );
        check(
            "SELECT m.id, j.id FROM m JOIN m AS j ON j.n = m.c WHERE m.id < 5",
            &["SCAN m", "SEARCH j USING INDEX sqlite_autoindex_m_1 (n=?)"],
            &["4|6"],
        );
        assert!(dialect.calls("abs_cmp.keys") > 0, "mvcc {mvcc}");
        assert_eq!(
            typed_rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc {mvcc}"
        );
    }
}

/// Only when the dialect says SQLite orders both types as the family does. The test
/// dialect says so for a BIGINT column with an INTEGER key, and not the other way round.
#[test]
fn typer_searches_an_index_with_an_operator_between_two_types() {
    let (_dialect, _db, conn) = typed_db("typer_searches_between_two_types.db");
    conn.execute("CREATE TABLE k (a INTEGER, c INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX k_a ON k (a)").unwrap();
    conn.execute("CREATE TABLE g (id BIGINT, v INTEGER)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX g_id ON g (id)").unwrap();
    conn.execute("INSERT INTO k VALUES (1, 10), (2, 20), (3, 30), (NULL, 40)")
        .unwrap();
    conn.execute("INSERT INTO g VALUES (2, 200), (3, 300), (5000000000, 500), (NULL, 0)")
        .unwrap();
    let check = |sql: &str, plan: &[&str], rows: &[&str]| {
        assert_eq!(typed_plan(&conn, sql), plan, "{sql}");
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    };
    // An untyped constant takes the column's type.
    check(
        "SELECT v FROM g WHERE id = 5000000000",
        &["SEARCH g USING INDEX g_id (id=?)"],
        &["500"],
    );
    // `1 + 2` is an INTEGER, so the operator is BIGINT = INTEGER.
    check(
        "SELECT v FROM g WHERE id = 1 + 2",
        &["SEARCH g USING INDEX g_id (id=?)"],
        &["300"],
    );
    check(
        "SELECT v FROM g WHERE 1 + 2 = id",
        &["SEARCH g USING INDEX g_id (id=?)"],
        &["300"],
    );
    check(
        "SELECT v FROM g WHERE id < 1 + 2",
        &["SEARCH g USING INDEX g_id (id<?)"],
        &["200"],
    );
    check(
        "SELECT v FROM g WHERE 1 + 1 < id",
        &["SEARCH g USING INDEX g_id (id>?)"],
        &["300", "500"],
    );
    check(
        "SELECT k.a, g.v FROM k JOIN g ON k.a = g.id",
        &[
            "SCAN k USING COVERING INDEX k_a",
            "SEARCH g USING INDEX g_id (id=?)",
        ],
        &["2|200", "3|300"],
    );
    // Not for an INTEGER column and a BIGINT key: `h.b` is no key for the index on `k.a`.
    // A temporary index on `h.b` serves the term in the order of BIGINT.
    conn.execute("CREATE TABLE h (b BIGINT)").unwrap();
    conn.execute("INSERT INTO h VALUES (3), (1)").unwrap();
    let sql = "SELECT k.c FROM h JOIN k ON k.a = h.b";
    assert_eq!(
        typed_plan(&conn, sql),
        [
            "SCAN k",
            "SEARCH h USING COVERING INDEX ephemeral_h_t1 (b=?)"
        ]
    );
    let mut rows = typed_rows(&conn, sql);
    rows.sort();
    assert_eq!(rows, ["10", "30"]);
}

/// WAL and MVCC databases use an index with keys in SQLite's order the same way: unique
/// checks, scan order and searches.
#[test]
fn typer_reads_engine_order_keys_in_each_journal_mode() {
    for mvcc in [false, true] {
        let (_dialect, _db, conn) = typed_db(&format!("typer_reads_engine_order_keys_{mvcc}.db"));
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let check = |sql: &str, plan: &[&str], rows: &[&str]| {
            assert_eq!(typed_plan(&conn, sql), plan, "mvcc {mvcc}: {sql}");
            assert_eq!(typed_rows(&conn, sql), rows, "mvcc {mvcc}: {sql}");
        };
        let constraint = |sql: &str| {
            let error = typed_error(&conn, sql);
            assert!(
                matches!(error, LimboError::Constraint(_)),
                "mvcc {mvcc}: {sql}: {error}"
            );
        };
        conn.execute(
            "CREATE TABLE m (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, c INTEGER, v TEXT)",
        )
        .unwrap();
        conn.execute("CREATE INDEX m_c ON m (c)").unwrap();
        conn.execute(
            "INSERT INTO m VALUES (1, 10, 7, 'one'), (2, 20, 8, 'two'), (3, 30, 7, 'three'), \
             (4, 40, NULL, 'four')",
        )
        .unwrap();
        constraint("INSERT INTO m VALUES (9, 30, 1, 'dup')");
        constraint("INSERT INTO m VALUES (3, 99, 1, 'dup')");
        check(
            "SELECT a FROM m ORDER BY a",
            &["SCAN m USING COVERING INDEX sqlite_autoindex_m_1"],
            &["10", "20", "30", "40"],
        );
        // Rows before the checkpoint are in each index's tree, and rows after it are not yet.
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("INSERT INTO m VALUES (5, 50, 30, 'five'), (6, 5, 7, 'six')")
            .unwrap();
        conn.execute("UPDATE m SET c = 9 WHERE a = 10").unwrap();
        conn.execute("DELETE FROM m WHERE c = 8").unwrap();
        constraint("INSERT INTO m VALUES (9, 5, 1, 'dup')");
        constraint("UPDATE m SET a = 50 WHERE id = 1");
        check(
            "SELECT id, a, c, v FROM m ORDER BY id",
            &["SCAN m"],
            &[
                "1|10|9|'one'",
                "3|30|7|'three'",
                "4|40|NULL|'four'",
                "5|50|30|'five'",
                "6|5|7|'six'",
            ],
        );
        check(
            "SELECT a FROM m ORDER BY a",
            &["SCAN m USING COVERING INDEX sqlite_autoindex_m_1"],
            &["5", "10", "30", "40", "50"],
        );
        check(
            "SELECT DISTINCT c FROM m",
            &["SCAN m USING COVERING INDEX m_c"],
            &["NULL", "7", "9", "30"],
        );
        check(
            "SELECT c, count(*) FROM m GROUP BY c",
            &["SCAN m USING COVERING INDEX m_c"],
            &["NULL|1", "7|2", "9|1", "30|1"],
        );
        check(
            "SELECT v FROM m WHERE id = 3",
            &["SEARCH m USING INTEGER PRIMARY KEY (rowid=?)"],
            &["'three'"],
        );
        check(
            "SELECT v FROM m WHERE a = 30",
            &["SEARCH m USING INDEX sqlite_autoindex_m_1 (a=?)"],
            &["'three'"],
        );
        check(
            "SELECT v FROM m WHERE a < 30",
            &["SEARCH m USING INDEX sqlite_autoindex_m_1 (a<?)"],
            &["'six'", "'one'"],
        );
        check(
            "SELECT v FROM m WHERE 20 < a AND a < 50",
            &["SEARCH m USING INDEX sqlite_autoindex_m_1 (a>? AND a<?)"],
            &["'three'", "'four'"],
        );
        check(
            "SELECT v FROM m WHERE c = 7",
            &["SEARCH m USING INDEX m_c (c=?)"],
            &["'three'", "'six'"],
        );
        check(
            "SELECT v FROM m WHERE 7 < c",
            &["SEARCH m USING INDEX m_c (c>?)"],
            &["'one'", "'five'"],
        );
        check(
            "SELECT m.v, j.v FROM m JOIN m AS j ON m.c = j.a",
            &["SCAN m", "SEARCH j USING INDEX sqlite_autoindex_m_1 (a=?)"],
            &["'five'|'three'"],
        );
        assert_eq!(
            typed_rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc {mvcc}"
        );
    }
}

/// Each key is refused with SQLSTATE 0A000 when the table or index is created, so no
/// index is in an order that the dialect does not have.
#[test]
fn typer_refuses_index_keys_that_the_engine_cannot_compare() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_index_keys.db");
    // A dialect expression key has no column that keeps its type.
    for sql in [
        "CREATE INDEX t_e ON t (b || 'x')",
        "CREATE INDEX t_e ON t (a, length(b) + 1, b || 'x')",
    ] {
        assert_not_supported(&conn, sql, NO_ENGINE_ORDER);
    }
    // An MVCC index needs a comparison that cannot fail. This dialect's text comparison
    // can fail, so a text key is refused when it is defined, not on each row.
    let (_dialect, _mvcc_db, mvcc) = typed_db("typer_refuses_index_keys_mvcc.db");
    mvcc.execute("PRAGMA journal_mode = mvcc").unwrap();
    mvcc.execute("CREATE TABLE k (a INTEGER, n ABSINT, b TEXT)")
        .unwrap();
    for sql in [
        "CREATE TABLE k2 (a INTEGER UNIQUE, n ABSINT UNIQUE, b TEXT UNIQUE)",
        "CREATE TABLE k2 (a INTEGER, b TEXT, PRIMARY KEY (a, b))",
        "CREATE INDEX k_b ON k (b)",
        "CREATE UNIQUE INDEX k_ab ON k (a, b)",
    ] {
        assert_not_supported(&mvcc, sql, NO_ENGINE_ORDER);
    }
    mvcc.execute("CREATE INDEX k_a ON k (a)").unwrap();
    mvcc.execute("INSERT INTO k VALUES (1, 1, 'x')").unwrap();
    // A type with no order gives the dialect's error.
    for sql in [
        "CREATE TABLE k (p PAIR PRIMARY KEY)",
        "CREATE TABLE k (a INTEGER, p PAIR, UNIQUE (a, p))",
    ] {
        let error = typed_error(&conn, sql);
        assert!(
            error
                .to_string()
                .contains("could not identify an ordering operator for type pair"),
            "{sql}: {error}"
        );
    }
    // The typer decides how a foreign key compares its columns.
    let error = typed_error(&conn, "CREATE TABLE k (b PAIR, a TEXT REFERENCES t(a))");
    assert!(
        error
            .to_string()
            .contains("foreign key columns a and a have other types"),
        "{error}"
    );
    // Keys in SQLite's order.
    conn.execute("CREATE TABLE k (a INTEGER PRIMARY KEY, b TEXT, c INTEGER UNIQUE)")
        .unwrap();
    conn.execute("CREATE INDEX k_e ON k (c + 1, length(b))")
        .unwrap();
    conn.execute("INSERT INTO k VALUES (1, 'x', 5), (2, 'X', 6)")
        .unwrap();
    for sql in [
        "INSERT INTO k VALUES (1, 'y', 7)",
        "INSERT INTO k VALUES (3, 'y', 6)",
    ] {
        let error = typed_error(&conn, sql);
        assert!(matches!(error, LimboError::Constraint(_)), "{sql}: {error}");
    }
    assert_eq!(
        typed_rows(&conn, "PRAGMA integrity_check"),
        ["'ok'"],
        "integrity_check"
    );
}

/// SQLite applies no type rule of its own: not at CREATE INDEX, not when a column of the
/// expression changes type, and not when the schema is read again.
#[test]
fn typer_decides_the_type_of_an_expression_key() {
    for mvcc in [false, true] {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let path = format!("typer_decides_the_type_of_an_expression_key_{mvcc}.db");
        let db = open_db(&io, &path, Arc::new(typing::TypingDialect::default())).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let check = |sql: &str, plan: &[&str], rows: &[&str]| {
            assert_eq!(typed_plan(&conn, sql), plan, "mvcc {mvcc}: {sql}");
            assert_eq!(typed_rows(&conn, sql), rows, "mvcc {mvcc}: {sql}");
        };
        let constraint = |conn: &Arc<Connection>, sql: &str| {
            let error = typed_error(conn, sql);
            assert!(
                matches!(error, LimboError::Constraint(_)),
                "mvcc {mvcc}: {sql}: {error}"
            );
        };
        conn.execute("CREATE TABLE e (a INTEGER, b TEXT)").unwrap();
        conn.execute("CREATE UNIQUE INDEX e_u ON e (a + 1, length(b))")
            .unwrap();
        conn.execute("INSERT INTO e VALUES (3, 'x'), (1, 'yy'), (12, 'zzz'), (2, NULL)")
            .unwrap();
        constraint(&conn, "INSERT INTO e VALUES (1, 'ww')");
        constraint(&conn, "INSERT INTO e VALUES (3, 'w')");
        conn.execute("INSERT INTO e VALUES (2, NULL)").unwrap();
        check(
            "SELECT a, b FROM e ORDER BY a + 1, length(b)",
            &["SCAN e USING INDEX e_u"],
            &["1|'yy'", "2|NULL", "2|NULL", "3|'x'", "12|'zzz'"],
        );
        check(
            "SELECT a + 1, count(*) FROM e GROUP BY a + 1",
            &["SCAN e USING INDEX e_u"],
            &["2|1", "3|2", "4|1", "13|1"],
        );

        // The type of GREATEST comes from its arguments, which are columns of the key's table.
        conn.execute("CREATE TABLE g (a INTEGER, b INTEGER)")
            .unwrap();
        conn.execute("CREATE INDEX g_g ON g (greatest(a, b))")
            .unwrap();
        conn.execute("INSERT INTO g VALUES (5, 1), (2, 3), (1, 1)")
            .unwrap();
        check(
            "SELECT a, b FROM g ORDER BY greatest(a, b)",
            &["SCAN g USING INDEX g_g"],
            &["1|1", "2|3", "5|1"],
        );

        // ALTER COLUMN types each key expression over the new column.
        conn.execute("CREATE TABLE f (a INTEGER, n ABSINT)")
            .unwrap();
        conn.execute("CREATE INDEX f_a ON f (nullif(a, a))")
            .unwrap();
        conn.execute("CREATE INDEX f_n ON f (a + 1)").unwrap();
        conn.execute("INSERT INTO f VALUES (1, 1)").unwrap();
        for sql in [
            "CREATE INDEX f_e ON f (nullif(n, n))",
            "CREATE INDEX f_e ON f (CASE WHEN a = a THEN n END)",
        ] {
            assert_not_supported(&conn, sql, NO_ENGINE_ORDER);
        }
        let error = typed_error(&conn, "ALTER TABLE f ALTER COLUMN a TO a ABSINT");
        assert!(
            error
                .to_string()
                .contains("operator does not exist: absint + absint"),
            "mvcc {mvcc}: {error}"
        );
        conn.execute("DROP INDEX f_n").unwrap();
        assert_not_supported(
            &conn,
            "ALTER TABLE f ALTER COLUMN a TO a ABSINT",
            NO_ENGINE_ORDER,
        );
        conn.execute("ALTER TABLE f ALTER COLUMN n TO n INTEGER")
            .unwrap();
        assert_eq!(typed_rows(&conn, "SELECT a, n FROM f"), ["1|1"]);
        assert_eq!(
            typed_rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc {mvcc}"
        );
        conn.close().unwrap();
        if mvcc {
            // The test dialect cannot reopen an MVCC database, because the row ids of the schema
            // table have no type in it.
            continue;
        }
        let db = open_db(&io, &path, Arc::new(typing::TypingDialect::default())).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("INSERT INTO e VALUES (1, 'q')").unwrap();
        constraint(&conn, "INSERT INTO e VALUES (1, 'qq')");
        assert_eq!(
            typed_rows(&conn, "SELECT a, b FROM e ORDER BY a + 1, length(b)"),
            ["1|'q'", "1|'yy'", "2|NULL", "2|NULL", "3|'x'", "12|'zzz'"]
        );
        conn.execute("INSERT INTO g VALUES (0, 2)").unwrap();
        assert_eq!(
            typed_rows(&conn, "SELECT a, b FROM g ORDER BY greatest(a, b)"),
            ["1|1", "0|2", "2|3", "5|1"]
        );
        assert_eq!(typed_rows(&conn, "PRAGMA integrity_check"), ["'ok'"]);
    }
}

/// A BIGINT key is the row id, though SQLite accepts only the name INTEGER. An ABSINT key
/// is not, because its order is not the row id order, so it gets an index.
#[test]
fn typer_decides_which_primary_key_is_the_row_id() {
    const ROW_ID: &str = "USING INTEGER PRIMARY KEY (rowid=?)";
    for mvcc in [false, true] {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let path = format!("typer_decides_which_primary_key_is_the_row_id_{mvcc}.db");
        let db = open_db(&io, &path, Arc::new(typing::TypingDialect::default())).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let check = |conn: &Arc<Connection>, sql: &str, plan: &[String], rows: &[&str]| {
            assert_eq!(typed_plan(conn, sql), plan, "mvcc {mvcc}: {sql}");
            assert_eq!(typed_rows(conn, sql), rows, "mvcc {mvcc}: {sql}");
        };
        let search = |table: &str, access: &str| [format!("SEARCH {table} {access}")];
        conn.execute("CREATE TABLE b (id BIGINT PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE c (id BIGINT, v TEXT, PRIMARY KEY (id))")
            .unwrap();
        conn.execute("CREATE TABLE two (id BIGINT, n INTEGER, v TEXT, PRIMARY KEY (id, n))")
            .unwrap();
        // As in SQLite, a key written with DESC in its column definition is not the row id.
        conn.execute("CREATE TABLE down (id BIGINT PRIMARY KEY DESC, v TEXT)")
            .unwrap();
        for table in ["b", "c", "down"] {
            conn.execute(format!(
                "INSERT INTO {table} VALUES (3, 'c'), (1, 'a'), (2, 'b')"
            ))
            .unwrap();
        }
        conn.execute("INSERT INTO two VALUES (3, 1, 'c'), (1, 1, 'a'), (2, 1, 'b')")
            .unwrap();
        for table in ["b", "c"] {
            check(
                &conn,
                &format!("SELECT id, v FROM {table} WHERE id = 2"),
                &search(table, ROW_ID),
                &["2|'b'"],
            );
            // The table's tree is in key order.
            check(
                &conn,
                &format!("SELECT id FROM {table} ORDER BY id"),
                &[format!("SCAN {table}")],
                &["1", "2", "3"],
            );
            let error = typed_error(&conn, &format!("INSERT INTO {table} VALUES (2, 'again')"));
            assert!(
                matches!(error, LimboError::Constraint(_)),
                "mvcc {mvcc}: {table}: {error}"
            );
        }
        check(
            &conn,
            "SELECT id, v FROM two WHERE id = 2",
            &search("two", "USING INDEX sqlite_autoindex_two_1 (id=?)"),
            &["2|'b'"],
        );
        check(
            &conn,
            "SELECT id, v FROM down WHERE id = 2",
            &search("down", "USING INDEX sqlite_autoindex_down_1 (id=?)"),
            &["2|'b'"],
        );

        // ALTER COLUMN asks the typer about the new type. A key cannot become or stop being the
        // row id, because that would add or drop an index.
        for ty in ["INTEGER", "BIGINT"] {
            conn.execute(format!("ALTER TABLE c ALTER COLUMN id TO id {ty}"))
                .unwrap();
            check(
                &conn,
                "SELECT id, v FROM c WHERE id = 3",
                &search("c", ROW_ID),
                &["3|'c'"],
            );
        }
        let error = typed_error(&conn, "ALTER TABLE c ALTER COLUMN id TO id ABSINT");
        assert!(
            error
                .to_string()
                .contains("PRIMARY KEY constraint cannot be altered"),
            "mvcc {mvcc}: {error}"
        );
        assert_eq!(
            typed_rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc {mvcc}"
        );
        if mvcc {
            // FIXME(pg-opfamily): an MVCC database keeps no key that only a dialect comparison can
            // order, and the test dialect cannot reopen an MVCC database.
            continue;
        }

        conn.execute("CREATE TABLE n (id ABSINT PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO n VALUES ('-3', 'c'), (1, 'a'), ('-2', 'b')")
            .unwrap();
        check(
            &conn,
            "SELECT id, v FROM n WHERE id = 2",
            &search("n", "USING INDEX sqlite_autoindex_n_1 (id=?)"),
            &["-2|'b'"],
        );
        check(
            &conn,
            "SELECT id FROM n ORDER BY id",
            &["SCAN n USING COVERING INDEX sqlite_autoindex_n_1".to_string()],
            &["1", "-2", "-3"],
        );
        conn.close().unwrap();

        // The reopened schema asks the typer too.
        let db = open_db(&io, &path, Arc::new(typing::TypingDialect::default())).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for table in ["b", "c"] {
            check(
                &conn,
                &format!("SELECT id, v FROM {table} WHERE id = 1"),
                &search(table, ROW_ID),
                &["1|'a'"],
            );
        }
        check(
            &conn,
            "SELECT id, v FROM n WHERE id = 3",
            &search("n", "USING INDEX sqlite_autoindex_n_1 (id=?)"),
            &["-3|'c'"],
        );
        assert_eq!(typed_rows(&conn, "PRAGMA integrity_check"), ["'ok'"]);
    }
}

/// When the dialect generates no keys, a NULL rowid key is a NOT NULL error, and a missing
/// rowid key gets its DEFAULT.
#[test]
fn dialect_that_generates_no_keys_refuses_a_null_rowid_key() {
    for mvcc in [false, true] {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let path = format!("dialect_that_generates_no_keys_{mvcc}.db");
        let dialect = || Arc::new(typing::TypingDialect::with_keys_that_are_not_generated());
        let db = open_db(&io, &path, dialect()).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let refused = |conn: &Arc<Connection>, sql: &str, message: &str| {
            let error = typed_error(conn, sql);
            assert!(
                matches!(&error, LimboError::Constraint(text) if text.contains(message)),
                "mvcc {mvcc}: {sql}: {error}"
            );
        };
        conn.execute("CREATE TABLE r (id BIGINT PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE d (id INTEGER PRIMARY KEY DEFAULT 7, v TEXT)")
            .unwrap();

        // The rowid key.
        for sql in [
            "INSERT INTO r VALUES (NULL, 'a')",
            "INSERT INTO r (v) VALUES ('a')",
            "INSERT INTO r DEFAULT VALUES",
            "INSERT INTO r SELECT NULL, 'a'",
        ] {
            refused(&conn, sql, "NOT NULL constraint failed: r.id");
        }
        conn.execute("INSERT INTO r VALUES (5, 'a')").unwrap();
        refused(
            &conn,
            "UPDATE r SET id = NULL",
            "NOT NULL constraint failed: r.id",
        );
        refused(
            &conn,
            "INSERT INTO r VALUES (5, 'b') ON CONFLICT (id) DO UPDATE SET id = NULL",
            "NOT NULL constraint failed: r.id",
        );
        refused(&conn, "INSERT INTO r VALUES (5, 'b')", "r.id");
        assert_eq!(typed_rows(&conn, "SELECT id, v FROM r"), ["5|'a'"]);

        // A missing key gets its DEFAULT, not a new rowid.
        conn.execute("INSERT INTO d (v) VALUES ('x')").unwrap();
        refused(&conn, "INSERT INTO d (v) VALUES ('y')", "d.id");
        refused(
            &conn,
            "INSERT INTO d VALUES (NULL, 'y')",
            "NOT NULL constraint failed: d.id",
        );
        assert_eq!(typed_rows(&conn, "SELECT id, v FROM d"), ["7|'x'"]);

        assert_eq!(
            typed_rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc {mvcc}"
        );

        // With SQLite's rule, NULL makes a new rowid.
        let (_dialect, _db, sqlite_keys) =
            typed_db(&format!("dialect_that_generates_keys_{mvcc}.db"));
        if mvcc {
            sqlite_keys.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        sqlite_keys
            .execute("CREATE TABLE r (id BIGINT PRIMARY KEY, v TEXT)")
            .unwrap();
        sqlite_keys
            .execute("INSERT INTO r VALUES (NULL, 'a')")
            .unwrap();
        assert_eq!(typed_rows(&sqlite_keys, "SELECT id, v FROM r"), ["1|'a'"]);

        conn.close().unwrap();
        if mvcc {
            // The test dialect cannot reload an MVCC schema: the schema table's rowids
            // have no dialect type.
            continue;
        }
        // A reloaded schema keeps the rule.
        let db = open_db(&io, &path, dialect()).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        refused(
            &conn,
            "INSERT INTO r VALUES (NULL, 'a')",
            "NOT NULL constraint failed: r.id",
        );
    }
}

/// A subquery, VALUES, CTE or view in FROM has typed columns. The outer statement
/// sorts again only when the rows are not already in the types' order.
#[test]
fn typer_orders_the_rows_of_a_subquery_in_from() {
    for mvcc in [false, true] {
        let (_dialect, _db, conn) =
            typed_db(&format!("typer_orders_the_rows_of_a_subquery_{mvcc}.db"));
        if mvcc {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let check = |sql: &str, plan: &[&str], rows: &[&str]| {
            assert_eq!(typed_plan(&conn, sql), plan, "mvcc {mvcc}: {sql}");
            assert_eq!(typed_rows(&conn, sql), rows, "mvcc {mvcc}: {sql}");
        };
        conn.execute("CREATE TABLE k (a INTEGER, n ABSINT, b TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX k_a ON k (a)").unwrap();
        conn.execute("CREATE VIEW w AS SELECT n, a FROM k").unwrap();
        conn.execute(
            "INSERT INTO k VALUES (1, '-3', 'b'), (2, 2, 'C'), (3, 3, 'B'), (4, NULL, 'a'), \
             (5, '-1', NULL), (6, '-2', 'c')",
        )
        .unwrap();
        let by_a = ["1", "2", "3", "4", "5", "6"];
        let by_n = ["NULL", "-1", "2", "-2", "-3", "3"];

        // The subquery has no order of its own: its rows are in its scan order.
        check(
            "SELECT a FROM (SELECT a FROM k) s ORDER BY a",
            &["SCAN s", "SCAN k USING COVERING INDEX k_a"],
            &by_a,
        );
        check(
            "SELECT a FROM (SELECT a FROM (SELECT a FROM k) r) s ORDER BY a",
            &["SCAN s", "SCAN r", "SCAN k USING COVERING INDEX k_a"],
            &by_a,
        );
        check(
            "SELECT n FROM (SELECT n FROM k) s ORDER BY n",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &by_n,
        );
        check(
            "SELECT a FROM (SELECT pair(a, a) AS p, a FROM k) s ORDER BY a",
            &["SCAN s", "SCAN k USING COVERING INDEX k_a"],
            &by_a,
        );

        // The subquery sorts its rows. The statement sorts again only for another order.
        check(
            "SELECT a FROM (SELECT a FROM k ORDER BY a) s ORDER BY a",
            &["SCAN s", "SCAN k USING COVERING INDEX k_a"],
            &by_a,
        );
        check(
            "SELECT a FROM (SELECT a FROM k ORDER BY a DESC) s ORDER BY a",
            &[
                "SCAN s",
                "SCAN k USING COVERING INDEX k_a",
                "USE SORTER FOR ORDER BY",
            ],
            &by_a,
        );
        check(
            "SELECT n FROM (SELECT n FROM k ORDER BY n) s ORDER BY n",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &by_n,
        );
        check(
            "SELECT n FROM (SELECT n FROM k ORDER BY n) s ORDER BY n DESC",
            &[
                "SCAN s",
                "SCAN k",
                "USE SORTER FOR ORDER BY",
                "USE SORTER FOR ORDER BY",
            ],
            &["-3", "3", "2", "-2", "-1", "NULL"],
        );
        check(
            "SELECT a, n FROM (SELECT a, n FROM k ORDER BY n, a) s ORDER BY n",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &["4|NULL", "5|-1", "2|2", "6|-2", "1|-3", "3|3"],
        );
        check(
            "SELECT a, n FROM (SELECT a, n FROM k ORDER BY n) s ORDER BY n, a",
            &[
                "SCAN s",
                "SCAN k",
                "USE SORTER FOR ORDER BY",
                "USE SORTER FOR ORDER BY",
            ],
            &["4|NULL", "5|-1", "2|2", "6|-2", "1|-3", "3|3"],
        );
        // TEXT with `exact` has another order than plain TEXT.
        check(
            "SELECT x FROM (SELECT b COLLATE exact AS x FROM k ORDER BY 1) s ORDER BY x",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &["NULL", "'c'", "'b'", "'a'", "'C'", "'B'"],
        );
        check(
            "SELECT x FROM (SELECT b COLLATE exact AS x FROM k ORDER BY b) s ORDER BY x",
            &[
                "SCAN s",
                "SCAN k",
                "USE SORTER FOR ORDER BY",
                "USE SORTER FOR ORDER BY",
            ],
            &["NULL", "'c'", "'b'", "'a'", "'C'", "'B'"],
        );
        check(
            "SELECT b FROM (SELECT b FROM k ORDER BY b) s ORDER BY b COLLATE exact",
            &[
                "SCAN s",
                "SCAN k",
                "USE SORTER FOR ORDER BY",
                "USE SORTER FOR ORDER BY",
            ],
            &["NULL", "'c'", "'b'", "'a'", "'C'", "'B'"],
        );

        // GROUP BY rows are in key order, so equal keys are next to each other.
        check(
            "SELECT n FROM (SELECT n FROM k GROUP BY n) s ORDER BY n",
            &["SCAN s", "SCAN k", "USE SORTER FOR GROUP BY"],
            &["NULL", "-1", "2", "-3"],
        );
        check(
            "SELECT DISTINCT n FROM (SELECT n FROM k ORDER BY n) s",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &["NULL", "-1", "2", "-3"],
        );
        check(
            "SELECT n, count(*) FROM (SELECT n FROM k ORDER BY n) s GROUP BY n",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &["NULL|1", "-1|1", "2|2", "-3|2"],
        );

        check(
            "SELECT * FROM (VALUES (3), (1), (2)) v ORDER BY 1",
            &["SCAN v", "USE SORTER FOR ORDER BY"],
            &["1", "2", "3"],
        );
        check(
            "SELECT * FROM (VALUES ('b'), ('C'), ('a')) v ORDER BY 1",
            &["SCAN v", "USE SORTER FOR ORDER BY"],
            &["'C'", "'b'", "'a'"],
        );

        check(
            "SELECT k.a, s.a FROM k JOIN (SELECT a FROM k) s ON k.a = s.a ORDER BY s.a",
            &[
                "SCAN s",
                "SCAN k USING COVERING INDEX k_a",
                "SEARCH k USING COVERING INDEX k_a (a=?)",
            ],
            &["1|1", "2|2", "3|3", "4|4", "5|5", "6|6"],
        );
        check(
            "SELECT k.a, s.n FROM k JOIN (SELECT n FROM k ORDER BY n) s ON k.n = s.n \
             ORDER BY s.n",
            &[
                "SCAN k",
                "MATERIALIZE s",
                "SCAN k",
                "USE SORTER FOR ORDER BY",
                "SEARCH s USING INDEX ephemeral_subquery_t3 (n=?)",
                "USE SORTER FOR ORDER BY",
            ],
            &[
                "5|-1", "2|2", "2|-2", "6|2", "6|-2", "1|-3", "1|3", "3|-3", "3|3",
            ],
        );
        check(
            "SELECT k.a, s.a FROM k LEFT JOIN (SELECT a FROM k WHERE a < 4) s ON k.a = s.a \
             ORDER BY k.a",
            &[
                "SCAN k USING COVERING INDEX k_a",
                "MATERIALIZE s",
                "SEARCH k USING COVERING INDEX k_a (a<?)",
                "SEARCH s USING INDEX ephemeral_subquery_t3 (a=?) LEFT-JOIN",
            ],
            &["1|1", "2|2", "3|3", "4|NULL", "5|NULL", "6|NULL"],
        );
        // The second subquery is read from a temp table. The join searches a temp index on it
        // in the order of ABSINT, so `-3` finds `3`.
        check(
            "SELECT s.a, r.a FROM (SELECT a, n FROM k LIMIT 5) s \
             JOIN (SELECT a, n FROM k LIMIT 6) r ON s.n = r.n ORDER BY s.a, r.a",
            &[
                "SCAN s",
                "SCAN k",
                "MATERIALIZE r",
                "SCAN k",
                "SEARCH r USING INDEX ephemeral_subquery_t4 (n=?)",
                "USE SORTER FOR ORDER BY",
            ],
            &["1|1", "1|3", "2|2", "2|6", "3|1", "3|3", "5|5"],
        );
        check(
            "SELECT s.a FROM (SELECT a, n FROM k) s WHERE s.n = 3 ORDER BY s.a",
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY"],
            &["1", "3"],
        );

        check(
            "WITH c AS (SELECT n FROM k ORDER BY n) SELECT n FROM c ORDER BY n",
            &["SCAN c", "SCAN k", "USE SORTER FOR ORDER BY"],
            &by_n,
        );
        // A scan from the end of the stored rows gives the reverse order.
        check(
            "WITH c AS MATERIALIZED (SELECT n FROM k ORDER BY n) SELECT n FROM c \
             ORDER BY n DESC",
            &[
                "MATERIALIZE c",
                "SCAN k",
                "USE SORTER FOR ORDER BY",
                "SCAN c",
            ],
            &["3", "-3", "-2", "2", "-1", "NULL"],
        );
        check(
            "WITH c AS (SELECT a, n FROM k) SELECT c.a FROM c JOIN c d ON c.n = d.n \
             ORDER BY c.n",
            &[
                "MATERIALIZE c",
                "SCAN k",
                "SCAN c",
                "SEARCH d USING INDEX ephemeral_subquery_t4 (n=?)",
                "USE SORTER FOR ORDER BY",
            ],
            &["5", "2", "2", "6", "6", "1", "1", "3", "3"],
        );
        check(
            "SELECT n FROM w ORDER BY n",
            &["SCAN w", "SCAN k", "USE SORTER FOR ORDER BY"],
            &by_n,
        );
        check(
            "SELECT w.a, k.a FROM k JOIN w ON k.a = w.a ORDER BY w.a",
            &[
                "SCAN w",
                "SCAN k",
                "SEARCH k USING COVERING INDEX k_a (a=?)",
                "USE SORTER FOR ORDER BY",
            ],
            &["1|1", "2|2", "3|3", "4|4", "5|5", "6|6"],
        );

        let error = typed_error(
            &conn,
            "SELECT p FROM (SELECT pair(a, a) AS p FROM k) s ORDER BY p",
        );
        assert!(
            error
                .to_string()
                .contains("could not identify an ordering operator for type pair"),
            "mvcc {mvcc}: {error}"
        );
    }
}

/// A subquery that scans an index gives rows in the index key's order. Asking for that
/// order needs no sort, and another order of the same column does.
#[test]
fn typer_orders_the_rows_of_a_subquery_with_an_index_of_the_dialect() {
    let (_dialect, _db, conn) = typed_keys_db("typer_orders_the_rows_of_a_subquery_index.db");
    conn.execute("CREATE INDEX k_n ON k (n)").unwrap();
    conn.execute("CREATE INDEX k_b ON k (b)").unwrap();
    let check = |sql: &str, plan: &[&str], rows: &[&str]| {
        assert_eq!(typed_plan(&conn, sql), plan, "{sql}");
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    };
    let by_n = ["NULL", "-1", "2", "-2", "-3", "3"];
    check(
        "SELECT n FROM (SELECT n FROM k) s ORDER BY n",
        &["SCAN s", "SCAN k USING COVERING INDEX k_n"],
        &by_n,
    );
    check(
        "SELECT n FROM (SELECT n FROM (SELECT n FROM k) r) s ORDER BY n",
        &["SCAN s", "SCAN r", "SCAN k USING COVERING INDEX k_n"],
        &by_n,
    );
    check(
        "SELECT n FROM (SELECT n FROM k ORDER BY n) s ORDER BY n",
        &["SCAN s", "SCAN k USING COVERING INDEX k_n"],
        &by_n,
    );
    check(
        "SELECT n FROM (SELECT n FROM k GROUP BY n) s ORDER BY n",
        &["SCAN s", "SCAN k USING COVERING INDEX k_n"],
        &["NULL", "-1", "2", "-3"],
    );
    check(
        "SELECT b FROM (SELECT b FROM k) s ORDER BY b",
        &["SCAN s", "SCAN k USING COVERING INDEX k_b"],
        &["NULL", "'C'", "'c'", "'b'", "'B'", "'a'"],
    );
    for sql in [
        "SELECT x FROM (SELECT b COLLATE exact AS x FROM k) s ORDER BY x",
        "SELECT b FROM (SELECT b FROM k) s ORDER BY b COLLATE exact",
    ] {
        check(
            sql,
            &[
                "SCAN s",
                "SCAN k USING COVERING INDEX k_b",
                "USE SORTER FOR ORDER BY",
            ],
            &["NULL", "'c'", "'b'", "'a'", "'C'", "'B'"],
        );
    }
    check(
        "SELECT k.a, s.n FROM k JOIN (SELECT n FROM k) s ON k.n = s.n ORDER BY s.n",
        &[
            "SCAN s",
            "SCAN k USING COVERING INDEX k_n",
            "SEARCH k USING INDEX k_n (n=?)",
        ],
        &[
            "5|-1", "2|2", "6|2", "2|-2", "6|-2", "1|-3", "3|-3", "1|3", "3|3",
        ],
    );
    check(
        "WITH c AS MATERIALIZED (SELECT n FROM k) SELECT n FROM c ORDER BY n DESC",
        &["MATERIALIZE c", "SCAN k USING COVERING INDEX k_n", "SCAN c"],
        &["3", "-3", "-2", "2", "-1", "NULL"],
    );
}

/// RENAME has only the new name, so the column must keep the type that the dialect gave it.
#[test]
fn typer_keeps_the_type_of_a_renamed_column() {
    let (_dialect, _db, conn) = typed_table_db("typer_keeps_the_type_of_a_renamed_column.db");
    conn.execute("ALTER TABLE t RENAME COLUMN a TO n").unwrap();
    // The test dialect's `%` joins the digits of two integers.
    assert_eq!(
        typed_rows(&conn, "SELECT n % 7, b FROM t"),
        ["17|'x'", "27|'Y'", "37|NULL"]
    );
}

/// ALTER TABLE updates `sqlite_schema`, a SQLite table, with its own UPDATE, so the typer
/// gets only what the user wrote. The database opens again with the new definitions.
#[test]
fn typer_does_not_get_the_update_of_sqlite_schema_of_alter_table() {
    let open = |builder: crate::common::TempDatabaseBuilder| {
        let dialect = Arc::new(typing::TypingDialect::default());
        let db = builder.with_dialect(dialect.clone()).build();
        (dialect, db)
    };
    let (dialect, db) = open(crate::common::TempDatabase::builder());
    let path = db.path.clone();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'Y')")
        .unwrap();
    dialect.take_log();
    // The typer gets nothing for the sqlite_schema update. For a new column with no DEFAULT
    // it gets only the NULL that existing rows store, to check it against the column's type.
    for (sql, hooks) in [
        (
            "ALTER TABLE t ADD COLUMN z INTEGER",
            &[
                "type_node Literal",
                "assign z integer Default",
                "finish Stored",
                "finish_statement",
            ][..],
        ),
        (
            "ALTER TABLE t ADD COLUMN d INTEGER",
            &[
                "type_node Literal",
                "assign d integer Default",
                "finish Stored",
                "finish_statement",
            ][..],
        ),
        ("ALTER TABLE t DROP COLUMN z", &["finish_statement"][..]),
    ] {
        conn.execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(dialect.take_log(), hooks, "{sql}");
    }
    // The view's text changes too. The typer types the view's query, which the user wrote.
    conn.execute("CREATE VIEW v AS SELECT a, b FROM t").unwrap();
    for sql in [
        "ALTER TABLE t RENAME COLUMN b TO c",
        "ALTER TABLE t RENAME TO u",
    ] {
        conn.execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    conn.execute("INSERT INTO u VALUES (3, 'z', 4)").unwrap();
    let rows = ["1|'x'|NULL", "2|'Y'|NULL", "3|'z'|4"];
    assert_eq!(typed_rows(&conn, "SELECT a, c, d FROM u ORDER BY a"), rows);
    conn.close().unwrap();
    drop(conn);
    drop(db);

    let (_dialect, db) = open(crate::common::TempDatabase::builder().with_db_path(&path));
    let conn = db.connect_limbo();
    assert_eq!(typed_rows(&conn, "SELECT a, c, d FROM u ORDER BY a"), rows);
    assert_eq!(typed_rows(&conn, "SELECT c FROM v"), ["'x'", "'Y'", "'z'"]);
    // The typer types the new column. `%` joins the digits of its operands.
    assert_eq!(typed_rows(&conn, "SELECT d % 2 FROM u WHERE a = 3"), ["42"]);
}

/// A dialect with one state table, `st`. Its state is the number of rows of `st`. The
/// table `w` can only be built when the state is loaded.
struct DialectWithAStateTable;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for DialectWithAStateTable {
    fn name(&self) -> &'static str {
        "state-table-test"
    }

    fn catalog(&self) -> &dyn turso_core::Catalog {
        &CatalogWithAStateTable
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl turso_core::dialect::StoredSql for DialectWithAStateTable {
    fn parse_table_sql(
        &self,
        schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        if sql.starts_with("CREATE TABLE w ") && schema.dialect_schema.is_none() {
            return Err(LimboError::InternalError(
                "w is built before the state".into(),
            ));
        }
        turso_sqlite::SqliteDialect.parse_table_sql(schema, sql, root_page)
    }
}

/// The catalog of [`DialectWithAStateTable`]. It stores what SQLite's stores.
struct CatalogWithAStateTable;

#[turso_macros::delegate(to = turso_core::SqliteCatalog)]
impl turso_core::Catalog for CatalogWithAStateTable {
    fn state_tables(&self) -> &'static [&'static str] {
        &["st"]
    }

    fn apply_state_rows(
        &self,
        schema: &mut turso_core::schema::Schema,
        rows: &[SchemaStateRow],
    ) -> Result<()> {
        assert!(rows.iter().all(|row| row.table == "st"));
        schema.dialect_schema = Some(Arc::new(rows.len()));
        Ok(())
    }
}

/// Open and reload build the state tables, give their rows to the dialect, and only then
/// build the other tables. `w` is created before `st`, so creation order is not enough.
#[test]
fn a_load_gives_the_state_rows_to_the_dialect_before_it_builds_other_tables() {
    let open = |builder: crate::common::TempDatabaseBuilder| {
        builder
            .with_dialect(Arc::new(DialectWithAStateTable))
            .build()
    };
    let state_of = |conn: &Arc<Connection>| {
        *conn
            .current_schema()
            .dialect_schema
            .as_ref()
            .expect("the load gave the rows to the dialect")
            .downcast_ref::<usize>()
            .unwrap()
    };
    let db = open(crate::common::TempDatabase::builder());
    let path = db.path.clone();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE w (x)").unwrap();
    conn.execute("CREATE INDEX wi ON w (x)").unwrap();
    conn.execute("CREATE TABLE st (x)").unwrap();
    conn.execute("INSERT INTO st VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO w VALUES (7)").unwrap();

    conn.force_reparse_schema_without_publish().unwrap();
    assert_eq!(state_of(&conn), 2);
    conn.close().unwrap();
    drop(conn);
    drop(db);

    let db = open(crate::common::TempDatabase::builder().with_db_path(&path));
    let conn = db.connect_limbo();
    assert_eq!(state_of(&conn), 2);
    let mut stmt = conn.prepare("SELECT x FROM w WHERE x = 7").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(7)]]
    );
}

/// The typer does not see the engine's own statements, such as the MVCC metadata
/// statements at open, which read the untyped `rowid` of `sqlite_schema`.
#[test]
fn typer_does_not_get_the_statements_of_the_engine() {
    let open = |builder: crate::common::TempDatabaseBuilder| {
        let dialect = Arc::new(typing::TypingDialect::default());
        let db = builder
            .with_dialect(dialect.clone())
            .with_opts(DatabaseOpts::new().with_mvcc(true))
            .build();
        (dialect, db)
    };
    let (dialect, db) = open(crate::common::TempDatabase::builder());
    let path = db.path.clone();
    let conn = db.connect_limbo();
    assert_eq!(dialect.take_log(), [""; 0], "a new file");
    conn.execute("CREATE TABLE t (a INTEGER UNIQUE, b TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'Y')")
        .unwrap();
    conn.close().unwrap();
    drop(conn);
    drop(db);

    // The rows are in the logical log, so the open reads `sqlite_schema` to replay it.
    let (dialect, db) = open(crate::common::TempDatabase::builder().with_db_path(&path));
    let conn = db.connect_limbo();
    assert_eq!(dialect.take_log(), [""; 0], "a file that is opened again");
    assert_eq!(
        typed_rows(&conn, "SELECT a, b FROM t WHERE a = 2"),
        ["2|'Y'"]
    );
    conn.execute("INSERT INTO t VALUES (3, 'z')").unwrap();
    assert_eq!(
        typed_rows(&conn, "SELECT a, b FROM t ORDER BY a"),
        ["1|'x'", "2|'Y'", "3|'z'"]
    );
}

/// [typing::TypingDialect], whose triggers run their commands and then set NEW.a to '7'.
/// No SQL syntax assigns to NEW, so the dialect's trigger compiler adds the assignment.
#[derive(Default)]
struct AssignsNewDialect(typing::TypingDialect);

#[turso_macros::delegate(to = self.0)]
impl Dialect for AssignsNewDialect {
    fn compile_trigger_body(
        &self,
        schema: &turso_core::schema::Schema,
        trigger: &turso_core::schema::Trigger,
        builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        SqliteDialect.compile_trigger_body(schema, trigger, builder)?;
        builder.append_new_row_assignment(
            &turso_core::ast::Name::exact("a".to_string()),
            sqlite_expression("'7'"),
        )
    }
}

/// The expression of the SQLite text `text`, such as `'7'`.
fn sqlite_expression(text: &str) -> Expr {
    let sql = format!("SELECT {text}");
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let Some(Cmd::Stmt(Stmt::Select(select))) = parser.next_cmd().unwrap() else {
        panic!("a SELECT parses to a SELECT");
    };
    let turso_core::ast::OneSelect::Select { mut columns, .. } = select.body.select else {
        panic!("a plain SELECT");
    };
    let turso_core::ast::ResultColumn::Expr(expr, _) = columns.remove(0) else {
        panic!("an expression column");
    };
    *expr
}

/// A typed database with `t(a INTEGER, b TEXT)` and an index on `a`, in [AssignsNewDialect].
fn assigning_db(path: &str) -> Arc<Connection> {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, path, Arc::new(AssignsNewDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
    conn.execute("CREATE INDEX ta ON t (a)").unwrap();
    conn
}

/// A BEFORE INSERT trigger of a typed table sets NEW.a. The typer casts the text '7' to the
/// integer column, so the row stores the integer 7.
#[test]
fn typed_before_insert_trigger_sets_new() {
    let conn = assigning_db("assigns-new-insert.db");
    conn.execute("CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT 1; END")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT a, b FROM t"), ["7|'x'"]);
    assert_eq!(typed_rows(&conn, "SELECT b FROM t WHERE a = 7"), ["'x'"]);
}

/// A BEFORE UPDATE trigger of a typed table sets NEW.a, a column that SET does not change. The
/// UPDATE writes the cast value and changes the index on `a`.
#[test]
fn typed_before_update_trigger_sets_new() {
    let conn = assigning_db("assigns-new-update.db");
    conn.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
    conn.execute("CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN SELECT 1; END")
        .unwrap();
    conn.execute("UPDATE t SET b = 'y'").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT a, b FROM t"), ["7|'y'"]);
    assert_eq!(typed_rows(&conn, "SELECT b FROM t WHERE a = 7"), ["'y'"]);
    assert_eq!(typed_rows(&conn, "SELECT b FROM t WHERE a = 1"), [""; 0]);
}

/// The SQLite dialect, whose triggers also set `NEW.column` to the value of the SQLite text
/// `value`: before their commands when `first` is true, else after them. A dialect writes such
/// an assignment with the builder of the body, as PL/pgSQL `NEW.column := value` does.
struct AssignsDialect {
    column: &'static str,
    value: &'static str,
    first: bool,
}

#[turso_macros::delegate(to = SqliteDialect)]
impl Dialect for AssignsDialect {
    fn compile_trigger_body(
        &self,
        schema: &turso_core::schema::Schema,
        trigger: &turso_core::schema::Trigger,
        builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        let column = turso_core::ast::Name::exact(self.column.to_string());
        if self.first {
            builder.append_new_row_assignment(&column, sqlite_expression(self.value))?;
        }
        SqliteDialect.compile_trigger_body(schema, trigger, builder)?;
        if !self.first {
            builder.append_new_row_assignment(&column, sqlite_expression(self.value))?;
        }
        Ok(())
    }
}

/// An assignment makes the statement that fires the trigger need a statement journal only
/// when its value can abort, as a SELECT does. Each part of the body counts, before and after
/// the commands of the trigger. `t` has no constraints, so the trigger decides.
#[test]
fn assignment_decides_statement_journal() {
    for (value, first, commands, can_abort) in [
        ("NEW.a * 10", true, "SELECT 1;", false),
        ("abs(NEW.a)", true, "SELECT 1;", true),
        ("abs(NEW.a)", false, "SELECT 1;", true),
        ("1", true, "INSERT INTO log VALUES (NEW.a);", false),
        ("1", true, "INSERT INTO strict_log VALUES (NEW.a);", true),
        ("1", false, "INSERT INTO strict_log VALUES (NEW.a);", true),
        ("abs(NEW.a)", true, "INSERT INTO log VALUES (NEW.a);", true),
    ] {
        let db = crate::common::TempDatabase::builder()
            .with_dialect(Arc::new(AssignsDialect {
                column: "b",
                value,
                first,
            }))
            .build();
        let conn = db.connect_limbo();
        conn.execute(format!(
            "CREATE TABLE t(a, b);
             CREATE TABLE log(x);
             CREATE TABLE strict_log(x NOT NULL);
             CREATE TRIGGER tr BEFORE INSERT ON t BEGIN {commands} END;"
        ))
        .unwrap();
        assert_eq!(
            crate::stmt_journal::needs_stmt_journal(&conn, "INSERT INTO t VALUES (1, 2), (3, 4)"),
            can_abort,
            "NEW.b := {value}, first: {first}, commands: {commands}"
        );
    }
}

/// The builder refuses an assignment that core cannot run: in an AFTER or a DELETE trigger, to
/// the rowid, and to a column that the table does not have. The statement that fires the
/// trigger fails before it changes a row.
#[test]
fn trigger_body_refuses_unsupported_assignments() {
    let not_before = "only a BEFORE INSERT or UPDATE trigger can set NEW.a";
    let rowid = "a trigger cannot set the rowid NEW.id";
    for (column, trigger, statement, message) in [
        (
            "a",
            "AFTER INSERT",
            "INSERT INTO t(a) VALUES (1)",
            not_before,
        ),
        ("a", "AFTER UPDATE", "UPDATE t SET a = 1", not_before),
        ("a", "BEFORE DELETE", "DELETE FROM t", not_before),
        ("id", "BEFORE INSERT", "INSERT INTO t(a) VALUES (1)", rowid),
        ("id", "BEFORE UPDATE", "UPDATE t SET a = 1", rowid),
        (
            "nope",
            "BEFORE INSERT",
            "INSERT INTO t(a) VALUES (1)",
            "no such column: NEW.nope",
        ),
    ] {
        let db = crate::common::TempDatabase::builder()
            .with_dialect(Arc::new(AssignsDialect {
                column,
                value: "1",
                first: true,
            }))
            .build();
        let conn = db.connect_limbo();
        conn.execute(format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a);
             INSERT INTO t(a) VALUES (0);
             CREATE TRIGGER tr {trigger} ON t BEGIN SELECT 1; END;"
        ))
        .unwrap();
        let error = typed_error(&conn, statement).to_string();
        assert!(error.contains(message), "{trigger}: {statement}: {error}");
        assert_eq!(
            typed_rows(&conn, "SELECT id, a FROM t"),
            ["1|0"],
            "{trigger}"
        );
    }
}

/// Change data capture records the value that an assignment sets as a change of its column,
/// also when SET does not change the column.
#[test]
fn change_data_capture_records_assigned_column() {
    let db = crate::common::TempDatabase::builder()
        .with_dialect(Arc::new(AssignsDialect {
            column: "b",
            value: "NEW.a * 10",
            first: true,
        }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         INSERT INTO t VALUES (1, 0);
         CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN SELECT 1; END;
         PRAGMA capture_data_changes_conn('full');
         UPDATE t SET a = 2;",
    )
    .unwrap();
    assert_eq!(
        typed_rows(
            &conn,
            "SELECT bin_record_json_object(table_columns_json_array('t'), after), \
                    bin_record_json_object('[\"a_changed\", \"b_changed\", \"a\", \"b\"]', updates) \
             FROM turso_cdc WHERE change_type = 0"
        ),
        [r#"'{"a":2,"b":20}'|'{"a_changed":1,"b_changed":1,"a":2,"b":20}'"#]
    );
}

/// The SQLite dialect, whose triggers run the SQLite statement in the field in place of their
/// commands.
struct RunsStatementDialect(&'static str);

#[turso_macros::delegate(to = SqliteDialect)]
impl Dialect for RunsStatementDialect {
    fn compile_trigger_body(
        &self,
        _schema: &turso_core::schema::Schema,
        _trigger: &turso_core::schema::Trigger,
        builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        let mut parser = turso_parser::parser::Parser::new(self.0.as_bytes());
        let Some(Cmd::Stmt(statement)) = parser.next_cmd()? else {
            panic!("{} is a statement", self.0);
        };
        builder.append_statement(Box::new(statement))
    }
}

/// A trigger body runs only INSERT, UPDATE, DELETE and SELECT. The grammar of SQLite keeps the
/// other statements out of a trigger, but a dialect can give one to the body.
#[test]
fn trigger_body_runs_only_insert_update_delete_and_select() {
    for statement in [
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT s",
        "RELEASE s",
        "VACUUM",
        "DROP TRIGGER tr",
        "CREATE TABLE u(b)",
        "PRAGMA user_version = 1",
    ] {
        let db = crate::common::TempDatabase::builder()
            .with_dialect(Arc::new(RunsStatementDialect(statement)))
            .build();
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a); CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT 1; END;",
        )
        .unwrap();
        let message = conn
            .execute("INSERT INTO t VALUES (1)")
            .expect_err(statement)
            .to_string();
        assert!(
            message.contains(
                "a trigger body can run only INSERT, UPDATE, DELETE and SELECT statements"
            ),
            "{statement}: {message}"
        );
    }
}

/// A typed statement names each of its result columns. The body of a trigger reads NEW.b in
/// a subquery as a parameter, and the subquery names its column by the name as written.
#[test]
fn typed_trigger_body_names_a_column_that_reads_new() {
    let conn = assigning_db("names-a-column-of-new.db");
    conn.execute("CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT (SELECT NEW.b); END")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT a, b FROM t"), ["7|'x'"]);
}

/// The SQLite dialect, whose triggers run a body that the operations of the builder for
/// branches and errors write, in place of their commands. The PostgreSQL frontend writes these
/// operations only with a typer, so SQL does not reach them without one. The body of the
/// trigger `after_end` appends a statement after the end of its code.
struct BodyOperationsDialect;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for BodyOperationsDialect {
    fn compile_trigger_body(
        &self,
        _schema: &turso_core::schema::Schema,
        trigger: &turso_core::schema::Trigger,
        builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        use turso_core::trigger_body::TriggerBodyBuilder;
        if trigger.name == "after_end" {
            builder.append_skip_row();
            return builder.append_statement(statement("INSERT INTO log VALUES ('never')"));
        }
        type Branch = Box<dyn FnOnce(&mut TriggerBodyBuilder<'_>) -> Result<()>>;
        let log_a: Branch = Box::new(|builder| {
            builder.append_statement(statement("INSERT INTO log VALUES ('true ' || NEW.a)"))
        });
        let keep_row: Branch = Box::new(|builder| {
            builder.append_return();
            Ok(())
        });
        let branches = [
            (sqlite_expression("NEW.a"), log_a),
            (sqlite_expression("NEW.b = 'r'"), keep_row),
        ];
        builder.append_if(branches, |builder| {
            builder.append_statement(statement("INSERT INTO log VALUES ('before the error')"))?;
            builder.append_error(
                BodyTestTemplate,
                vec![sqlite_expression("NEW.a"), sqlite_expression("NEW.b")],
            )
        })?;
        // The first branch does not end, so the code goes on after the branches.
        builder.append_statement(statement("INSERT INTO log VALUES ('after')"))
    }
}

/// The error that a trigger body of [BodyOperationsDialect] raises, with the texts of its values.
#[derive(Debug, Clone, PartialEq)]
struct BodyTestError(Vec<Option<String>>);

impl std::fmt::Display for BodyTestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for BodyTestError {}

impl DialectErrorType for BodyTestError {}

#[derive(Debug)]
struct BodyTestTemplate;

impl turso_core::DialectErrorTemplate for BodyTestTemplate {
    fn fill(&self, values: &[turso_core::Register]) -> turso_core::DialectError {
        let text = |value: &turso_core::Register| match value.get_value() {
            Value::Null => None,
            value => Some(value.to_string()),
        };
        BodyTestError(values.iter().map(text).collect()).into()
    }
}

/// The statement `sql`, as the SQLite parser reads it.
fn statement(sql: &str) -> Box<Stmt> {
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let Some(Cmd::Stmt(statement)) = parser.next_cmd().unwrap() else {
        panic!("{sql} is a statement");
    };
    Box::new(statement)
}

/// A database in [BodyOperationsDialect] with the tables `t(a, b)` and `log(line)`, and the
/// BEFORE INSERT trigger `trigger` on `t`.
fn body_operations_db(path: &str, trigger: &str) -> Arc<Connection> {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, path, Arc::new(BodyOperationsDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (a, b)").unwrap();
    conn.execute("CREATE TABLE log (line)").unwrap();
    conn.execute(format!(
        "CREATE TRIGGER {trigger} BEFORE INSERT ON t BEGIN SELECT 1; END"
    ))
    .unwrap();
    conn
}

/// Without a typer, a branch of a trigger body tests its condition as SQLite tests a value, and
/// an error shows each value as it is stored. A branch that returns skips the code after the
/// branches. A statement that fails with the error keeps none of its changes, also in a
/// transaction that goes on after it.
#[test]
fn untyped_branches_and_errors_of_a_trigger_body() {
    let conn = body_operations_db("untyped-branches.db", "branches");
    let error = |sql: &str| match conn.execute(sql) {
        Err(LimboError::Dialect(error)) => BodyTestError::decode(&error).clone(),
        other => panic!("{sql}: {other:?}"),
    };
    let filled =
        |a: Option<&str>, b: &str| BodyTestError(vec![a.map(str::to_string), Some(b.to_string())]);
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'x')").unwrap();
    conn.execute("INSERT INTO t VALUES (0, 'r')").unwrap();
    assert_eq!(
        error("INSERT INTO t VALUES (3, 'y'), (0, 'z')"),
        filled(Some("0"), "z")
    );
    assert_eq!(error("INSERT INTO t VALUES (NULL, 'z')"), filled(None, "z"));
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        first_column(&conn, "SELECT a FROM t ORDER BY a"),
        [Value::from_i64(0), Value::from_i64(2)]
    );
    assert_eq!(
        first_column(&conn, "SELECT line FROM log"),
        [Value::build_text("true 2"), Value::build_text("after")]
    );
}

#[test]
#[should_panic(expected = "after the end of the code of its body")]
fn an_operation_after_the_end_of_a_trigger_body_panics() {
    let conn = body_operations_db("after-end.db", "after_end");
    let _ = conn.execute("INSERT INTO t VALUES (1, 'x')");
}

/// [typing::TypingDialect], whose triggers run a body with the integer variables `v` and `w`,
/// which the operations of the builder for variables write in place of the commands of the
/// trigger:
///
/// ```text
/// v := NEW.a;
/// IF 1 < NEW.a THEN w := v + 10; END IF;
/// NEW.b := (SELECT u.c FROM u WHERE u.a = v);
/// INSERT INTO log VALUES (v, w);
/// ```
#[derive(Default)]
struct VariablesDialect(typing::TypingDialect);

#[turso_macros::delegate(to = self.0)]
impl Dialect for VariablesDialect {
    fn compile_trigger_body(
        &self,
        _schema: &turso_core::schema::Schema,
        _trigger: &turso_core::schema::Trigger,
        builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        use turso_core::ast::{
            CollationId, DialectType, InsertBody, OneSelect, Operator, ValueType,
        };
        let int = ValueType {
            ty: DialectType::plain(typing::INT),
            collation: CollationId::NONE,
        };
        let v = builder.declare_variable("v", int);
        let w = builder.declare_variable("w", int);
        builder.append_variable_assignment(v, sqlite_expression("NEW.a"))?;
        let v_plus_ten = Expr::Binary(
            Box::new(builder.variable(v)),
            Operator::Add,
            Box::new(sqlite_expression("10")),
        );
        builder.append_if(
            [(
                sqlite_expression("1 < NEW.a"),
                |builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>| {
                    builder.append_variable_assignment(w, v_plus_ten)
                },
            )],
            |_| Ok(()),
        )?;
        let mut lookup = sqlite_expression("(SELECT u.c FROM u WHERE u.a = 0)");
        let Expr::Subquery(select) = &mut lookup else {
            panic!("a subquery");
        };
        let OneSelect::Select {
            where_clause: Some(condition),
            ..
        } = &mut select.body.select
        else {
            panic!("a SELECT with WHERE");
        };
        let Expr::Binary(_, _, key) = condition.as_mut() else {
            panic!("a comparison");
        };
        **key = builder.variable(v);
        builder
            .append_new_row_assignment(&turso_core::ast::Name::exact("b".to_string()), lookup)?;
        let mut insert = statement("INSERT INTO log VALUES (0, 0)");
        let Stmt::Insert {
            body: InsertBody::Select(values, _),
            ..
        } = insert.as_mut()
        else {
            panic!("an INSERT of VALUES");
        };
        let OneSelect::Values(rows) = &mut values.body.select else {
            panic!("VALUES");
        };
        *rows[0][0] = builder.variable(v);
        *rows[0][1] = builder.variable(w);
        builder.append_statement(insert)
    }
}

/// A variable of a trigger body holds the value of its last assignment for the row: also in a
/// subquery, in the scan of a table and in a later statement after an assignment in a branch.
/// It holds NULL each time the body starts, so `w` is NULL for the row 1, also after the row 2
/// assigned it.
#[test]
fn variables_of_a_trigger_body() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(
        &io,
        "body-variables.db",
        Arc::new(VariablesDialect::default()),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
    conn.execute("CREATE TABLE u (a INTEGER, c TEXT)").unwrap();
    conn.execute("CREATE TABLE log (v INTEGER, w INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO u VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        .unwrap();
    conn.execute("CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT 1; END")
        .unwrap();
    conn.execute("INSERT INTO t (a) VALUES (2), (1), (3)")
        .unwrap();
    assert_eq!(
        typed_rows(&conn, "SELECT a, b FROM t ORDER BY a"),
        ["1|'one'", "2|'two'", "3|'three'"]
    );
    assert_eq!(
        typed_rows(&conn, "SELECT v, w FROM log ORDER BY rowid"),
        ["2|12", "1|NULL", "3|13"]
    );
}

/// Each statement gives the same rows when its operators are [turso_core::ast::Unresolved]
/// nodes, as a PostgreSQL parser writes them, and when they are SQLite's `Expr::Binary` nodes.
#[test]
fn unresolved_operators_give_the_rows_of_binary_operators() {
    let open = |path: &str, dialect: Arc<dyn Dialect>| {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = open_db(&io, path, dialect).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'x'), (4, NULL)")
            .unwrap();
        conn.execute("CREATE TABLE u (a INTEGER, c TEXT)").unwrap();
        conn.execute("INSERT INTO u VALUES (1, 'p'), (2, 'q'), (4, 'r')")
            .unwrap();
        (db, conn)
    };
    let (_binary_db, binary) = open(
        "binary-operators.db",
        Arc::new(typing::TypingDialect::default()),
    );
    let dialect = Arc::new(UnresolvedOperatorsDialect {
        inner: typing::TypingDialect::default(),
    });
    let (_unresolved_db, unresolved) = open("unresolved-operators.db", dialect.clone());
    for (sql, rows) in [
        // A column of a joined table, in WHERE and in ORDER BY.
        (
            "SELECT t.a, u.c FROM t JOIN u ON t.a = u.a WHERE t.a + u.a < 5 ORDER BY u.a + t.a",
            &["1|'p'", "2|'q'"][..],
        ),
        // A column of the outer query in a correlated scalar subquery, in the select list.
        (
            "SELECT a, (SELECT u.c FROM u WHERE u.a = t.a + 1) || '!' FROM t ORDER BY a",
            &["1|'q!'", "2|NULL", "3|'r!'", "4|NULL"],
        ),
        // A correlated scalar subquery under an operator in WHERE.
        (
            "SELECT a FROM t WHERE (SELECT count(*) FROM u WHERE u.a < t.a) = 2",
            &["3", "4"],
        ),
        // The same expression in GROUP BY, in the select list and in ORDER BY. The test
        // dialect sorts text in reverse.
        (
            "SELECT b || '!', count(*) FROM t GROUP BY b || '!' ORDER BY b || '!'",
            &["NULL|1", "'y!'|1", "'x!'|2"],
        ),
    ] {
        dialect.inner.take_log();
        let actual = typed_rows(&unresolved, sql);
        let log = dialect.inner.take_log();
        assert!(
            log.iter().any(|line| line == "type_node Unresolved"),
            "{sql}: {log:?}"
        );
        assert!(
            !log.iter().any(|line| line == "type_node Binary"),
            "{sql}: {log:?}"
        );
        assert_eq!(actual, typed_rows(&binary, sql), "{sql}");
        assert_eq!(actual, rows, "{sql}");
    }
}

/// The typed test dialect. Its parser writes each operator of a SELECT that the typer has as an
/// [turso_core::ast::Unresolved::Operator], also in subqueries.
struct UnresolvedOperatorsDialect {
    inner: typing::TypingDialect,
}

#[turso_macros::delegate(to = self.inner)]
impl Dialect for UnresolvedOperatorsDialect {
    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        let (mut cmd, offset) = self.inner.parse(sql)?;
        if let Some(Cmd::Stmt(Stmt::Select(select))) = &mut cmd {
            unresolve_operators(select)?;
        }
        Ok((cmd, offset))
    }
}

fn unresolve_operators(select: &mut turso_core::ast::Select) -> Result<()> {
    use turso_core::ast::{OperatorName, Unresolved};
    turso_core::rewrite_select_expressions(select, &mut |node| {
        match node {
            // AND, OR and IS are not operators in PostgreSQL, so they stay binary nodes.
            Expr::Binary(_, operator, _) => {
                if let Some(name) = typing::operator_name(*operator) {
                    let Expr::Binary(left, _, right) = std::mem::take(node) else {
                        unreachable!("the node is a binary operator");
                    };
                    *node = Expr::Unresolved(Box::new(Unresolved::Operator {
                        name: OperatorName::unqualified(name),
                        left: Some(*left),
                        right: *right,
                    }));
                }
            }
            // The walk does not enter subqueries.
            Expr::Subquery(select) | Expr::Exists(select) | Expr::InSelect { rhs: select, .. } => {
                unresolve_operators(select)?
            }
            _ => {}
        }
        Ok(())
    })
}
