use std::sync::Arc;
use turso_core::ast::Cmd;
use turso_core::ast::CreateTableBody;
use turso_core::ast::Expr;
use turso_core::ast::QualifiedName;
use turso_core::ast::Stmt;
use turso_core::dialect::*;
use turso_core::function::ScalarFunc;
use turso_core::io::PlatformIO;
use turso_core::native_ext::VirtualTable;
use turso_core::native_ext::VirtualTableCursor;
use turso_core::native_ext::VirtualTableModule;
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

/// The keyword of [TestDialect] that stands for a value.
const TEST_KEYWORD: &str = "TEST_ANSWER";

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
    fn is_value_keyword(&self, word: &str) -> bool {
        word == TEST_KEYWORD
    }

    /// A cast of a number to INTEGER.
    fn is_constant_that_cannot_fail(&self, expr: &turso_core::ast::Expr) -> bool {
        use turso_core::ast::Literal;
        let Expr::Cast {
            expr,
            type_name: Some(type_name),
        } = expr
        else {
            return false;
        };
        type_name.name.eq_ignore_ascii_case("INTEGER")
            && matches!(&**expr, Expr::Literal(Literal::Numeric(_)))
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        use turso_core::ast::Expr;
        match expr {
            // This dialect's typed nodes are all integers.
            Expr::TypedConst { .. } | Expr::TypedCall { .. } => {
                turso_core::dialect::ExprType::Builtin(turso_core::dialect::BuiltinType::Integer)
            }
            _ => turso_sqlite::sqlite_type_of(expr, typer),
        }
    }

    fn name(&self) -> &'static str {
        "test"
    }

    fn typing(&self) -> &dyn DialectTyping {
        self
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        self.statement_parse_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(sql) = sql.strip_prefix("test: ") {
            let (cmd, offset) = SqliteDialect.parse_internal(sql)?;
            Ok((cmd, "test: ".len() + offset))
        } else {
            let (mut cmd, offset) = SqliteDialect.parse_internal(sql)?;
            // TEST_ANSWER is a keyword of this dialect. In a SELECT, the
            // unquoted word becomes a keyword literal.
            if let Some(Cmd::Stmt(Stmt::Select(select))) = &mut cmd {
                turso_core::rewrite_select_expressions(select, &mut |expr| {
                    turso_core::walk_expr_mut(expr, &mut |node| {
                        if matches!(node, turso_core::ast::Expr::Id(name)
                            if !name.quoted() && name.as_str().eq_ignore_ascii_case(TEST_KEYWORD))
                        {
                            *node = turso_core::ast::Expr::Literal(
                                turso_core::ast::Literal::Keyword(TEST_KEYWORD.to_string()),
                            );
                        }
                        Ok(turso_core::WalkControl::Continue)
                    })?;
                    Ok(())
                })?;
            }
            Ok((cmd, offset))
        }
    }

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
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

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        if name.eq_ignore_ascii_case("nvl") {
            return turso_core::dialect::resolve_builtin_function("coalesce", arg_count);
        }
        if name.eq_ignore_ascii_case("test_add_one") && arg_count == 1 {
            return Ok(Some(Func::Dialect("test_add_one".to_string())));
        }
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }

    fn resolve_sql_function(
        &self,
        _scope: &FunctionScope<'_>,
        name: &str,
        argument_count: usize,
        _argument_types: Option<&dyn Fn() -> Vec<turso_core::dialect::OperandType>>,
    ) -> Result<SqlFunctionLookup> {
        use turso_core::ast::{Literal, Name, Operator, Parameter};

        if argument_count != 1 {
            return Ok(SqlFunctionLookup::None);
        }
        let parameter = || {
            Box::new(Expr::Parameter(Parameter::indexed(
                std::num::NonZeroU32::new(1).unwrap(),
            )))
        };
        let two = || Box::new(Expr::Literal(Literal::Numeric("2".to_string())));
        let call_again = |name: &str| Expr::FunctionCall {
            name: Name::exact(name.to_string()),
            distinctness: None,
            args: vec![parameter()],
            order_by: Vec::new(),
            within_group: Vec::new(),
            filter_over: turso_core::ast::FunctionTail {
                filter_clause: None,
                over_clause: None,
            },
            schema_expr: Default::default(),
        };
        let body = match name.to_ascii_lowercase().as_str() {
            // Reads its parameter once.
            "test_twice" => Expr::Binary(parameter(), Operator::Multiply, two()),
            // Reads its parameter twice.
            "test_square" => Expr::Binary(parameter(), Operator::Multiply, parameter()),
            // Does not read its parameter.
            "test_two" => *two(),
            // Calls a function that returns another value each time.
            "test_dice" => Expr::Binary(
                parameter(),
                Operator::Multiply,
                Box::new(Expr::FunctionCall {
                    name: Name::exact("random".to_string()),
                    distinctness: None,
                    args: Vec::new(),
                    order_by: Vec::new(),
                    within_group: Vec::new(),
                    filter_over: turso_core::ast::FunctionTail {
                        filter_clause: None,
                        over_clause: None,
                    },
                    schema_expr: Default::default(),
                }),
            ),
            "test_forever" => call_again("test_forever"),
            // Calls an aggregate.
            "test_sum" => Expr::FunctionCall {
                name: Name::exact("sum".to_string()),
                distinctness: None,
                args: vec![parameter()],
                order_by: Vec::new(),
                within_group: Vec::new(),
                filter_over: turso_core::ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
                schema_expr: Default::default(),
            },
            // 40 calls of abs, each one the argument of the one before it.
            "test_deep" => (0..40).fold(*parameter(), |inner, _| Expr::FunctionCall {
                name: Name::exact("abs".to_string()),
                distinctness: None,
                args: vec![Box::new(inner)],
                order_by: Vec::new(),
                within_group: Vec::new(),
                filter_over: turso_core::ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
                schema_expr: Default::default(),
            }),
            // Calls itself twice, so each level doubles the calls.
            "test_fork" => Expr::Binary(
                Box::new(call_again("test_fork")),
                Operator::Add,
                Box::new(call_again("test_fork")),
            ),
            _ => return Ok(SqlFunctionLookup::None),
        };
        Ok(SqlFunctionLookup::Found(SqlFunction {
            qualified_name: name.to_string(),
            return_type: turso_core::ast::Type {
                namespace: None,
                name: "INTEGER".to_string(),
                size: None,
                array_dimensions: 0,
            },
            body,
        }))
    }

    fn exec_scalar_function(
        &self,
        _conn: &Connection,
        name: &str,
        args: &[Value],
    ) -> Result<Value> {
        if name == TEST_KEYWORD {
            assert!(args.is_empty());
            return Ok(Value::Numeric(Numeric::Integer(42)));
        }
        assert_eq!(name, "test_add_one");
        let Value::Numeric(Numeric::Integer(v)) = args[0] else {
            return Err(LimboError::InvalidArgument(
                "test_add_one expects an integer".to_string(),
            ));
        };
        Ok(Value::Numeric(Numeric::Integer(v + 1)))
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        let test_max = turso_core::function::ExternalFunc::new_native_scalar(
            "test_max".to_string(),
            turso_core::native_ext::FunctionArity::Exact(2),
            true,
            TestMax,
        )
        .unwrap();
        options
            .native_module(
                "test_catalog",
                VTabKind::TableValuedFunction,
                TestCatalogTable,
            )
            .extension_function_by_id(TestDialect::MAX, test_max)
    }
}

impl DialectTyping for TestDialect {
    /// Types each `column + literal` on an INT column, in any part of `expr`,
    /// as a call of [TestDialect::MAX], and each `column - literal` as a call
    /// of [TestDialect::UNREGISTERED]. Leaves everything else to SQLite.
    fn type_expr(
        &self,
        expr: &mut turso_core::ast::Expr,
        context: &dyn turso_core::ast::TypingContext,
    ) -> turso_core::Result<()> {
        use turso_core::ast::{Expr, Operator};
        turso_core::walk_expr_mut(expr, &mut |expr| {
            let Expr::Binary(left, op, right) = expr else {
                return Ok(turso_core::WalkControl::Continue);
            };
            let function = match op {
                Operator::Add => TestDialect::MAX,
                Operator::Subtract => TestDialect::UNREGISTERED,
                _ => return Ok(turso_core::WalkControl::Continue),
            };
            let (Expr::Column { table, column, .. }, Expr::Literal(value)) = (&**left, &**right)
            else {
                return Ok(turso_core::WalkControl::Continue);
            };
            let ty = TestDialect::TYPED;
            if context.column_type(*table, *column) != Some(ty)
                || !context.has_function(function, 2)
            {
                return Ok(turso_core::WalkControl::Continue);
            }
            let constant = Expr::TypedConst {
                value: value.clone(),
                ty,
            };
            *expr = Expr::TypedCall {
                function,
                args: vec![left.clone(), Box::new(constant)],
                result: ty.id,
                comparison: None,
            };
            Ok(turso_core::WalkControl::SkipChildren)
        })?;
        Ok(())
    }

    fn function(&self, function: turso_core::ast::FunctionId) -> FunctionInfo {
        assert_eq!(function, TestDialect::MAX);
        FunctionInfo {
            strict: true,
            volatility: Volatility::Immutable,
            leakproof: false,
        }
    }

    fn untyped(&self, _part: Untyped) -> Result<()> {
        Ok(())
    }

    fn declared_type(&self, name: &str) -> Option<turso_core::ast::DialectType> {
        name.eq_ignore_ascii_case("INT")
            .then_some(TestDialect::TYPED)
    }

    fn can_be_rowid_alias(&self, ty: &turso_core::ast::Type) -> bool {
        !ty.is_array() && ty.name.eq_ignore_ascii_case("INTEGER")
    }

    /// The dialect has one type, so it is the common type of any inputs.
    fn common_type(
        &self,
        inputs: &[turso_core::ast::DialectType],
    ) -> Option<turso_core::ast::DialectType> {
        assert!(inputs.iter().all(|ty| *ty == TestDialect::TYPED));
        Some(TestDialect::TYPED)
    }

    /// The dialect has one type, so a conversion changes nothing.
    fn coerce(
        &self,
        expr: &turso_core::ast::Expr,
        from: turso_core::ast::DialectType,
        to: turso_core::ast::DialectType,
        _context: turso_core::dialect::CastContext,
        _engine: &dyn turso_core::ast::TypingContext,
    ) -> Option<turso_core::ast::Expr> {
        assert!(from == TestDialect::TYPED && to == TestDialect::TYPED);
        Some(expr.clone())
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

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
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

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        turso_core::dialect::resolve_builtin_function(name, arg_count)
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

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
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

    fn resolve_function(&self, _name: &str, _arg_count: usize) -> Result<Option<Func>> {
        Ok(None)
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

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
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

/// A dialect that is SQLite's but has no `-` and no `<` for a text operand,
/// and reads a string literal next to an integer as an integer.
struct NoMinusForTextDialect;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for NoMinusForTextDialect {
    fn name(&self) -> &'static str {
        "no-minus-for-text"
    }

    fn requires_custom_types(&self) -> bool {
        true
    }

    fn schema_builder(
        &self,
        enable_custom_types: bool,
    ) -> Result<turso_core::schema::SchemaBuilder> {
        turso_core::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)?
            .builtin_type(&Loud)
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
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

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }

    fn choose_list_operator(
        &self,
        _op: &str,
        operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<OperatorChoice>> {
        let values = operands().len() - 1;
        if values > 1 {
            return Err(LimboError::ParseError(format!(
                "no IN list of {values} values"
            )));
        }
        Ok(None)
    }

    fn choose_common_type(
        &self,
        _construct: &str,
        inputs: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<turso_core::ast::Type>> {
        let has_integer = inputs().iter().any(|result| {
            matches!(
                result,
                OperandType::Engine {
                    ty: EngineType::Integer,
                    ..
                }
            )
        });
        Ok(has_integer.then(|| turso_core::ast::Type {
            namespace: None,
            name: "REAL".to_string(),
            size: None,
            array_dimensions: 0,
        }))
    }

    fn choose_function(
        &self,
        name: &str,
        _windowed: bool,
        args: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<FunctionChoice> {
        let args = args();
        let is_integer = |arg: &OperandType| {
            matches!(
                arg,
                OperandType::Engine {
                    ty: EngineType::Integer,
                    ..
                }
            )
        };
        let is_text = |arg: &OperandType| {
            matches!(
                arg,
                OperandType::Engine {
                    ty: EngineType::Text,
                    ..
                }
            )
        };
        match name.to_ascii_lowercase().as_str() {
            "lower" if args.iter().any(is_integer) => Ok(FunctionChoice::Chosen(ChosenFunction {
                function: None,
                cast_args: vec![Some(turso_core::ast::Type {
                    namespace: None,
                    name: "REAL".to_string(),
                    size: None,
                    array_dimensions: 0,
                })],
                cast_result: None,
            })),
            "upper" if args.iter().any(is_integer) => Ok(FunctionChoice::Chosen(ChosenFunction {
                function: Some("typeof".to_string()),
                cast_args: vec![],
                cast_result: Some(turso_core::ast::Type {
                    namespace: None,
                    name: "BLOB".to_string(),
                    size: None,
                    array_dimensions: 0,
                }),
            })),
            "abs" if args.iter().any(is_integer) => Ok(FunctionChoice::Chosen(ChosenFunction {
                function: None,
                cast_args: vec![],
                cast_result: Some(turso_core::ast::Type {
                    namespace: None,
                    name: "REAL".to_string(),
                    size: None,
                    array_dimensions: 0,
                }),
            })),
            "trim" if args.iter().any(is_text) => Err(LimboError::ParseError(
                "no function trim for text".to_string(),
            )),
            _ => Ok(FunctionChoice::LeftToTheEngine),
        }
    }

    fn choose_operator(
        &self,
        op: &str,
        operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<OperatorChoice> {
        let operands = operands();
        let type_names: Vec<String> = operands
            .iter()
            .map(|operand| match operand {
                OperandType::Registered(ty) => ty.name.to_ascii_lowercase(),
                OperandType::Enum(ty) => format!("enum {}", ty.name.to_ascii_lowercase()),
                OperandType::Engine { ty, .. } => ty.sql_name().to_ascii_lowercase(),
                OperandType::StringLiteral(_) => "literal".to_string(),
                OperandType::Untyped => "untyped".to_string(),
                OperandType::Record => "record".to_string(),
                OperandType::Unnamed => "unnamed".to_string(),
                OperandType::Null => "null".to_string(),
            })
            .collect();
        if op == "=" && type_names.iter().any(|name| name.starts_with("enum ")) {
            return Err(LimboError::ParseError(format!(
                "no operator = for {}",
                type_names.join(" and ")
            )));
        }
        if matches!(op, "-" | "<") && type_names.iter().any(|name| name == "text") {
            return Err(LimboError::ParseError(format!(
                "no operator {op} for {}",
                type_names.join(" and ")
            )));
        }
        let has_integer = operands.iter().any(|operand| {
            matches!(
                operand,
                OperandType::Engine {
                    ty: EngineType::Integer,
                    ..
                }
            )
        });
        let integer = turso_core::ast::Type {
            namespace: None,
            name: "INTEGER".to_string(),
            size: None,
            array_dimensions: 0,
        };
        Ok(if has_integer {
            OperatorChoice::Chosen(ChosenOperator {
                id: 0,
                operands: vec![integer; operands.len()],
                cast_operands: vec![],
                function: None,
            })
        } else {
            OperatorChoice::LeftToTheEngine
        })
    }
}

#[test]
fn dialect_chooses_the_values_of_an_in_list_that_read_no_column_together() {
    let options = OpenOptions::new(Arc::new(NoMinusForTextDialect));
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (s TEXT, i INTEGER) STRICT")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('5', 7)").unwrap();

    let error = |sql: &str| conn.prepare(sql).err().map(|error| error.to_string());
    for sql in [
        "SELECT i IN (1, 2) FROM t",
        "SELECT i IN (s, 1, 2) FROM t",
        "SELECT i NOT IN (1, 2, 3) FROM t",
    ] {
        let error = error(sql).unwrap_or_else(|| panic!("{sql} did not fail"));
        assert!(error.contains("no IN list of"), "{sql}: {error}");
    }
    for sql in ["SELECT i IN (1) FROM t", "SELECT i IN (s, 7) FROM t"] {
        assert!(error(sql).is_none(), "{sql}");
    }
    conn.close().unwrap();
}

#[test]
fn dialect_is_told_that_an_operand_is_an_enum() {
    let options = OpenOptions::new(Arc::new(NoMinusForTextDialect));
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    conn.execute("CREATE TABLE t (m mood, n INTEGER) STRICT")
        .unwrap();

    let error = conn.prepare("SELECT m FROM t WHERE m = 'sad'").err();
    assert!(
        error.as_ref().is_some_and(|error| error
            .to_string()
            .contains("no operator = for enum mood and literal")),
        "{error:?}"
    );
    conn.prepare("SELECT n FROM t WHERE n = 1").unwrap();
}

#[test]
fn dialect_refuses_an_operator_by_the_types_of_its_operands() {
    let options = OpenOptions::new(Arc::new(NoMinusForTextDialect));
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (s TEXT, i INTEGER) STRICT")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('5', 7)").unwrap();

    let error = |sql: &str| conn.prepare(sql).err().map(|error| error.to_string());
    for (sql, message) in [
        ("SELECT s - 1 FROM t", "no operator - for text and integer"),
        ("SELECT 1 - s FROM t", "no operator - for integer and text"),
        ("SELECT -s FROM t", "no operator - for text"),
        (
            "SELECT s - 'a' FROM t",
            "no operator - for text and literal",
        ),
        ("SELECT s < 1 FROM t", "no operator < for text and integer"),
        (
            "SELECT (i, s) < (1, 1) FROM t",
            "no operator < for text and integer",
        ),
        (
            "SELECT 1 FROM t WHERE 0 AND i < s",
            "no operator < for integer and text",
        ),
    ] {
        let error = error(sql).unwrap_or_else(|| panic!("{sql} did not fail"));
        assert!(error.contains(message), "{sql}: {error}");
    }

    let rows = conn
        .prepare("SELECT i - 1, -i, i < 1, s + 1, s > 1, 7 = '7', i IN ('7') FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::from_i64(6),
            Value::from_i64(-7),
            Value::from_i64(0),
            Value::from_i64(6),
            Value::from_i64(1),
            Value::from_i64(1),
            Value::from_i64(1),
        ]]
    );
    conn.close().unwrap();
}

#[test]
fn dialect_chooses_a_function_by_the_types_of_its_arguments() {
    let options = OpenOptions::new(Arc::new(NoMinusForTextDialect))
        .db_opts(DatabaseOpts::new().with_custom_types(true));
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (s TEXT, i INTEGER) STRICT")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('Ab', 7)").unwrap();

    let error = conn
        .prepare("SELECT trim(s) FROM t")
        .err()
        .map(|error| error.to_string())
        .expect("the dialect refuses trim of a text");
    assert!(error.contains("no function trim for text"), "{error}");

    // The dialect casts a CASE whose results have an integer to a REAL.
    let rows = conn
        .prepare("SELECT CASE WHEN i > 0 THEN i ELSE 0 END, CASE WHEN i > 0 THEN s END FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![Value::from_f64(7.0), Value::build_text("Ab")]]
    );

    // The dialect casts the argument of lower, replaces upper by typeof and
    // casts its result to a BLOB, and casts the result of abs, which keeps
    // its name. It leaves the calls whose arguments it does not choose on.
    let rows = conn
        .prepare("SELECT lower(i), upper(i), lower(s), upper(s), trim(i), abs(i) FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::build_text("7.0"),
            turso_core::types::value_blob_from_slice(b"integer")
                .map(Value::from_blob)
                .expect(turso_core::alloc::ALLOC_ERR_MSG),
            Value::build_text("ab"),
            Value::build_text("AB"),
            Value::build_text("7"),
            Value::from_f64(7.0),
        ]]
    );
    conn.close().unwrap();
}

#[test]
fn dialect_scalar_function_resolves_and_executes() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-funcs.db", Arc::new(TestDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Dialect-provided scalar executes through exec_scalar_function.
    let rows = conn
        .prepare("SELECT test_add_one(41)")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::Numeric(Numeric::Integer(42))]]);

    // Built-ins still resolve because the dialect composes with the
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
fn dialect_gives_the_value_of_its_keyword() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-keyword.db", Arc::new(TestDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();

    let rows = conn
        .prepare("SELECT a + test_answer FROM t WHERE test_answer = 42 ORDER BY a")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Value::Numeric(Numeric::Integer(43))],
            vec![Value::Numeric(Numeric::Integer(44))]
        ]
    );

    // The keyword is not a function of the dialect.
    let err = conn.prepare("SELECT test_answer()").unwrap_err();
    assert!(err.to_string().contains("no such function"));
    conn.close().unwrap();
}

#[test]
fn dialect_types_a_bound_expression_and_its_typed_call_runs() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "dialect-typing.db", Arc::new(TestDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (typed INT, plain INTEGER) STRICT")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (7, 7)").unwrap();

    // `typed + 1` becomes a call of test_max. `plain` has no dialect type, so
    // `plain + 1` uses SQLite's +. No function is registered under the id for
    // `-`, so `typed - 1` stays untyped and uses SQLite's -.
    let rows = conn
        .prepare("SELECT typed + 1, typed + 100, plain + 1, typed - 1 FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::from_i64(7),
            Value::from_i64(100),
            Value::from_i64(8),
            Value::from_i64(6),
        ]]
    );
    // test_max is registered only by id, so a call by name does not find it.
    assert!(conn.prepare("SELECT test_max(1, 2)").is_err());
    conn.close().unwrap();
}

/// The query lists an aggregate, and a window its window function, with a
/// copy of the call. The dialect types the call before the copy is taken, so
/// translation finds the call.
#[test]
fn typed_argument_of_an_aggregate_or_window_function_call_runs() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(
        &io,
        "dialect-typed-aggregate.db",
        Arc::new(TestDialect::default()),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (typed INT) STRICT").unwrap();
    conn.execute("INSERT INTO t VALUES (7), (200)").unwrap();
    // test_max(typed, 100) is 100 and 200.
    for (sql, expected) in [
        ("SELECT sum(typed + 100) FROM t", vec![vec![300]]),
        (
            "SELECT sum(typed + 100) FILTER (WHERE typed + 100 > 100) FROM t",
            vec![vec![200]],
        ),
        (
            "SELECT sum(typed + 100) OVER () FROM t",
            vec![vec![300], vec![300]],
        ),
    ] {
        let rows = conn.prepare(sql).unwrap().run_collect_rows().unwrap();
        let expected: Vec<Vec<Value>> = expected
            .into_iter()
            .map(|row| row.into_iter().map(Value::from_i64).collect())
            .collect();
        assert_eq!(rows, expected, "{sql}");
    }
    conn.close().unwrap();
}

/// A typed call of a strict function is NULL for the NULL row of an outer
/// join, so a WHERE term on it makes the join an inner join.
#[test]
fn typed_call_of_a_strict_function_rejects_the_null_row_of_an_outer_join() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(
        &io,
        "dialect-strict-typed-call.db",
        Arc::new(TestDialect::default()),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE lhs (id INT) STRICT").unwrap();
    conn.execute("CREATE TABLE rhs (id INT, typed INT) STRICT")
        .unwrap();
    conn.execute("INSERT INTO lhs VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO rhs VALUES (1, 5)").unwrap();
    // The join emits NullRow only for the NULL row of an outer join.
    let has_null_row = |sql: &str| {
        conn.prepare(sql)
            .unwrap()
            .get_program()
            .insns
            .iter()
            .any(|insn| format!("{insn:?}").starts_with("NullRow"))
    };
    let join = "SELECT lhs.id FROM lhs LEFT JOIN rhs ON rhs.id = lhs.id";
    assert!(has_null_row(&format!("{join} WHERE lhs.id > 0")));
    let typed = format!("{join} WHERE rhs.typed + 1");
    assert!(!has_null_row(&typed));
    let rows = conn.prepare(&typed).unwrap().run_collect_rows().unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1)]]);
    conn.close().unwrap();
}

#[test]
fn call_of_an_sql_function_is_inlined() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "sql-function.db", Arc::new(TestDialect::default())).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let query = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER DEFAULT (test_twice(4)))")
        .unwrap();
    conn.execute("INSERT INTO t (a) VALUES (1), (2), (3)")
        .unwrap();

    assert_eq!(
        query("SELECT test_twice(a), b FROM t WHERE a = test_twice(1)"),
        vec![vec![Value::from_i64(4), Value::from_i64(8)]]
    );
    // The inlined expression is compiled like any other, so its arguments
    // can be aggregates, subqueries and other inlined calls.
    assert_eq!(
        query("SELECT test_twice(count(*)), test_twice((SELECT max(a) FROM t)) FROM t"),
        vec![vec![Value::from_i64(6), Value::from_i64(6)]]
    );
    assert_eq!(
        query("SELECT test_twice(test_twice(a)) FROM t ORDER BY test_twice(a) DESC LIMIT 1"),
        vec![vec![Value::from_i64(12)]]
    );
    conn.execute("CREATE VIEW v AS SELECT test_twice(a) AS doubled FROM t")
        .unwrap();
    assert_eq!(
        query("SELECT doubled FROM v WHERE doubled > 2 ORDER BY doubled"),
        vec![vec![Value::from_i64(4)], vec![Value::from_i64(6)]]
    );

    // A CHECK constraint can call the function too.
    conn.execute("CREATE TABLE c (a INTEGER CHECK (a = test_twice(2)))")
        .unwrap();
    conn.execute("INSERT INTO c VALUES (4)").unwrap();
    let err = conn.execute("INSERT INTO c VALUES (5)").unwrap_err();
    assert!(err.to_string().contains("CHECK constraint failed"), "{err}");

    // The body of test_square reads its parameter twice, so the argument is
    // computed twice. That is refused for an argument that can give a
    // different value each time.
    assert_eq!(
        query("SELECT test_square(a), test_square(abs(-3)), test_square(test_twice(1)) FROM t WHERE a = 3"),
        vec![vec![
            Value::from_i64(9),
            Value::from_i64(9),
            Value::from_i64(4)
        ]]
    );
    // An aggregate gives one value for a group, and a date and time function
    // one value for a statement.
    assert_eq!(
        query(
            "SELECT test_square(sum(a)), test_square(count(*)), \
             test_square(unixepoch()) = unixepoch() * unixepoch() FROM t"
        ),
        vec![vec![
            Value::from_i64(36),
            Value::from_i64(9),
            Value::from_i64(1)
        ]]
    );
    for sql in [
        "SELECT test_square(random())",
        "SELECT test_square(sum(random())) FROM t",
        "SELECT test_square((SELECT 1))",
        "SELECT test_square(test_dice(1))",
    ] {
        let err = conn.prepare(sql).unwrap_err();
        assert!(
            err.to_string()
                .contains("function test_square reads parameter 1 more than once"),
            "{sql}: {err}"
        );
    }
    // The calls of SQL functions in the argument are inlined first, so what
    // they compute decides.
    assert_eq!(
        query("SELECT test_square(test_square(2))"),
        vec![vec![Value::from_i64(16)]]
    );
    // The limits on inlining also end the look at an argument whose
    // functions call each other. Each level of test_fork doubles the calls.
    let err = conn
        .prepare("SELECT test_square(test_fork(1))")
        .unwrap_err();
    assert!(err.to_string().contains("nested more than"), "{err}");
    // Each test_square has two copies of its argument. Fourteen of them,
    // one in the other, make more expressions than a call may add to its
    // statement, and the call is refused before the copies are made.
    let squares = |levels: usize| {
        format!(
            "SELECT {}1{}",
            "test_square(".repeat(levels),
            ")".repeat(levels)
        )
    };
    assert_eq!(query(&squares(8)), vec![vec![Value::from_i64(1)]]);
    let err = conn.prepare(squares(14)).unwrap_err();
    assert!(
        err.to_string().contains("more than 10000 expressions"),
        "{err}"
    );

    // The body of test_two does not read its parameter, so the argument is
    // never compiled. Only a literal is accepted for it, or what the
    // dialect says is a constant that cannot fail.
    assert_eq!(
        query(
            "SELECT test_two(5), test_two(-5), test_two(+5), test_two(NULL), \
             test_two(CAST(5 AS INTEGER))"
        ),
        vec![vec![Value::from_i64(2); 5]]
    );
    let err = conn
        .prepare("SELECT test_two(CAST('x' AS INTEGER))")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("for parameter 1, which its body does not read"),
        "{err}"
    );
    let err = conn.prepare("SELECT test_two(a) FROM t").unwrap_err();
    assert!(
        err.to_string()
            .contains("for parameter 1, which its body does not read"),
        "{err}"
    );

    // The optimizer sees the expression: the comparison with the primary
    // key is a seek, not a scan.
    let plan = query("EXPLAIN QUERY PLAN SELECT b FROM t WHERE a = test_twice(1)");
    let detail = plan[0].last().unwrap().to_string();
    assert!(detail.contains("SEARCH"), "{detail}");

    // The dialect has the function only with one argument.
    let err = conn.prepare("SELECT test_twice(1, 2)").unwrap_err();
    assert!(err.to_string().contains("no such function"), "{err}");

    // The function is a scalar function, so the clauses of an aggregate or
    // a window function are errors.
    for (sql, message) in [
        (
            "SELECT test_twice(a) OVER () FROM t",
            "test_twice() may not be used as a window function",
        ),
        (
            "SELECT test_twice(DISTINCT a) FROM t",
            "DISTINCT may not be used with non-aggregate test_twice()",
        ),
        (
            "SELECT test_twice(a ORDER BY a) FROM t",
            "ORDER BY may not be used with non-aggregate test_twice()",
        ),
        (
            "SELECT test_twice(a) FILTER (WHERE a > 1) FROM t",
            "FILTER may not be used with non-aggregate test_twice()",
        ),
    ] {
        let err = conn.prepare(sql).unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }

    // An index and a generated column keep values that the function
    // computed, which would not match a later definition of it.
    for (sql, message) in [
        (
            "CREATE INDEX t_twice ON t (test_twice(a))",
            "function test_twice is not supported in an index",
        ),
        (
            "CREATE INDEX t_partial ON t (a) WHERE test_twice(a) > 2",
            "function test_twice is not supported in an index",
        ),
        (
            "CREATE TABLE g (a INTEGER, b INTEGER AS (test_twice(a)))",
            "function test_twice is not supported in a generated column",
        ),
        (
            "ALTER TABLE t ADD COLUMN g INTEGER AS (test_twice(a))",
            "function test_twice is not supported in a generated column",
        ),
        (
            "ALTER TABLE t ALTER COLUMN b TO b INTEGER AS (test_twice(a))",
            "function test_twice is not supported in a generated column",
        ),
    ] {
        let err = conn
            .prepare(sql)
            .and_then(|mut stmt| stmt.run_ignore_rows())
            .unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }

    // A statement can have any number of calls; only what one call stands
    // for is limited.
    conn.execute("CREATE TABLE many (a INTEGER)").unwrap();
    let values = vec!["(test_twice(1))"; 1500].join(", ");
    conn.execute(format!("INSERT INTO many VALUES {values}"))
        .unwrap();
    assert_eq!(
        query("SELECT count(*), sum(a) FROM many"),
        vec![vec![Value::from_i64(1500), Value::from_i64(3000)]]
    );

    // The body takes the place of a call of a scalar function. With an
    // aggregate in it, the query would give one row for the rows of `many`.
    let err = conn.prepare("SELECT a, test_sum(a) FROM many").unwrap_err();
    assert!(err.to_string().contains("aggregate"), "{err}");

    // An expression that calls the function again is an error instead of
    // a statement that never finishes compiling.
    let err = conn.prepare("SELECT test_forever(1)").unwrap_err();
    assert!(err.to_string().contains("nested more than"), "{err}");
    let err = conn
        .prepare("CREATE TABLE u (a INTEGER DEFAULT (test_forever(1)))")
        .and_then(|mut stmt| stmt.run_ignore_rows())
        .and_then(|()| conn.execute("INSERT INTO u DEFAULT VALUES"))
        .unwrap_err();
    assert!(err.to_string().contains("nested more than"), "{err}");
    conn.close().unwrap();
}

/// A level of an expression that is a function call takes the most stack to
/// compile. The body of test_deep has 40 such levels. A call of it 40 such
/// levels below the top of an expression makes 80 levels, which do not fit
/// in a stack of 2 MiB, so the call is refused and not compiled.
#[test]
fn deep_call_of_a_deep_sql_function_is_refused() {
    let run = || {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = open_db(
            &io,
            "deep-sql-function.db",
            Arc::new(TestDialect::default()),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let nested = |levels: usize, inner: &str| {
            format!("{}{inner}{}", "abs(".repeat(levels), ")".repeat(levels))
        };

        // The whole expression is within the limit.
        let rows = conn
            .prepare(format!("SELECT {}", nested(4, "test_deep(-1)")))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![Value::from_i64(1)]]);

        let deep = nested(40, "test_deep(-1)");
        let err = conn.prepare(format!("SELECT {deep}")).unwrap_err();
        assert!(err.to_string().contains("nested more than"), "{err}");
        // A column default is compiled without binding, so the call is
        // inlined 40 levels deep in the compilation of the default.
        let err = conn
            .prepare(format!("CREATE TABLE u (a INTEGER DEFAULT ({deep}))"))
            .and_then(|mut stmt| stmt.run_ignore_rows())
            .and_then(|()| conn.execute("INSERT INTO u DEFAULT VALUES"))
            .unwrap_err();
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

/// ALTER TABLE gives the stored text of a table to the dialect that wrote
/// it, and stores the text that the dialect gives back. The text of
/// [OwnTextDialect] keeps the spaces of the statement, which the printer of
/// the engine does not write, and the dialect refuses that printer. Each
/// statement changes the text that the statement before it stored, so the
/// table in the schema holds the new text too. A later open reads the table
/// from that text.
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
        // The dialect has no text for a column with a new definition.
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

/// A dialect that stores a table in its own syntax: the text of the
/// statement that made the table, after a prefix. The dialect changes that
/// text for ALTER TABLE, and has no text for a syntax tree of the engine.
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

    fn parse_table_sql(
        &self,
        _schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<StoredTable> {
        let own = sql.strip_prefix(Self::PREFIX);
        let mut table = BTreeTable::from_stored_sql(self, own.unwrap_or(sql), root_page, false)?;
        if own.is_some() {
            table.dialect_sql = Some(sql.into());
        }
        Ok(StoredTable::Table(Box::new(table)))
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

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        turso_core::dialect::resolve_builtin_function(name, arg_count)
    }
}

/// The engine reads the text that a dialect gives for a change of its stored
/// text before a row stores it. A statement whose new text the dialect
/// cannot read fails, and the table keeps the text that a later open reads.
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

/// [OwnTextDialect], but each change of a stored text gives text that the
/// dialect cannot read.
struct UnreadableRewriteDialect;

#[turso_macros::delegate(to = OwnTextDialect)]
impl Dialect for UnreadableRewriteDialect {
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

#[test]
fn test_sql_is_create_virtual_table() {
    assert!(sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE VIRTUAL TABLE x USING y;"
    ));
    assert!(sql_is_create_virtual_table(
        &SqliteDialect,
        "create virtual table x using y"
    ));
    assert!(sql_is_create_virtual_table(
        &SqliteDialect,
        "  \n\tCREATE  VIRTUAL TABLE x USING y"
    ));
    assert!(sql_is_create_virtual_table(
        &SqliteDialect,
        "-- comment\nCREATE /* c */ VIRTUAL TABLE x USING y"
    ));
    assert!(sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE VIRTUAL TABLE IF NOT EXISTS x USING y(a, b)"
    ));
    // Quoted identifiers must not confuse the classifier either way.
    assert!(sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE VIRTUAL TABLE \"create table\" USING y"
    ));
    // Regular table whose SQL merely contains the text must not match.
    assert!(!sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE TABLE t(x TEXT DEFAULT 'create virtual')"
    ));
    assert!(!sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE TABLE \"create virtual\"(x)"
    ));
    assert!(!sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE TABLE t(x)"
    ));
    assert!(!sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE VIRTUALX TABLE t(x)"
    ));
    assert!(!sql_is_create_virtual_table(
        &SqliteDialect,
        "CREATE VIRTUAL"
    ));
    assert!(!sql_is_create_virtual_table(&SqliteDialect, ""));
}

#[test]
fn schema_of_a_dialect_that_adds_to_the_builder_keeps_its_namespace_support() {
    let schema = <dyn Dialect>::new_schema(&NamespacesAndOwnBuilderDialect, false).unwrap();
    assert!(schema.supports_namespaces());
}

/// A dialect with namespaces that overrides `schema_builder`.
struct NamespacesAndOwnBuilderDialect;

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for NamespacesAndOwnBuilderDialect {
    fn name(&self) -> &'static str {
        "namespaces-and-own-builder"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn supports_namespaces(&self) -> bool {
        true
    }

    fn schema_builder(&self) -> Result<turso_core::schema::SchemaBuilder> {
        turso_core::schema::builtin::schema_builder(self.ident_rules())
    }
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

    fn catalog(&self) -> &dyn turso_core::Catalog {
        &self.catalog
    }

    fn supports_namespaces(&self) -> bool {
        self.namespaces
    }
}

struct CatalogWithAStep {
    /// One entry for each run of the step: did the schema have table `t`?
    table_seen_by_each_load: Arc<std::sync::Mutex<Vec<bool>>>,
}

impl turso_core::Catalog for CatalogWithAStep {
    fn emit(
        &self,
        program: &mut turso_core::ProgramBuilder,
        ctx: &turso_core::CmdContext<'_>,
        cmd: &turso_core::CatalogCmd<'_>,
    ) -> Result<()> {
        turso_core::SqliteCatalog.emit(program, ctx, cmd)
    }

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

/// A catalog that stores what SQLite's stores and notes the commands about
/// triggers, virtual tables, types and schemas that it gets.
struct NotesCommands {
    commands: Arc<std::sync::Mutex<Vec<String>>>,
}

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
            // SQLite's catalog stores no functions, so this one stores
            // nothing either.
            turso_core::CatalogCmd::CreateFunction(function) => {
                self.commands.lock().unwrap().push(format!(
                    "create function {} with {} parameters: {}",
                    function.name, function.argument_count, function.sql
                ));
                return Ok(());
            }
            turso_core::CatalogCmd::DropFunction(drop) => {
                for function in drop.functions {
                    self.commands
                        .lock()
                        .unwrap()
                        .push(format!("drop function {}", function.name));
                }
                return Ok(());
            }
            _ => {}
        }
        turso_core::SqliteCatalog.emit(program, ctx, cmd)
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

/// A CREATE FUNCTION and a DROP FUNCTION as a frontend translates them.
fn function_statements() -> [turso_core::ast::Stmt; 2] {
    use turso_core::ast::{FunctionSignature, Name, QualifiedName, Stmt};
    let name = QualifiedName::single(Name::exact("answer".to_string()));
    [
        Stmt::CreateFunction {
            or_replace: false,
            name: name.clone(),
            argument_count: 0,
            types: None,
            body: Box::new(turso_core::ast::Expr::Literal(
                turso_core::ast::Literal::Numeric("42".to_string()),
            )),
            sql: "CREATE FUNCTION answer() RETURNS int AS 'SELECT 42'".to_string(),
        },
        Stmt::DropFunction {
            if_exists: false,
            functions: vec![FunctionSignature {
                name,
                argument_types: Some(Vec::new()),
            }],
        },
    ]
}

#[test]
fn the_catalog_gets_a_new_function_and_a_dropped_function() {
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

    for stmt in function_statements() {
        conn.prepare_ast_stmt(stmt)
            .unwrap()
            .run_ignore_rows()
            .unwrap();
    }

    assert_eq!(
        *commands.lock().unwrap(),
        [
            "create function answer with 0 parameters: \
             CREATE FUNCTION answer() RETURNS int AS 'SELECT 42'",
            "drop function answer"
        ]
    );
}

#[test]
fn a_printed_create_function_has_the_parameters_and_the_body() {
    use turso_core::ast::{Expr, Name, Operator, Parameter, QualifiedName, Stmt};
    let parameter = |position| {
        Box::new(Expr::Parameter(Parameter::indexed(
            std::num::NonZeroU32::new(position).unwrap(),
        )))
    };
    let [answer, _] = function_statements();
    let plus = Stmt::CreateFunction {
        or_replace: true,
        name: QualifiedName::single(Name::exact("plus".to_string())),
        argument_count: 2,
        types: None,
        body: Box::new(Expr::Binary(parameter(1), Operator::Add, parameter(2))),
        sql: "CREATE OR REPLACE FUNCTION plus(a int, b int) RETURNS int AS 'SELECT a + b'"
            .to_string(),
    };

    assert_eq!(answer.to_string(), "CREATE FUNCTION answer () RETURN 42");
    assert_eq!(
        plus.to_string(),
        "CREATE OR REPLACE FUNCTION plus (?1, ?2) RETURN ?1 + ?2"
    );
}

/// The engine compiles the body of a function in place of a call, so it
/// refuses a CREATE FUNCTION whose body it cannot compile that way. The
/// catalog does not get the function.
#[test]
fn create_function_with_a_body_that_calls_an_aggregate_is_refused() {
    use turso_core::ast::{Expr, FunctionTail, Literal, Name, QualifiedName, Stmt};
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

    let err = conn
        .prepare_ast_stmt(Stmt::CreateFunction {
            or_replace: false,
            name: QualifiedName::single(Name::exact("total".to_string())),
            argument_count: 0,
            types: None,
            body: Box::new(Expr::FunctionCall {
                name: Name::exact("sum".to_string()),
                distinctness: None,
                args: vec![Box::new(Expr::Literal(Literal::Numeric("1".to_string())))],
                order_by: Vec::new(),
                within_group: Vec::new(),
                filter_over: FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
                schema_expr: Default::default(),
            }),
            sql: "CREATE FUNCTION total() RETURNS int AS 'SELECT sum(1)'".to_string(),
        })
        .unwrap_err();

    assert!(
        err.to_string()
            .contains("an aggregate or window function in the body of function total"),
        "{err}"
    );
    assert!(commands.lock().unwrap().is_empty());
}

#[test]
fn sqlite_catalog_refuses_functions() {
    let db = Database::open_file(
        Arc::new(MemoryIO::new()),
        ":memory:",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let [create, drop] = function_statements();
    for (stmt, message) in [
        (create, "CREATE FUNCTION is not supported"),
        (drop, "DROP FUNCTION is not supported"),
    ] {
        let error = conn.prepare_ast_stmt(stmt).expect_err("refused");
        assert!(error.to_string().contains(message), "{error}");
    }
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

    fn nan_is_a_value(&self) -> bool {
        true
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

fn integers(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<i64>> {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|row| {
            row.iter()
                .map(|value| match value {
                    Value::Blob(bytes) => i64::from_be_bytes(bytes.as_slice().try_into().unwrap()),
                    other => other.as_int().unwrap(),
                })
                .collect()
        })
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

/// A declared parameter names its type in the type registry. A name that is
/// not in it is an error when the statement is compiled.
#[test]
fn a_declared_parameter_of_an_unregistered_type_is_refused() {
    use turso_core::ast;

    let db = Database::open_file(
        Arc::new(MemoryIO::new()),
        ":memory:",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    for name in ["no_such_type", "integer"] {
        let mut parser = turso_parser::parser::Parser::new(b"SELECT ?1 + 1");
        let Some(ast::Cmd::Stmt(ast::Stmt::Select(mut select))) = parser.next_cmd().unwrap() else {
            panic!("a SELECT parses to a SELECT");
        };
        let ast::OneSelect::Select { columns, .. } = &mut select.body.select else {
            panic!("a plain SELECT");
        };
        let ast::ResultColumn::Expr(expr, _) = &mut columns[0] else {
            panic!("an expression column");
        };
        let ast::Expr::Binary(parameter, ..) = expr.as_mut() else {
            panic!("a sum");
        };
        **parameter = ast::Expr::Parameter(ast::Parameter::declared(
            std::num::NonZeroU32::new(1).unwrap(),
            ast::Type {
                namespace: None,
                name: name.to_string(),
                size: None,
                array_dimensions: 0,
            },
        ));

        let err = conn
            .prepare_ast_stmt(ast::Stmt::Select(select))
            .map(|_| ())
            .unwrap_err();
        assert!(
            err.to_string().contains(&format!(
                "the type {name} of parameter $1 is not a registered type"
            )),
            "{err}"
        );
    }
}

/// A dialect that types, for the tests of the typer hooks of name binding and
/// of the code that a dialect gives for its values. It parses SQL as SQLite
/// does. Its typer has a few types with different stored forms, a few
/// operators and functions, and one assignment cast, from integer to text.
/// The typer keeps a log of the hooks that name binding calls, and each code
/// counts its calls.
///
/// The rules of the dialect are not the rules of the engine, so that a test
/// sees when the engine computes a value with a rule of its own:
///
/// - `text = text` ignores the case of ASCII letters, except with the
///   collation `exact`.
/// - `integer % integer` is `left * 10 + right`.
/// - The cast from integer to text writes `#` before the digits.
/// - `integer + integer` fails outside the range of 4 bytes.
/// - Each code fails the test when an argument is not in the stored form of
///   its type, or when its call site does not have the types of its function.
mod typing {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use turso_core::ast::{
        self, BoundTypes, CollationId, Datum, DialectType, FunctionId, Literal, Operator,
        OperatorId, TypeId, Typed, ValueType,
    };
    use turso_core::DialectError;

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
    /// Stored as an integer in the range of 4 bytes. Two values compare by
    /// their absolute values, which is no order of the engine.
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
    /// The dialect has no code for these two.
    const PAIR_IN: FunctionId = FunctionId(9124);
    const VARCHAR_OUT: FunctionId = FunctionId(9125);
    const COUNT: FunctionId = FunctionId(2147);
    const COUNT_STAR: FunctionId = FunctionId(2803);
    const SUM: FunctionId = FunctionId(2108);
    const LIST: FunctionId = FunctionId(9130);
    const NOCODE_AGG: FunctionId = FunctionId(9131);
    const RANK: FunctionId = FunctionId(3101);
    const INT_FAMILY: OperatorFamily = OperatorFamily(1976);
    const TEXT_LT: (OperatorId, FunctionId) = (OperatorId(664), FunctionId(740));
    const TEXT_CMP: FunctionId = FunctionId(360);
    const TEXT_FAMILY: OperatorFamily = OperatorFamily(1994);
    const ABS_EQ: (OperatorId, FunctionId) = (OperatorId(9201), FunctionId(9201));
    const ABS_LT: (OperatorId, FunctionId) = (OperatorId(9202), FunctionId(9202));
    const ABS_CMP: FunctionId = FunctionId(9203);
    const ABS_OUT: FunctionId = FunctionId(9204);
    const ABS_FAMILY: OperatorFamily = OperatorFamily(9200);
    /// An integer of another type than INT. The two types are in one
    /// operator family, which has operators between them, and the engine
    /// orders a stored value of one against a stored value of the other as
    /// the family does.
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

    /// The type that a type name of a statement names. The last four names
    /// are names for which SQLite's rules give a column an affinity that
    /// would change the stored form of the type: NUMERIC and INTEGER for a
    /// text, TEXT for a boolean, and REAL for an integer.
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

    /// An error that the code of the dialect raises when it runs.
    fn dialect_error(code: &'static str, message: String) -> LimboError {
        LimboError::Dialect(Box::new(DialectError {
            code,
            message,
            detail: None,
            hint: None,
        }))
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

    /// Fails the test when `value` is not NULL and not in the stored form of
    /// `ty`. The engine must not convert a value of the dialect.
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

    /// The stored form of an array of `element`: for each element, a byte
    /// that is 0 for NULL and 1 for a value, and then the value: 4 bytes of
    /// an integer, or the length in 4 bytes and the bytes of a text.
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

    /// The text of `value` of type `ty`, as the output function of the type
    /// writes it.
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

    /// The order of two texts of the test dialect, which is no order of the
    /// engine: the order of the letters is reversed, and the case of ASCII
    /// letters does not count. With the collation `exact`, the case counts,
    /// and the order is still reversed.
    fn text_order(collation: CollationId, left: &str, right: &str) -> std::cmp::Ordering {
        if collation == EXACT {
            right.cmp(left)
        } else {
            right.to_ascii_lowercase().cmp(&left.to_ascii_lowercase())
        }
    }

    /// The order of two keys of the test dialect, as the comparison function
    /// `function` gives it. A text `'!'` has no order: the function fails.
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

    /// The code of a function: the call site, the arguments, and the count of
    /// calls of the function, which includes this call.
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

    /// A strict and immutable function that a statement does not call by its
    /// name.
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
        // The result is the order of the two values, which is of no type of
        // the statement. The call site has the type of the values for it.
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
        // The typer chooses the function, and the dialect has no code for it.
        callable(NOCODE.0, "nocode", &[INT], INT, |_, _, _| {
            unreachable!("the function has no code")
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
        // Functions written in SQL, with the bodies of [sql_function_body].
        // The binder puts the body in place of each call, so none runs.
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

    /// The body of the function `id` when it is written in SQL.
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
                let ast::OneSelect::Select { mut columns, .. } = select.body.select else {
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

    impl ScalarCode for MockCode {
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

    /// The comparison of two keys with a comparison function. It counts its
    /// calls under the name of the function, with `.keys` after it.
    #[derive(Debug)]
    struct MockComparison {
        function: FunctionId,
        calls: Calls,
    }

    impl ComparisonCode for MockComparison {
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

        fn total(&self, site: &CallSite) -> bool {
            // The comparison of two texts fails for the text `!`.
            site.function != Some(TEXT_CMP)
        }
    }

    /// The code of a typed node that names no function.
    #[derive(Debug)]
    struct MockNode {
        node: NodeCode,
        calls: Calls,
    }

    impl ScalarCode for MockNode {
        fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value> {
            let site = context.site;
            assert_eq!(site.function, None);
            assert_eq!(site.arguments.len(), args.len());
            let values: Vec<&Value> = args.iter().map(Register::get_value).collect();
            for (value, ty) in values.iter().zip(&site.arguments) {
                assert_stored(value, ty.ty.id);
            }
            match self.node {
                NodeCode::Array { ty, element, .. } => {
                    count_call(&self.calls, "array");
                    assert_eq!(site.result.ty.id, ty);
                    let values: Vec<Value> = values.into_iter().cloned().collect();
                    Ok(encode_array(element, &values))
                }
                NodeCode::Row { ty } => {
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
                NodeCode::RowNullTest { is_null } => {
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
                NodeCode::SqlValue { .. } => {
                    count_call(&self.calls, "sql_value");
                    Ok(text_value("today"))
                }
                NodeCode::RowCount { clause } => {
                    count_call(&self.calls, clause);
                    if !matches!(values[0], Value::Null) && int(values[0]) < 0 {
                        return Err(dialect_error("2201W", format!("negative {clause}")));
                    }
                    Ok(values[0].clone())
                }
                NodeCode::Relabel { .. } => {
                    unreachable!("the test dialect converts no relabeled value")
                }
                NodeCode::DomainNotNull { .. } | NodeCode::DomainCheck { .. } => {
                    unreachable!("the test dialect has no domains")
                }
                NodeCode::Subscript { .. } => {
                    unreachable!("the test dialect gives no code for a subscript")
                }
            }
        }
    }

    #[derive(Debug)]
    struct MockArray {
        element: TypeId,
        calls: Calls,
    }

    impl ArrayCode for MockArray {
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
                other => unreachable!("{other:?} is no aggregate with code"),
            };
            assert_eq!(site_types, args, "{}", self.name());
            assert_eq!(site.result.ty.id, result, "{}", self.name());
        }
    }

    impl AggregateCode for MockAggregate {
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
    }

    /// The state of one group: the count of the rows, the sum of the values,
    /// and the texts of the values, of which each aggregate uses its part.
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
            assert_eq!(values.len(), context.site.arguments.len());
            for (value, ty) in values.iter().zip(&context.site.arguments) {
                assert_stored(value, ty.ty.id);
            }
            match (aggregate.function, values.as_slice()) {
                (COUNT_STAR, []) => self.count += 1,
                // The aggregates skip a NULL argument, as an aggregate with a
                // strict transition function does in PostgreSQL.
                (_, [Value::Null]) => {}
                (COUNT, [_]) => self.count += 1,
                (SUM, [value]) => self.sum = Some(self.sum.unwrap_or(0) + int(value)),
                (LIST, [value]) => self.texts.push(text(value).to_string()),
                other => unreachable!("{other:?}"),
            }
            Ok(())
        }

        fn finish(&mut self, context: &CallContext<'_>) -> Result<Value> {
            let aggregate = &self.aggregate;
            aggregate.check_site(context.site);
            count_call(&aggregate.calls, &format!("{}.finish", aggregate.name()));
            Ok(match aggregate.function {
                COUNT_STAR | COUNT => integer(self.count),
                SUM => self.sum.map_or(Value::Null, integer),
                LIST if self.texts.is_empty() => Value::Null,
                LIST => text_value(self.texts.join(",")),
                other => unreachable!("{other:?}"),
            })
        }
    }

    #[derive(Default)]
    pub(super) struct TypingDialect {
        typer: MockTyper,
    }

    impl TypingDialect {
        /// Takes the log of the hooks that name binding called since the
        /// last call.
        pub(super) fn take_log(&self) -> Vec<String> {
            std::mem::take(&mut self.typer.log.lock().unwrap())
        }

        /// Makes the typer leave each literal as the parser wrote it, which
        /// a typer must not do.
        pub(super) fn keep_literals(&self) {
            self.typer
                .keeps_literals
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        /// The count of the calls of the code `name` since the last call of
        /// [Self::reset_calls].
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

        // The code of the typer tests each count (NodeCode::RowCount).
        fn row_count_evaluation(&self) -> turso_core::dialect::RowCountEvaluation {
            turso_core::dialect::RowCountEvaluation::DialectCode
        }

        fn typer<'a>(
            &'a self,
            _schema: Option<&'a turso_core::schema::Schema>,
        ) -> Option<&'a dyn DialectTyper> {
            Some(&self.typer)
        }

        // The typer gives each expression its type, so the engine has no
        // question about a type for this dialect.
        fn type_of(
            &self,
            _expr: &Expr,
            _typer: &turso_core::dialect::ExprTyper,
        ) -> turso_core::dialect::ExprType {
            unreachable!("the typer decides the type of an expression")
        }

        fn binding_stops_at_first_error(&self) -> bool {
            true
        }

        // The float type of the dialect has NaN.
        fn nan_is_a_value(&self) -> bool {
            true
        }

        // The typer converts a DEFAULT to the type of its column.
        fn binds_names_at_create(&self) -> bool {
            true
        }

        // The table of a stored definition gets its column types from this
        // dialect, and not from the dialect that the other methods forward
        // to. A table of the engine keeps the types of the engine: the
        // statements of the engine read it, and they have no typer. Only
        // the name is read before the choice, because a table of this
        // dialect can have what the engine does not know, such as a
        // collation of the typer.
        fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
            let Stmt::CreateTable { tbl_name, .. } = SqliteDialect.parse_table_sql_ast(sql)? else {
                unreachable!("parse_table_sql_ast gives only CREATE TABLE");
            };
            if turso_core::schema::is_system_table(tbl_name.name.as_str()) {
                return SqliteDialect.parse_table_sql(sql, root_page);
            }
            BTreeTable::from_stored_sql(self, sql, root_page, false)
        }

        fn checks(&self) -> &dyn DialectChecks {
            self
        }
    }

    #[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
    impl DialectChecks for TypingDialect {
        // The typer gives a column its array type.
        fn check_array_column_type(&self) -> Result<()> {
            Ok(())
        }

        // As PostgreSQL: the typer gives the volatility of each function,
        // and a generated column or an index reads only immutable ones.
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
    }

    #[derive(Default)]
    struct MockTyper {
        log: Arc<Mutex<Vec<String>>>,
        keeps_literals: std::sync::atomic::AtomicBool,
        calls: Calls,
        search_order: Mutex<Vec<turso_core::NamespaceRef>>,
    }

    impl DialectTyper for MockTyper {
        // The mock types no name with a namespace, so it reads no role.
        fn statement(
            &self,
            search_order: &[turso_core::NamespaceRef],
            _usage_role: &turso_core::UsageRole,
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

        fn column_type(
            &self,
            ty: &ast::Type,
            _collation: Option<&ast::Name>,
            search_order: &[turso_core::NamespaceRef],
            _usage_role: &turso_core::UsageRole,
        ) -> Result<ValueType> {
            *self.search_order.lock().unwrap() = search_order.to_vec();
            let element = named_type(&ty.name);
            let named = match (element, ty.array_dimensions) {
                (_, 0) => element,
                (Some(INT), _) => Some(INT_ARRAY),
                (Some(TEXT), _) => Some(TEXT_ARRAY),
                _ => None,
            };
            named
                .map(plain)
                .ok_or_else(|| type_error(format!("type \"{}\" does not exist", ty.name)))
        }

        fn declared_type(
            &self,
            column: &str,
            ty: ValueType,
        ) -> Result<turso_core::dialect::DeclaredType> {
            let (name, array_dimensions) = match ty.ty.id {
                INT => ("integer", 0),
                TEXT => ("text", 0),
                BOOL => ("boolean", 0),
                VARCHAR => ("varchar", 0),
                PAIR => ("pair", 0),
                ABS => ("absint", 0),
                INT_ARRAY => ("integer", 1),
                TEXT_ARRAY => ("text", 1),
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
                    array_dimensions,
                },
                collation: None,
            })
        }

        fn boolean(&self) -> TypeId {
            BOOL
        }

        fn function(&self, function: FunctionId) -> FunctionProperties {
            let function = find_function(function);
            FunctionProperties {
                strict: function.is_none_or(|function| function.strict),
                volatility: function.map_or(FunctionVolatility::Immutable, |function| {
                    function.volatility
                }),
                leakproof: false,
                result: DialectType::plain(function.map_or(TypeId(0), |function| function.result)),
                // The test dialect has no function of a sequence.
                sequence: None,
            }
        }

        fn key_order(&self, ty: ValueType, need: KeyNeed) -> Result<KeyOrder> {
            let (family, equal, less, compare) = match ty.ty.id {
                INT => (INT_FAMILY, INT_EQ.0, INT_LT.0, INT_CMP),
                TEXT => (TEXT_FAMILY, TEXT_EQ.0, TEXT_LT.0, TEXT_CMP),
                ABS => (ABS_FAMILY, ABS_EQ.0, ABS_LT.0, ABS_CMP),
                BIG => (INT_FAMILY, BIG_EQ.0, BIG_LT.0, BIG_CMP),
                other => {
                    return Err(type_error(format!(
                        "could not identify an {} operator for type {}",
                        match need {
                            KeyNeed::Order => "ordering",
                            KeyNeed::Equality | KeyNeed::RecursiveUnion => "equality",
                        },
                        type_name(other)
                    )))
                }
            };
            // ABSINT has no hash function.
            if need == KeyNeed::RecursiveUnion && ty.ty.id == ABS {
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
                // The engine orders two stored integers as int_cmp does. It
                // does not order two texts as text_cmp does, nor two
                // integers as abs_cmp does.
                engine_order: matches!(ty.ty.id, INT | BIG),
            })
        }

        fn key_search(
            &self,
            operator: OperatorId,
            input_collation: CollationId,
            key: ValueType,
            key_side: BinaryExprSide,
        ) -> Result<Option<KeySearch>> {
            // The types of the operands of each operator of an operator
            // family, and what the operator tests.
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
            // The operator is in the family of the key only when it takes
            // the type of the key.
            if key.ty.id != key_type {
                return Ok(None);
            }
            let order = self.key_order(key, KeyNeed::Order)?;
            if order.collation != input_collation {
                return Ok(None);
            }
            // The dialect states the engine's order across two types for a
            // search on a BIGINT key with an INTEGER value, and not for the
            // other pair, so that a test sees which answer the planner
            // reads.
            if key_type != probe_type && (key_type, probe_type) != (BIG, INT) {
                return Ok(None);
            }
            Ok(Some(KeySearch { strategy, order }))
        }

        // The test dialect has no function that gives the hash key of a
        // value, so a join tests each pair of rows with the operator.
        fn hash_keys(
            &self,
            _operator: OperatorId,
            _input_collation: CollationId,
            _lhs: (&Expr, ValueType),
            _rhs: (&Expr, ValueType),
        ) -> Result<Option<HashKeys>> {
            Ok(None)
        }

        fn family_operator(
            &self,
            family: OperatorFamily,
            left: TypeId,
            right: TypeId,
            strategy: Strategy,
        ) -> Option<OperatorId> {
            match (family, left, right, strategy) {
                (INT_FAMILY, INT, INT, Strategy::Equal) => Some(INT_EQ.0),
                (INT_FAMILY, INT, INT, Strategy::Less) => Some(INT_LT.0),
                _ => None,
            }
        }

        fn written_name_schema(&self, _target: CallTarget) -> Option<String> {
            // Each function and type of the test dialect is found by its
            // name alone.
            None
        }

        fn primary_key_is_row_id(&self, ty: ValueType) -> Result<bool> {
            // An INTEGER and a BIGINT store an integer, in the order of
            // integers. An ABSINT stores an integer too, but its order is
            // not the order of the row ids.
            Ok(matches!(ty.ty.id, INT | BIG))
        }

        fn sql_body(&self, function: FunctionId) -> Result<Option<turso_core::dialect::SqlBody>> {
            Ok(
                sql_function_body(function).map(|body| turso_core::dialect::SqlBody {
                    name: find_function(function)
                        .expect("a function written in SQL is in FUNCTIONS")
                        .name
                        .to_string(),
                    body,
                }),
            )
        }

        // The mock compares the stored values of two key columns of one
        // type, and refuses a key of two types.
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

        fn scalar_code(&self, request: ScalarRequest) -> Result<Arc<dyn ScalarCode>> {
            match request {
                ScalarRequest::Function(function) => match find_function(function) {
                    Some(function) if function.id != NOCODE => Ok(Arc::new(MockCode {
                        function,
                        calls: self.calls.clone(),
                    })),
                    _ => Err(LimboError::NotSupported(format!(
                        "the test dialect has no code for function {}",
                        function.0
                    ))),
                },
                ScalarRequest::Node(node) => {
                    let has_code = match node {
                        NodeCode::Array {
                            ty,
                            element,
                            multidims,
                        } => element_type(ty) == Some(element) && !multidims,
                        NodeCode::Row { ty } => ty == RECORD,
                        NodeCode::RowNullTest { .. } | NodeCode::RowCount { .. } => true,
                        NodeCode::SqlValue { function, .. } => {
                            function == ast::SqlValueFunction::CurrentDate
                        }
                        NodeCode::Relabel { .. } => {
                            unreachable!("the test dialect converts no relabeled value")
                        }
                        NodeCode::Subscript { .. } => false,
                        NodeCode::DomainNotNull { .. } | NodeCode::DomainCheck { .. } => {
                            unreachable!("the test dialect has no domains")
                        }
                    };
                    if !has_code {
                        return Err(LimboError::NotSupported(format!(
                            "the test dialect has no code for {node:?}"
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

        fn comparison_code(&self, function: FunctionId) -> Result<Arc<dyn ComparisonCode>> {
            match function {
                INT_CMP | TEXT_CMP | ABS_CMP | BIG_CMP => Ok(Arc::new(MockComparison {
                    function,
                    calls: self.calls.clone(),
                })),
                other => unreachable!("{other:?} is no comparison function"),
            }
        }

        fn aggregate_code(&self, request: AggregateRequest) -> Result<Arc<dyn AggregateCode>> {
            match request {
                AggregateRequest::Function(function @ (COUNT_STAR | COUNT | SUM | LIST)) => {
                    Ok(Arc::new(MockAggregate {
                        function,
                        calls: self.calls.clone(),
                    }))
                }
                AggregateRequest::Function(other) => Err(LimboError::NotSupported(format!(
                    "the test dialect has no code for aggregate {}",
                    other.0
                ))),
                AggregateRequest::ArraySubLink { column } => {
                    Err(LimboError::NotSupported(format!(
                        "the test dialect has no ARRAY subquery of type {}",
                        type_name(column.ty.id)
                    )))
                }
            }
        }

        fn set_code(&self, function: FunctionId) -> Result<Arc<dyn SetCode>> {
            Err(LimboError::NotSupported(format!(
                "the test dialect has no code for function {} in FROM",
                function.0
            )))
        }

        fn array_code(&self, array: ValueType) -> Result<Arc<dyn ArrayCode>> {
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

        fn relabel_converts(&self, _ty: TypeId) -> bool {
            // The relabeled types of the test dialect are text types with
            // the same stored form.
            false
        }

        fn domain_constraints(
            &self,
            _domain: TypeId,
        ) -> turso_core::Result<turso_core::dialect::DomainConstraints> {
            unreachable!("the test dialect has no domains")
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

        fn type_of(&self, expr: &Expr, context: &dyn BoundTypes) -> TypeId {
            self.value_type(expr, context).ty.id
        }

        /// Gives `expr` the type `ty`, when it is a constant or a parameter
        /// with no type yet. Returns the type that `expr` then has.
        fn settle(&mut self, expr: &mut Expr, ty: TypeId, context: &dyn BoundTypes) -> TypeId {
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

        /// Gives the type that is common to `exprs` to each of them that is
        /// a constant with no type, and returns it. Fails when two of them
        /// have different types.
        fn settle_all(
            &mut self,
            exprs: &mut [Expr],
            what: &str,
            context: &dyn BoundTypes,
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

        /// The operator `name` on the types of `left` and `right`, after a
        /// constant with no type took the type of the other operand.
        fn choose_operator(
            &mut self,
            name: &str,
            left: &mut Expr,
            right: &mut Expr,
            context: &dyn BoundTypes,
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

        /// The collation that a function uses on `args`: the one collation
        /// that an argument has.
        fn input_collation(&self, args: &[&Expr], context: &dyn BoundTypes) -> CollationId {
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
            context: &dyn BoundTypes,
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

        /// Converts `expr` to `target` as an assignment does: a constant with
        /// no type takes the type, an integer becomes text through the one
        /// cast function of the dialect, and text and varchar have the same
        /// stored form.
        fn convert(
            &mut self,
            expr: &mut Expr,
            target: TypeId,
            context: &dyn BoundTypes,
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
            context: &dyn BoundTypes,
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
                // An array cast converts each element, which the node reads
                // as a CaseTest.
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
                // The dialect has no cast function but the one of
                // assignment, so each other cast goes through text.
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

        /// The typed node of a call that is no call of a function with a
        /// pg_proc row: a node of its own in PostgreSQL's grammar. None when
        /// `name` is not such a call.
        fn special_call(
            &mut self,
            name: &str,
            types: &[TypeId],
            call: &mut Expr,
            context: &dyn BoundTypes,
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
                // An array of arrays, for which the dialect has no code.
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
                // `scalar = ANY (array)` and the like. `same` is an equality
                // that is not strict.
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
        fn type_node(&mut self, node: &mut Expr, context: &dyn BoundTypes) -> Result<()> {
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
                    *node = typed(Typed::SqlValue {
                        function: ast::SqlValueFunction::CurrentDate,
                        ty: DialectType::plain(TEXT),
                    });
                }
                // A value function for which the dialect has no code.
                Expr::Literal(Literal::CurrentTime) => {
                    *node = typed(Typed::SqlValue {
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
                    let distinct = typed(Typed::Distinct {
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
                    let name = match operator {
                        Operator::Add => "+",
                        Operator::Modulus => "%",
                        Operator::Equals => "=",
                        Operator::Less => "<",
                        Operator::Concat => "||",
                        other => {
                            return Err(type_error(format!("operator does not exist: {other}")))
                        }
                    };
                    *node = self.operator(name, *left, *right, context)?;
                }
                // The equality of two columns that JOIN USING names.
                Expr::Unresolved(unresolved) => match *unresolved {
                    ast::Unresolved::Operator {
                        name,
                        left: Some(left),
                        right,
                    } => *node = self.operator(&name.name, left, right, context)?,
                    other => {
                        return Err(LimboError::NotSupported(format!(
                            "the test dialect does not type {other:?}"
                        )))
                    }
                },
                // The dialect has no `<=`, so `x BETWEEN a AND b` is
                // `NOT x < a AND NOT b < x`.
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
                            // The condition compares the operand, which the
                            // CASE computes one time, with the value.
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
                // The comparison of the left side of IN with the column of
                // the subquery, as the test expression of PostgreSQL's
                // SubLink: the column is a CaseTest node.
                Expr::SubqueryResult {
                    subquery_id,
                    lhs: Some(lhs),
                    not_in,
                    query_type:
                        ast::SubqueryType::In {
                            cursor_id,
                            affinity_str,
                            tests: _tests,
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
                            tests: vec![ast::InColumnTest {
                                operator,
                                input_collation,
                                value,
                            }],
                        },
                    };
                }
                kept @ (Expr::Column { .. }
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

        fn call(
            &mut self,
            call: &mut Expr,
            shape: CallShape,
            context: &dyn BoundTypes,
        ) -> Result<ChosenCall> {
            let name = match &*call {
                Expr::FunctionCall { name, .. } | Expr::FunctionCallStar { name, .. } => {
                    name.as_str().to_lowercase()
                }
                other => unreachable!("not a call: {other}"),
            };
            let types: Vec<TypeId> = match &*call {
                Expr::FunctionCall { args, .. } => {
                    args.iter().map(|arg| self.type_of(arg, context)).collect()
                }
                _ => vec![],
            };
            let names: Vec<&str> = types.iter().map(|ty| type_name(*ty)).collect();
            self.log(format!(
                "call {name}({}){}{}{}{}{}",
                if shape.star {
                    "*".to_string()
                } else {
                    names.join(", ")
                },
                if shape.distinct { " distinct" } else { "" },
                if shape.ordered { " ordered" } else { "" },
                if shape.filter { " filter" } else { "" },
                if shape.over { " over" } else { "" },
                if shape.within_group {
                    " within_group"
                } else {
                    ""
                },
            ));
            // A call with OVER is a window call, also when its function is
            // an aggregate (PostgreSQL's ParseFuncOrColumn).
            let chosen = |function, kind, result| ChosenCall {
                target: CallTarget::Function(function),
                kind: if shape.over { CallKind::Window } else { kind },
                result: plain(result),
                input_collation: CollationId::NONE,
            };
            // Gives the one argument of the call the type `ty`, when it is
            // a constant with no type.
            let settle_argument = |typer: &mut Self, call: &mut Expr, ty: TypeId| {
                if let Expr::FunctionCall { args, .. } = call {
                    typer.settle(&mut args[0], ty, context);
                }
            };
            match (name.as_str(), types.as_slice()) {
                ("count", []) if shape.star => {
                    return Ok(chosen(COUNT_STAR, CallKind::Aggregate, INT))
                }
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
                    return Ok(chosen(LIST, CallKind::Aggregate, TEXT));
                }
                // An aggregate for which the dialect has no code.
                ("nocode_agg", [INT]) => return Ok(chosen(NOCODE_AGG, CallKind::Aggregate, INT)),
                ("rank", []) => return Ok(chosen(RANK, CallKind::Window, INT)),
                _ => {}
            }
            if let Some((node, result)) = self.special_call(&name, &types, call, context)? {
                *call = typed(node);
                // The node calls no function. The test dialect reads the
                // name as the name of the type of the node, as PostgreSQL
                // reads the call form of a cast.
                return Ok(ChosenCall {
                    target: CallTarget::Cast(result),
                    kind: CallKind::Scalar,
                    result: plain(result),
                    input_collation: CollationId::NONE,
                });
            }
            // A function is the call when it has the name and the count of
            // arguments, and each argument has the type of the function or
            // is a constant with no type.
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

        fn finish(
            &mut self,
            expr: &mut Expr,
            place: ExprPlace,
            context: &dyn BoundTypes,
        ) -> Result<()> {
            self.log(format!("finish {place:?}"));
            let wanted = match place {
                ExprPlace::Condition { clause } => Some((BOOL, clause)),
                ExprPlace::RowCount { clause } => Some((INT, clause)),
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
            } else if matches!(place, ExprPlace::SortOrGroup) {
                self.settle(expr, TEXT, context);
            }
            Ok(())
        }

        fn assign(
            &mut self,
            expr: &mut Expr,
            target: &AssignTarget<'_>,
            context: &dyn BoundTypes,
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

        fn function_result(
            &mut self,
            body: &mut Expr,
            result: ValueType,
            context: &dyn BoundTypes,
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

        // As PostgreSQL does not call a strict function with a NULL
        // argument: a body that calls a function that is not strict gives
        // its value only when no parameter is NULL.
        fn strict_function_body(
            &mut self,
            body: &mut Expr,
            parameters: &[DialectType],
            context: &dyn BoundTypes,
        ) -> Result<()> {
            let mut strict = true;
            turso_core::walk_expr(body, &mut |node: &Expr| {
                if let Expr::Typed(typed) = node {
                    strict &= typed
                        .function()
                        .and_then(find_function)
                        .is_none_or(|function| function.strict);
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
            contexts: &[&dyn BoundTypes],
            place: UnifyPlace,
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
            context: &dyn BoundTypes,
        ) -> Result<()> {
            self.log(format!("finish_result_list {usage:?} {}", columns.len()));
            if usage == ResultListUse::Query {
                for column in columns.iter_mut() {
                    self.settle(column, TEXT, context);
                }
            }
            Ok(())
        }

        fn function_columns(
            &self,
            _call: &Expr,
            _name: &str,
            _alias: Option<&str>,
            _columns: Option<&turso_core::ast::TableCallColumns>,
            _context: &dyn BoundTypes,
        ) -> Result<(String, Vec<(String, ValueType)>)> {
            unreachable!("the test dialect chooses no function in FROM")
        }

        fn value_type(&self, expr: &Expr, context: &dyn BoundTypes) -> ValueType {
            match expr {
                // The type of GREATEST and LEAST is the type of the
                // arguments, which the typer reads from them, as
                // PostgreSQL's exprTypmod reads the modifier.
                Expr::Typed(typed) => match &**typed {
                    Typed::MinMax { args, .. } => self.value_type(&args[0], context),
                    _ => typed.value_type(BOOL),
                },
                Expr::Column { table, column, .. } => context.column_type(*table, *column),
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
}

/// Makes a database with the tables `t(a INTEGER, b TEXT)`, with a unique
/// index on `a`, `u(a INTEGER, c TEXT)` and `d(a INTEGER, b TEXT DEFAULT 8)`.
/// SQLite's dialect creates the tables, because the code generator does not
/// make code for typed nodes yet. Returns the dialect that types.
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

/// The database of [typing_schema], opened with the dialect that types.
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

/// The error of a statement that needs a comparison of keys whose order is
/// not the engine's order of their stored values.
const NO_ENGINE_ORDER: &str = "a key that the engine cannot compare as the dialect does";

/// Prepares `sql` and checks the hooks that name binding called, and that
/// the error of the statement has the text `error`.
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

/// The typer converts the DEFAULT of a column to the type of the column when
/// the schema is loaded, and the statement that prepares has the parameter
/// types of the typer.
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

/// Name binding gives each node to the typer after the children of the node, and
/// completes each clause with its place. The result list is complete last, as
/// PostgreSQL's transformSelectStmt completes it.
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
        &["type_node Column", "call count(*)", "finish Result", "type_node Column", "type_node Literal", "type_node Binary", "finish Condition { clause: \"WHERE\" }", "call count(*)", "finish Result", "type_node Literal", "type_node Binary", "finish Condition { clause: \"HAVING\" }", "type_node Column", "finish SortOrGroup", "type_node Column", "finish SortOrGroup", "type_node Literal", "finish RowCount { clause: \"LIMIT\" }", "type_node Literal", "finish RowCount { clause: \"OFFSET\" }", "finish Result", "finish Result", "finish_result_list Query 2", "finish_statement"],
        None,
    );
    check(
        "SELECT a FROM t LIMIT 'x'",
        &[
            "type_node Column",
            "type_node Literal",
            "finish RowCount { clause: \"LIMIT\" }",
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
}

/// An error of the typer is the error of the statement, and name binding calls
/// no hook after it.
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
    check(
        "SELECT rowid FROM t",
        &[],
        Some("the row id of a table has no type in this dialect"),
    );
}

/// The arms of a set operation and the rows of a VALUES list get their common
/// types from the typer. A set operation of three arms is two operations, the
/// first one on the left, as in PostgreSQL's transformSetOperationTree.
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

/// The typer converts each value of an INSERT to its column.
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
    // The column `a` that the INSERT leaves out has no DEFAULT. The typer
    // gets the NULL that the column stores, so that it can check the NULL
    // against the type of the column.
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

/// The typer converts each value of a SET to its column, in UPDATE and in ON
/// CONFLICT DO UPDATE, and completes the conflict target as an index key.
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
    check(
        "UPDATE t SET (a, b) = (SELECT a, c FROM u)",
        &[
            "type_node Column",
            "type_node Column",
            "finish Result",
            "finish Result",
            "finish_result_list Query 2",
            "type_node SubqueryResult",
        ],
        Some("does not type a SET of several columns to one row value yet"),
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

/// A RETURNING list is complete as the result list of a query is.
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

/// The typer chooses the equality of the columns that JOIN USING names, and
/// types the condition of JOIN ON.
#[test]
fn typer_types_join_conditions() {
    let (dialect, _db, conn) = typing_db("typer_types_join_conditions.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT * FROM t JOIN u USING (a)",
        &[
            "unify JoinUsing integer, integer",
            "type_node Unresolved",
            "finish Condition { clause: \"JOIN/USING\" }",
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

/// The two queries of a recursive CTE are the arms of a set operation. The
/// recursive query reads the type that the typer declares for each column of
/// the first query, and the typer checks that type against the common type.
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

/// A subquery is complete before the typer gets its result, and a query that
/// reads a subquery in FROM or a CTE reads the types of its columns.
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
            "finish RowCount { clause: \"LIMIT\" }",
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

/// The typer chooses an aggregate after the arguments, the ORDER BY and the
/// FILTER of the call are typed and complete.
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

/// The typer chooses the function of a window call. The engine has no typed
/// node for the call yet, so the statement fails after that.
#[test]
fn typer_chooses_window_calls() {
    let (dialect, _db, conn) = typing_db("typer_chooses_window_calls.db");
    let check = |sql, hooks: &[&str], error| assert_typer_hooks(&dialect, &conn, sql, hooks, error);
    check(
        "SELECT rank() OVER (ORDER BY a) FROM t",
        &["call rank() over"],
        Some("does not type a window function call yet"),
    );
    check(
        "SELECT sum(a) OVER () FROM t",
        &["type_node Column", "call sum(integer) over"],
        Some("does not type a window function call yet"),
    );
}

/// The typer types each parameter.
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

/// Name binding checks each complete expression. A node that the typer did
/// not replace is an error in the typer, so the check panics.
#[test]
#[should_panic(expected = "the typer of the dialect left the Literal node in a bound expression")]
fn typer_must_replace_each_node() {
    let (dialect, _db, conn) = typing_db("typer-invariant.db");
    dialect.keep_literals();
    let _ = conn.prepare("SELECT 'x'");
}

/// A new database of the dialect that types, with no table.
fn typed_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let dialect = Arc::new(typing::TypingDialect::default());
    let db = open_db(&io, path, dialect.clone()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (dialect, db, conn)
}

/// A new database of the dialect that types, with the table
/// `t(a INTEGER, b TEXT)` and its rows `(1, 'x')`, `(2, 'Y')` and
/// `(3, NULL)`. The dialect creates and fills the table.
fn typed_table_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let (dialect, db, conn) = typed_db(path);
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'Y'), (3, NULL)")
        .unwrap();
    dialect.take_log();
    dialect.reset_calls();
    (dialect, db, conn)
}

/// Each row of `rows` as a text: `|` is between the columns, NULL is `NULL`,
/// a text is in quotes, and a blob is `x'..'` in hexadecimal. The text shows
/// the stored form of each value, which is what a statement of a dialect
/// that types returns.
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

/// Checks that `sql` fails when it is prepared, with SQLSTATE 0A000 and a
/// message that has the text `message`.
#[track_caller]
fn assert_not_supported(conn: &Arc<Connection>, sql: &str, message: &str) {
    match conn.prepare(sql).err() {
        Some(LimboError::NotSupported(actual)) if actual.contains(message) => {}
        other => panic!("{sql}: the error is {other:?}, and the test expects {message}"),
    }
}

/// The code of the dialect computes each value, and the engine computes none
/// with a rule of its own. The rules of the test dialect are not the rules
/// of the engine: the engine says that `3 % 4` is 3, that `'ab' = 'AB'` is
/// false, and that the integer 5 in a text column is `'5'`.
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
    // The assignment cast of the dialect writes the stored value.
    conn.execute("INSERT INTO t VALUES (4, 5)").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT b FROM t WHERE a = 4"), ["'#5'"]);
    assert_eq!(dialect.calls("int_to_text"), 1);
}

/// CREATE TABLE AS declares each column with the type name that the typer
/// gives for the type of its values, and the typer reads the column back
/// with that type. Before the typer gave the names, the engine asked for the
/// affinity of a typed node and panicked.
#[test]
fn typer_declares_the_columns_of_create_table_as() {
    let (_dialect, _db, conn) = typed_table_db("typer_declares_create_table_as.db");
    conn.execute("CREATE TABLE u AS SELECT a, b, a < 2 AS c, a + a AS d FROM t")
        .unwrap();
    // The typer types the new columns: `+` takes integers only, `||` takes
    // text only, and WHERE takes a boolean only.
    assert_eq!(
        typed_rows(&conn, "SELECT a + d, b || 'z' FROM u WHERE c"),
        ["3|'xz'"]
    );
}

/// The typer reads the collation of a column, so a collation that the engine
/// does not have is no error. Before, the engine looked up the name in its
/// own collations and failed.
#[test]
fn typer_reads_the_collation_of_a_column() {
    let (_dialect, _db, conn) = typed_db("typer_reads_the_collation_of_a_column.db");
    conn.execute(r#"CREATE TABLE c (v TEXT COLLATE "C")"#)
        .unwrap();
    conn.execute("INSERT INTO c VALUES ('x')").unwrap();
    assert_eq!(typed_rows(&conn, "SELECT v || 'y' FROM c"), ["'xy'"]);
}

/// The instruction that calls a function does not call a strict function
/// with a NULL argument, and calls each other function.
/// A call of a function written in SQL is replaced with the body of the
/// function, with the arguments in place of the parameters, as PostgreSQL
/// inlines it. The function itself has no code to run.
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
    // A strict function gives NULL for a NULL argument, also when its body
    // calls a function that is not strict: the typer makes the body so, and
    // the argument takes the place of the parameter that the typer wrote.
    dialect.reset_calls();
    assert_eq!(
        typed_rows(&conn, "SELECT strict_nz(nullif(a, 1)) FROM t"),
        ["NULL", "2", "3"]
    );
    assert_eq!(dialect.calls("nz"), 2);
    conn.close().unwrap();
}

/// The body of a function written in SQL can have a subquery that reads a
/// table. The arguments of each call go into the subquery before it is
/// planned, so the subquery reads the row of the call, and two calls do not
/// share one result.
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
    // The subquery computes the argument for each row that it reads, so an
    // argument that the query of the call must compute one time is refused.
    for (sql, message) in [
        (
            "SELECT c_of(tick(a)) FROM t",
            "that reads a volatile argument in a subquery of its body",
        ),
        (
            "SELECT c_of(count(*)) FROM t",
            "that reads an argument with an aggregate call or a subquery in a subquery of its body",
        ),
        (
            "SELECT c_of((SELECT 1))",
            "that reads an argument with an aggregate call or a subquery in a subquery of its body",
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

/// A level of an expression that is a function call takes the most stack to
/// compile. The body of `deep` has 40 such levels. A call of it 40 such
/// levels below the top of an expression makes 80 levels, which do not fit
/// in a stack of 2 MiB, so the call is refused and not compiled.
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

/// A volatile function and a stable function run for each row. An immutable
/// function on constants runs one time for the statement. PostgreSQL does
/// the same: it computes ahead only an immutable function.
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

/// An error of the code of the dialect is the error of the statement, with
/// no change.
#[test]
fn typer_passes_the_errors_of_the_code_on() {
    let (_dialect, _db, conn) = typed_table_db("typer_passes_the_errors_of_the_code_on.db");
    let check = |sql: &str, code: &str, message: &str| match typed_error(&conn, sql) {
        LimboError::Dialect(error) => {
            assert_eq!(
                (error.code, error.message.as_str()),
                (code, message),
                "{sql}"
            );
        }
        other => panic!("{sql}: {other:?}"),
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

/// A statement that needs code that the dialect does not have fails when it
/// is prepared, with the error of the dialect.
#[test]
fn typer_refuses_a_statement_whose_code_the_dialect_does_not_have() {
    let (_dialect, _db, conn) = typed_table_db("typer_refuses_a_statement_with_no_code.db");
    assert_not_supported(&conn, "SELECT nocode(1)", "no code for function 9108");
    assert_not_supported(
        &conn,
        "SELECT a FROM t WHERE nocode(a) = 1",
        "no code for function",
    );
    assert_not_supported(&conn, "SELECT current_time", "no code for SqlValue");
    assert_not_supported(&conn, "SELECT arr2(arr(1))", "no code for Array");
    assert_not_supported(
        &conn,
        "SELECT CAST(a AS PAIR) FROM t",
        "no code for function 9124",
    );
    assert_not_supported(
        &conn,
        "SELECT CAST(CAST(b AS VARCHAR) AS INTEGER) FROM t",
        "no code for function 9125",
    );
}

/// IS DISTINCT FROM and NULLIF call the equality function only on two values
/// that are not NULL.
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

/// `x = ANY (array)` and `x = ALL (array)` stop at the element that decides
/// the result, and follow the NULL rules of PostgreSQL's
/// ExecEvalScalarArrayOp.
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
    // A NULL element gives NULL when no element is true. The strict function
    // does not run for it.
    check("SELECT eq_any(5, arr(1, NULL, 2))", &["NULL"], "int_eq", 2);
    check("SELECT eq_any(2, arr(1, NULL, 2))", &["1"], "int_eq", 2);
    // ALL is false at the first false element.
    check("SELECT eq_all(1, arr(1, 1))", &["1"], "int_eq", 2);
    check("SELECT eq_all(1, arr(1, 2, 1))", &["0"], "int_eq", 2);
    check("SELECT eq_all(1, arr(1, NULL))", &["NULL"], "int_eq", 1);
    check("SELECT eq_all(1, arr(NULL, 2))", &["0"], "int_eq", 1);
    // A NULL scalar gives NULL for a strict function, with no call.
    check("SELECT eq_any(NULL, arr(1, 2))", &["NULL"], "int_eq", 0);
    // An array with no element gives false for ANY and true for ALL, also
    // for a NULL scalar.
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
    // A function that is not strict runs on a NULL scalar and on a NULL
    // element.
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
    // The dialect gives the elements one time for each row.
    assert_eq!(dialect.calls("array_elements"), 3);
}

/// A cast that keeps the stored value runs no code. A cast through text runs
/// the output function of the source type and the input function of the
/// target type, as PostgreSQL's ExecEvalCoerceViaIO does.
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
    // The output function does not run on NULL. The input function runs on
    // a NULL text only when it is not strict.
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
    // The collation of an expression is the collation of the call site.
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

/// The dialect builds each array, row and value of a type that is stored as
/// a blob, and the engine reads no byte of them. An array cast runs the cast
/// of the element for each element, also for a NULL element.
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
    // The cast of the element runs for each of the three elements: the
    // output function for the two that are not NULL, and the input
    // function, which is not strict, for each. The two casts to text run
    // the input function too.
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

/// CASE computes its operand one time, and computes only the conditions up
/// to the first true one and the result of that one.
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

/// COALESCE stops at the first argument that is not NULL. GREATEST and LEAST
/// skip NULL arguments and call the comparison function of the type.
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

/// A statement reads the value of a parameter in the stored form of the type
/// that the typer gave the parameter.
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

/// A constant is in the stored form of its type, also the float NaN of a
/// dialect whose floats have NaN.
#[test]
fn typer_runs_constants_in_stored_form() {
    let (_dialect, _db, conn) = typed_table_db("typer_runs_constants_in_stored_form.db");
    assert_eq!(
        typed_rows(&conn, "SELECT 7, 'k', NULL, nan() FROM t WHERE a = 1"),
        ["7|'k'|NULL|NaN"]
    );
}

/// A prepared statement reports the type that the typer gave each result
/// column. PostgreSQL describes the columns to the client with them.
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

/// As [typed_table_db], with the table `u(a INTEGER, c TEXT)` and its rows
/// `(1, 'one')`, `(3, 'three')` and `(NULL, 'none')` too.
fn typed_tables_db(path: &str) -> (Arc<typing::TypingDialect>, Arc<Database>, Arc<Connection>) {
    let (dialect, db, conn) = typed_table_db(path);
    conn.execute("CREATE TABLE u (a INTEGER, c TEXT)").unwrap();
    conn.execute("INSERT INTO u VALUES (1, 'one'), (3, 'three'), (NULL, 'none')")
        .unwrap();
    dialect.take_log();
    dialect.reset_calls();
    (dialect, db, conn)
}

/// A condition keeps a row only when its value is true: not when it is
/// false, and not when it is NULL.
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

/// LIMIT and OFFSET read a count that the code of the dialect computed.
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

/// INSERT, UPDATE and DELETE store and read each value through the code of
/// the dialect.
#[test]
fn typer_runs_insert_update_and_delete() {
    let (dialect, _db, conn) = typed_tables_db("typer_runs_insert_update_and_delete.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    conn.execute("CREATE TABLE d (a INTEGER, b TEXT DEFAULT 8, c INTEGER DEFAULT (2 % 3))")
        .unwrap();
    // The cast of the dialect converts the DEFAULT of a text column.
    conn.execute("INSERT INTO d (a) VALUES (1)").unwrap();
    conn.execute("INSERT INTO d VALUES (2, 7, 5 + 1), (3, 'k', NULL)")
        .unwrap();
    conn.execute("INSERT INTO d DEFAULT VALUES").unwrap();
    check(
        "SELECT a, b, c FROM d",
        &["1|'#8'|23", "2|'#7'|6", "3|'k'|NULL", "NULL|'#8'|23"],
    );
    // INSERT from a query: an integer of the query becomes text with the
    // cast of the dialect.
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
    // UPDATE with a condition and with values of the dialect.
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
    // DELETE with a condition of the dialect.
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

/// RETURNING computes its values with the code of the dialect, from the row
/// that the statement wrote or deleted.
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

/// A CHECK constraint and the condition of a partial index are conditions
/// of the dialect.
#[test]
fn typer_runs_check_constraints_and_partial_indexes() {
    let (_dialect, _db, conn) = typed_db("typer_runs_check_constraints.db");
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    conn.execute(
        "CREATE TABLE c (a INTEGER CHECK (a < 10), b TEXT, CHECK (b = 'ok' OR a % 1 = 11))",
    )
    .unwrap();
    // The equality of the dialect ignores the case, and a CHECK accepts a
    // NULL condition.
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

/// A table keeps each value in the stored form that the code of the dialect
/// gave it. The affinity that SQLite's rules give a column from the name of
/// its type converts no value: with it, the four values of the first row
/// would be `12|'1'|7|5.0`.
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
    // The code reads the stored form from the table: each code of the test
    // dialect fails on a value that is not in the stored form of its type.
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

/// A NULL LIMIT is no LIMIT and a NULL OFFSET is no OFFSET. A scalar
/// subquery keeps its constant LIMIT.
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

/// The dialect tests each LIMIT and each OFFSET, the OFFSET first, wherever
/// the query is.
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
                assert_eq!(error.message, format!("negative {clause}"), "{sql}")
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

/// `x IN (subquery)` compares with the `=` operator that the typer chooses
/// for the left side and the column of the subquery. It runs when a search
/// in the stored values runs that operator: in the engine's order for the
/// integers of the test dialect, and in the order of text_cmp for two
/// texts, which finds 'x' equal to 'X'. A search in an order that is not
/// the engine's runs only an operator of one type. The statement is refused
/// when no search runs the operator in both directions, as for an INTEGER
/// and a BIGINT. A pair of types with no `=` operator is the error of the
/// dialect.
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
    // The dialect states the engine's order for a BIGINT key and an INTEGER
    // value only, and the optimizer could search an index of `a` with each
    // stored BIGINT.
    conn.execute("CREATE TABLE big (b BIGINT)").unwrap();
    let message = "IN (subquery) on values that the engine cannot compare as the dialect does";
    assert_not_supported(
        &conn,
        "SELECT a FROM t WHERE a IN (SELECT b FROM big)",
        message,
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

/// The column of a VALUES list in IN has the type that the typer gave it.
#[test]
fn typer_runs_in_of_values() {
    let (_dialect, _db, conn) = typed_tables_db("typer_runs_in_of_values.db");
    assert_eq!(
        typed_rows(&conn, "SELECT 1 IN (VALUES (1)), 2 IN (VALUES (1), (3))"),
        ["1|0"]
    );
}

/// A call in FROM goes to the typer, which chooses the function. The test
/// dialect has no generate_series, so the call is an error, and the
/// generate_series module of the engine does not run.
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

/// A module that declares its columns with `schema` and returns the rows of
/// [TestCatalogTable].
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

/// A database of the dialect that types, with the module `declared` that
/// declares its columns with `schema`.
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

/// In a dialect that types, a column of a virtual table whose declared type
/// the dialect does not have is an error that names the table and the
/// column. The table does not get a column without a type.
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

/// HIDDEN in the declared type of a column of a virtual table marks the
/// column, and the typer types the rest of the declared type.
#[test]
fn typer_types_a_hidden_column_of_a_virtual_table() {
    let conn = typed_db_with_module("CREATE TABLE x (value INTEGER, arg INTEGER HIDDEN)");
    conn.execute("CREATE VIRTUAL TABLE v USING declared")
        .unwrap();
    assert_eq!(typed_rows(&conn, "SELECT value, arg FROM v"), ["42|NULL"]);
}

/// The typer looks up a name without a namespace in the namespaces where the
/// statement looks up a table: a statement and a column definition get the
/// search order of the connection.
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

/// The code of the dialect keeps the state of each aggregate call: the
/// engine starts a state for each group, gives it each row that FILTER and
/// DISTINCT keep, and asks it for the value one time.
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
        // The code gets a NULL argument too, and decides what it does.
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
    // The value of an aggregate is an operand of the code of the dialect.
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
    // Groups. The engine's order of two stored integers is the order of the
    // dialect.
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
    // DISTINCT in a call, on a type whose equality is the engine's.
    check(
        "SELECT count(DISTINCT a), sum(DISTINCT a), count(a) FROM t",
        &["3|6|5"],
    );
}

/// An aggregate call that the engine cannot run as the dialect says is
/// refused when the statement is prepared.
#[test]
fn typer_refuses_aggregate_calls_that_the_engine_cannot_run() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_aggregate_calls.db");
    assert_not_supported(
        &conn,
        "SELECT nocode_agg(a) FROM t",
        "no code for aggregate 9131",
    );
    let error = typed_error(&conn, "SELECT a FROM t WHERE sum(a) = 1");
    assert!(error.to_string().contains("misuse of aggregate"), "{error}");
}

/// The table `k(a INTEGER, n ABSINT, b TEXT)` of the test dialect. The engine
/// orders no key of `n` and `b` as the dialect does: the dialect orders `n` by
/// the absolute value, and `b` in reverse and without case.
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

/// ORDER BY uses the comparison function of the type of each key. The engine
/// decides only the place of a NULL.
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
    // The engine's order of an integer key together with a key of the dialect.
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
    // The collation of the key reaches the comparison: with it, the case of a
    // letter counts.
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

/// GROUP BY, DISTINCT and the DISTINCT of an aggregate call find equal keys
/// with the comparison function of their type. The group has the values of the
/// first of its rows in the order of the scan.
#[test]
fn typer_groups_and_deduplicates_with_the_comparison_of_the_dialect() {
    let (dialect, _db, conn) = typed_keys_db("typer_groups_and_deduplicates.db");
    let check = |sql: &str, rows: &[&str]| {
        dialect.reset_calls();
        assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
        let calls = dialect.calls("abs_cmp.keys") + dialect.calls("text_cmp.keys");
        assert!(calls > 0, "{sql} calls no comparison of the dialect");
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
    // A DISTINCT aggregate gets its values in the order of their type, and
    // the first of the values that are equal.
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
    // The keys of one group are no duplicates of the keys of another group.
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

/// UNION ALL gives the rows of each arm, converted to the common type that
/// the typer chose. It compares no rows, so a column can have a type with no
/// equality. ORDER BY sorts with the comparison function of the type of the
/// column.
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
    // The typer converts the constant with no type and the integer arm to
    // the type of the other arm.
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
    // ORDER BY: the order of ABSINT is by the absolute value, and the order
    // of TEXT is in reverse and without case. Equal keys keep the order of
    // the arms.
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
    // A sort key of a type with no order has the error of the dialect.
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

/// UNION, INTERSECT and EXCEPT find equal rows with the comparison function
/// of the type of each column: `3` and `-3` are one value of ABSINT, and `b`
/// and `B` are one text. Two NULLs are one value. The journal mode does not
/// change it: the rows are in temporary indexes.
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
            assert!(calls > 0, "{sql} calls no comparison of the dialect");
        };
        // The rows come from the index in the order of the dialect, and the
        // index keeps the first of the rows that are equal.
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
        // The engine's order of integers needs no call.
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
        // The typer converts the integer arm to ABSINT, so `-3` of that arm
        // is a duplicate of `3`.
        conn.execute("CREATE TABLE m (i INTEGER)").unwrap();
        conn.execute("INSERT INTO m VALUES ('-3'), ('-1'), (7)")
            .unwrap();
        check(
            "SELECT n FROM k WHERE a = 3 UNION SELECT i FROM m",
            &["-1", "3", "7"],
        );
        // The first operator removes duplicates of integers, and the second
        // operator makes the column an ABSINT: the engine would remove the
        // duplicates of the ABSINT values.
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
        // A type with no equality has the error of the dialect.
        let error = typed_error(&conn, "SELECT pair(a, a) FROM k UNION SELECT pair(1, 2)");
        assert!(
            error
                .to_string()
                .contains("could not identify an equality operator for type pair"),
            "{error}"
        );
    }
}

/// A recursive CTE runs its recursive query on each row that it gave before.
/// UNION ALL compares no rows. UNION gives a row one time, and finds a row
/// that it gave with the comparison function of the type of each column: `b`
/// and `B` are one text. The journal mode does not change it.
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
        // PostgreSQL finds the rows of a recursive UNION in a hash table,
        // and ABSINT has no hash function: the dialect refuses it.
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
        // The engine runs the recursive query for each row and not for each
        // step, so these give other rows than in PostgreSQL.
        assert_not_supported(
            &conn,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT DISTINCT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            "DISTINCT in the recursive term of a recursive query",
        );
        // The dialect refuses an aggregate function in the recursive query
        // with its own error. An aggregate function of a subquery is not
        // one of the recursive query.
        let error = conn
            .prepare("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT sum(n) FROM r WHERE n < 3) SELECT n FROM r")
            .err()
            .map(|error| error.to_string());
        assert_eq!(
            error.as_deref(),
            Some("aggregate functions are not allowed in a recursive query's recursive term")
        );
        check(
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + (SELECT count(*) FROM e WHERE a < 2) FROM r WHERE n < 3) SELECT n FROM r",
            &["1", "2", "3"],
        );
        assert_not_supported(
            &conn,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 GROUP BY n) SELECT n FROM r",
            "GROUP BY or a window function in the recursive term of a recursive query",
        );
        assert_not_supported(
            &conn,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 UNION ALL SELECT n + 2 FROM r WHERE n < 3) SELECT n FROM r",
            "a recursive query whose recursive term is a set operation",
        );
        assert_not_supported(
            &conn,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 ORDER BY 1) SELECT n FROM r",
            "ORDER BY in a recursive query is not implemented",
        );
    }
}

/// A dialect can give the names of a WITH clause without RECURSIVE only to
/// the queries after each query. The own name of a query and the name of a
/// later query are then names of tables, or of queries of a WITH clause
/// around this one.
#[test]
fn plain_with_query_sees_only_the_queries_before_it() {
    let (_dialect, _db, conn) = typed_db("plain_with_query_sees_only_the_queries_before_it.db");
    conn.execute("CREATE TABLE x (n INTEGER)").unwrap();
    conn.execute("INSERT INTO x VALUES (10), (20)").unwrap();
    conn.execute("CREATE TABLE b (v INTEGER)").unwrap();
    conn.execute("INSERT INTO b VALUES (7)").unwrap();
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    // The query reads the table of its own name.
    check(
        "WITH x AS (SELECT n + 1 AS n FROM x) SELECT n FROM x",
        &["11", "21"],
    );
    // The first query reads the table `b`, and the statement reads the
    // query `b`.
    check(
        "WITH a AS (SELECT v FROM b), b AS (SELECT 1 AS v) SELECT a.v, b.v FROM a, b",
        &["7|1"],
    );
    // No table has the name, so the query has nothing to read.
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
    // With RECURSIVE each query sees all queries of the clause.
    check(
        "WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 3) SELECT n FROM x",
        &["1", "2", "3"],
    );
    check(
        "WITH RECURSIVE a AS (SELECT v FROM b), b AS (SELECT 1 AS v) SELECT v FROM a",
        &["1"],
    );
    // The name of a later query is the name of a query of the WITH clause
    // around this one, before it is the name of a table.
    check(
        "WITH b AS (SELECT 5 AS v) SELECT av, bv FROM (WITH a AS (SELECT v FROM b), b AS (SELECT 6 AS v) SELECT a.v AS av, b.v AS bv FROM a, b) s",
        &["5|6"],
    );
    // A query that reads an earlier query of the same name in the clause
    // around it: the second `x` is the first one.
    check(
        "WITH x AS (SELECT 1 AS n) SELECT n FROM (WITH x AS (SELECT n + 1 AS n FROM x) SELECT n FROM x) s",
        &["2"],
    );
}

/// The engine makes the result list of a join in parentheses again after the
/// plan of the join completed its own list, so that the query around the join
/// can read each column of each table. A dialect that types completes this
/// list too, and it has no column for a row id, which has no type.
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
    // The row id of a table in the join is not a column of the join.
    let error = typed_error(
        &conn,
        "SELECT b.rowid FROM a JOIN (b JOIN c ON b.y < c.z) ON true",
    );
    assert!(error.to_string().contains("no such column"), "{error}");
    // FIXME(pg-typer-hooks): the column that a FULL JOIN USING merges needs
    // a typed COALESCE, so the star of the join refuses it.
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

/// A GROUP BY or ORDER BY term that names the alias of a result column with
/// a subquery. In this dialect the term is a copy of the value of the column,
/// and the subquery of the copy has a new id. The typer reads the types of
/// the columns of the copy by that id.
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

/// A dialect can let a term of the ORDER BY of a compound SELECT be only the
/// number of a result column, or the name of one result column of the first
/// SELECT. The engine then looks at no other SELECT and at no collation of
/// its own.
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
        // The name of a column of the second SELECT.
        (
            "SELECT a AS x FROM t UNION ALL SELECT 0 AS y ORDER BY y",
            "column \"y\" does not exist",
        ),
        // The name of the table column, which the result column does not have.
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

/// A dialect can refuse a JOIN USING whose column name is the name of two
/// columns of one side of the join. The engine counts the columns that the
/// side gives to the query: a column that an earlier USING merged is one.
#[test]
fn dialect_refuses_a_using_name_that_one_side_has_twice() {
    let (_dialect, _db, conn) =
        typed_table_db("dialect_refuses_a_using_name_that_one_side_has_twice.db");
    conn.execute("CREATE TABLE u (a INTEGER, c INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO u VALUES (1, 10), (3, 30)")
        .unwrap();
    let check = |sql: &str, rows: &[&str]| assert_eq!(typed_rows(&conn, sql), rows, "{sql}");
    check("SELECT a, c FROM t JOIN u USING (a)", &["1|10", "3|30"]);
    // The first USING merges `a`, so the left side of the second join has it
    // one time.
    check(
        "SELECT a FROM t JOIN u USING (a) JOIN u AS v USING (a)",
        &["1", "3"],
    );
    for (sql, side) in [
        (
            "SELECT 1 FROM t JOIN (SELECT 1 AS a, 2 AS a) s USING (a)",
            "Right",
        ),
        (
            "SELECT 1 FROM (SELECT 1 AS a, 2 AS a) s JOIN t USING (a)",
            "Left",
        ),
        (
            "SELECT 1 FROM t JOIN u ON t.a = u.a JOIN u AS v USING (a)",
            "Left",
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN u AS v ON u.a = v.a) USING (a)",
            "Right",
        ),
        (
            "SELECT 1 FROM (SELECT 1 AS a, 2 AS a) s NATURAL JOIN t",
            "Left",
        ),
    ] {
        let found = typed_error(&conn, sql).to_string();
        let expected = format!("USING column a is two times on the {side} side");
        assert!(found.contains(&expected), "{sql}: {found}");
    }
}

/// ORDER BY in an aggregate call gives the rows of each group to the code of
/// the aggregate in the order of the dialect.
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

/// An error of the comparison function is the error of the statement.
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
        assert!(
            matches!(&error, LimboError::Dialect(error) if error.code == "22000"),
            "{sql}: {error:?}"
        );
    }
    // The key is compared with no other key.
    assert_eq!(
        typed_rows(&conn, "SELECT b FROM k WHERE a = 7 ORDER BY b"),
        ["'!'"]
    );
    assert_eq!(typed_rows(&conn, "SELECT count(*) FROM k"), ["7"]);
}

/// A sort that does not fit in memory writes sorted chunks to a file and
/// merges them. The merge uses the comparison function of the dialect too, and
/// an error that the function raises in the merge ends the statement.
#[test]
fn typer_merges_sorted_chunks_with_the_comparison_of_the_dialect() {
    let (dialect, _db, conn) = typed_keys_db("typer_merges_sorted_chunks.db");
    conn.execute("CREATE TABLE big (a INTEGER, n ABSINT, b TEXT)")
        .unwrap();
    const ROWS: i64 = 600;
    let filler = "x".repeat(1000);
    for first in (0..ROWS).step_by(100) {
        // Each value of `n` from 0 to 599 one time, half of them negative, in
        // an order that is not sorted.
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
    // The last row to come is alone in its chunk, or with few others, so the
    // merge compares it too.
    conn.execute("INSERT INTO big VALUES (600, 600, '!')")
        .unwrap();
    let error = typed_error(&conn, "SELECT n FROM big ORDER BY b");
    assert!(
        matches!(&error, LimboError::Dialect(error) if error.code == "22000"),
        "{error:?}"
    );
}

/// A type with no order and no equality has the error of the dialect.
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

/// A sort, group or DISTINCT key that is an expression of the dialect runs
/// when the engine's comparison is the order of its type. The engine then
/// calls no comparison code of the dialect.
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

/// The typer alone decides which type a column can have. The engine has rules
/// for the types that it knows, such as an array only in a STRICT table. A
/// table with the types of the typer is not STRICT
/// ([typer_refuses_a_strict_table]).
#[test]
fn typer_decides_the_types_of_columns() {
    let (_dialect, _db, conn) = typed_tables_db("typer_decides_the_types_of_columns.db");
    conn.execute("CREATE TABLE k (a INTEGER[], p PAIR)")
        .unwrap();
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

/// A table whose columns have the types of the typer is not STRICT. STRICT
/// is the type check of the engine, and a typed column has the type check of
/// its typer. CREATE TABLE AS has no STRICT in its syntax, and its table is
/// not STRICT.
#[test]
fn typer_refuses_a_strict_table() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_a_strict_table.db");
    for sql in [
        "CREATE TABLE s (a INTEGER) STRICT",
        "CREATE TABLE s (a INTEGER PRIMARY KEY, b TEXT) STRICT",
        "CREATE TABLE s (a nosuch) STRICT",
    ] {
        assert_not_supported(
            &conn,
            sql,
            "a STRICT table with columns that have the types of the dialect",
        );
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

/// The engine orders the keys of an index with the comparison function of
/// the type of each key column, so a UNIQUE or PRIMARY KEY constraint finds
/// the keys that the dialect calls equal. In the test dialect `'b'` and `'B'`
/// are equal texts, and `3` and `-3` are equal values of ABSINT. The engine's
/// own comparison of the stored values calls them different.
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
        // The row that a conflict clause replaces or updates is the row with
        // the equal key of the dialect.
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
        // An index on rows that the table has already is in the same order,
        // and a unique one finds the equal keys of those rows.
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
        // The error of a comparison function is the error of the statement.
        let error = typed_error(&conn, "INSERT INTO k VALUES (6, 6, '!')");
        assert!(
            matches!(&error, LimboError::Dialect(error) if error.code == "22000"),
            "{error:?}"
        );
        assert_eq!(
            typed_rows(&conn, "SELECT a, n, b FROM k ORDER BY a"),
            ["2|-2|'c'", "3|NULL|'a'", "4|NULL|'x'", "60|-3|'q'"]
        );
        conn.close().unwrap();
    }
    // A database that is opened again asks the dialect for the order of each
    // index, and gets the order that the index was written in.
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

/// The text of each step of the plan of `sql`.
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

/// A comparison with an operator of the operator family of an index column
/// is a search in the index, and the search compares the keys with the
/// comparison function of the family. The order of ABSINT is the order of
/// the absolute values, and the order of TEXT is the reverse order without
/// case, so a search with the engine's order of the stored values would find
/// other rows.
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
    // A key whose order is the engine's order, and the row id.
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
    // A list of values is one search for each value. The dialect writes
    // `a IN (3, 1)` as the equality of `a` and ANY element of an array.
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
    // - the operator is no member of the operator family of the column
    check(
        "SELECT a FROM k WHERE same_any(a, arr(3, 1))",
        &["SCAN k USING COVERING INDEX k_a"],
        &["1", "3"],
    );
    // - the column has no index
    check("SELECT a FROM k WHERE c = 3", &["SCAN k"], &["3"]);
    // - the operator compares values of another type than the column. Here
    //   the dialect casts `r.id` to ABSINT, so the row id of `r` is no key,
    //   and the cast value is the key of a search in `k`.
    check(
        "SELECT r.id FROM k JOIN r ON r.id = k.n WHERE k.a = 1",
        &["SCAN r", "SEARCH k USING INDEX sqlite_autoindex_k_1 (n=?)"],
        &["3"],
    );
    // The error of the comparison function is the error of the statement.
    let error = typed_error(&conn, "SELECT a FROM k WHERE b = '!'");
    assert!(
        matches!(&error, LimboError::Dialect(error) if error.code == "22000"),
        "{error:?}"
    );
}

/// A database in the MVCC journal mode keeps a key whose comparison function
/// the dialect calls total, and its statements read and write the index as
/// the statements of a database in the WAL journal mode do. The comparison of
/// two ABSINT values is total: it orders them by the absolute value.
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
        // The rows of the checkpoint are in the tree of each index, and the
        // rows after it are not yet.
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

/// An operator between two types of one operator family is a search in an
/// index on a column of the first type with a key of the second type, when
/// the dialect says that the engine orders the stored values of the two
/// types as the family does. The test dialect says so for a BIGINT column
/// and an INTEGER key, and not for an INTEGER column and a BIGINT key.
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
    // A constant with no type takes the type of the column.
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
    // The dialect does not say it for an INTEGER column and a BIGINT key:
    // `h.b` is no key of a search in the index on `k.a`.
    conn.execute("CREATE TABLE h (b BIGINT)").unwrap();
    conn.execute("INSERT INTO h VALUES (3), (1)").unwrap();
    let sql = "SELECT k.c FROM h JOIN k ON k.a = h.b";
    assert!(
        typed_plan(&conn, sql)
            .iter()
            .all(|step| step.starts_with("SCAN")),
        "{:?}",
        typed_plan(&conn, sql)
    );
    let mut rows = typed_rows(&conn, sql);
    rows.sort();
    assert_eq!(rows, ["10", "30"]);
}

/// The statements of a database in the WAL journal mode and of one in the
/// MVCC journal mode read and write an index on keys in the engine's order
/// in the same way: the unique checks, the order of a scan and the searches.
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
        // The rows of the checkpoint are in the tree of each index, and the
        // rows after it are not yet.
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

/// The keys that the engine cannot keep in the order of the dialect. Each is
/// refused with SQLSTATE 0A000 when the table or the index is made, so no
/// index is in an order that the dialect does not have.
#[test]
fn typer_refuses_index_keys_that_the_engine_cannot_compare() {
    let (_dialect, _db, conn) = typed_tables_db("typer_refuses_index_keys.db");
    // A key that is an expression of the dialect has no column that keeps
    // its type.
    for sql in [
        "CREATE INDEX t_e ON t (b || 'x')",
        "CREATE INDEX t_e ON t (a, length(b) + 1, b || 'x')",
    ] {
        assert_not_supported(&conn, sql, NO_ENGINE_ORDER);
    }
    // A database in the MVCC journal mode keeps the new keys of an index in
    // a list that it orders with a comparison that cannot fail. The
    // comparison of two texts of the test dialect can fail, so the
    // statement that defines a text key fails, and no table accepts a key
    // and then refuses each row.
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
    // A type with no order has the error of the dialect.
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
    // Keys whose order is the engine's.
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

/// An index key that is an expression has the type that the typer gives the
/// bound expression, and the engine asks no rule of its own for it: not when
/// the index is made, not when a column of the expression gets another type,
/// and not when the schema is read again. A key whose type the engine orders
/// as the dialect does is in that order.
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

        // The typer reads the type of GREATEST from its arguments, which
        // are columns of the table of the key.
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
            // The test dialect cannot read the schema of an MVCC database
            // again: the engine reads the row ids of the schema table, which
            // have no type in the dialect.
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

/// The typer says which type of a single-column PRIMARY KEY is the row id of
/// its table, and the engine asks no rule about the name of the type. A
/// BIGINT is the row id, though SQLite's rule accepts only the name INTEGER.
/// An ABSINT is not, because its order is not the order of the row ids: its
/// key has an index in the order of the dialect.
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
        // As in SQLite, a key that is written with DESC in the definition of
        // its column is not the row id.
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
            // The tree of the table is in the order of the key.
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

        // ALTER COLUMN asks the typer about the new type. A key cannot start
        // or stop being the row id, because that makes or drops an index.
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
            // FIXME(pg-opfamily): an MVCC database keeps no key that only a
            // comparison function of the dialect can order, and the test
            // dialect cannot read the schema of an MVCC database again.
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

        // The schema that is read again asks the typer too.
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

/// A subquery, a VALUES list, a common table expression or a view in FROM
/// gives its columns the types of the dialect. The statement that reads it
/// compares these columns in the order of their types. It sorts again only
/// when the rows of the subquery are not already in that order.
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

        // The subquery has no order of its own, and its rows are in the
        // order of the scan that it runs.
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

        // The subquery sorts its rows. The statement sorts them again only
        // for another order.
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
        // The order of TEXT with the collation `exact` is not the order of
        // TEXT, so rows in one of them are not in the other.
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

        // The rows of a GROUP BY are in the order of its keys, and rows in
        // the order of a key have equal keys next to each other.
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
            &["SCAN s", "SCAN k", "USE SORTER FOR ORDER BY", "SCAN k"],
            &[
                "5|-1", "2|2", "6|2", "2|-2", "6|-2", "1|-3", "3|-3", "1|3", "3|3",
            ],
        );
        check(
            "SELECT k.a, s.a FROM k LEFT JOIN (SELECT a FROM k WHERE a < 4) s ON k.a = s.a \
             ORDER BY k.a",
            &[
                "SCAN k USING COVERING INDEX k_a",
                "SCAN s LEFT-JOIN",
                "SEARCH k USING COVERING INDEX k_a (a<?)",
            ],
            &["1|1", "2|2", "3|3", "4|NULL", "5|NULL", "6|NULL"],
        );
        // The statement reads the rows of the second subquery from a
        // temporary table, and searches no temporary index for the join.
        check(
            "SELECT s.a, r.a FROM (SELECT a, n FROM k LIMIT 5) s \
             JOIN (SELECT a, n FROM k LIMIT 6) r ON s.n = r.n ORDER BY s.a, r.a",
            &[
                "SCAN s",
                "SCAN k",
                "MATERIALIZE r",
                "SCAN k",
                "SCAN r",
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
                "SCAN c AS d",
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

/// The rows of a subquery that scans an index are in the order of the index
/// key: the order of the comparison function of its type. A statement that
/// asks for this order does not sort, and a statement that asks for another
/// order of the same column does.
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

/// RENAME COLUMN keeps the column and the type that the dialect gave it. The
/// statement has only the new name, and a name is not the definition of a
/// column: the dialect refuses a column that has no type.
#[test]
fn typer_keeps_the_type_of_a_renamed_column() {
    let (_dialect, _db, conn) = typed_table_db("typer_keeps_the_type_of_a_renamed_column.db");
    conn.execute("ALTER TABLE t RENAME COLUMN a TO n").unwrap();
    // `%` of the test dialect puts the digits of two integers one after the
    // other.
    assert_eq!(
        typed_rows(&conn, "SELECT n % 7, b FROM t"),
        ["17|'x'", "27|'Y'", "37|NULL"]
    );
}

/// ALTER TABLE changes a row of `sqlite_schema` with an `UPDATE` that the
/// engine writes. `sqlite_schema` is a table of the engine, and its columns
/// have no type of the dialect, so the engine types that `UPDATE`, and the
/// typer of the dialect gets only what the user wrote. The new definitions
/// are in the file: the database opens again with them.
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
    // The row of the table gets the new text of the table, and the typer
    // gets nothing for that update of sqlite_schema. A new column with no
    // DEFAULT stores a NULL in the rows that exist. The typer gets only that
    // NULL, so that it can check the NULL against the type of the column.
    // DROP COLUMN has nothing to type.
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
    // The row of the view gets the new text of the view too. The typer of
    // the dialect types the query of the view, which the user wrote.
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
    // The typer of the dialect types the new column: `%` of the test
    // dialect puts the digits of its operands one after the other.
    assert_eq!(typed_rows(&conn, "SELECT d % 2 FROM u WHERE a = 3"), ["42"]);
}

/// A dialect whose tables named `w...` wait for its state (see
/// [StoredTable::Wait]). Its catalog has one step, which puts the state in
/// the schema and, when `loads_pending_tables` is set, loads the tables
/// that wait.
struct DialectThatMakesTablesWait {
    catalog: CatalogWithAState,
}

impl DialectThatMakesTablesWait {
    const PREFIX: &'static str = "/* waits */ ";

    fn new(loads_pending_tables: bool) -> Self {
        Self {
            catalog: CatalogWithAState {
                loads_pending_tables,
            },
        }
    }
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for DialectThatMakesTablesWait {
    fn name(&self) -> &'static str {
        "waits-test"
    }

    fn catalog(&self) -> &dyn turso_core::Catalog {
        &self.catalog
    }

    fn parse_table_sql(
        &self,
        schema: &turso_core::schema::Schema,
        sql: &str,
        root_page: i64,
    ) -> Result<StoredTable> {
        let Some(sql) = sql.strip_prefix(Self::PREFIX) else {
            return turso_sqlite::SqliteDialect.parse_table_sql(schema, sql, root_page);
        };
        if schema.dialect_schema.is_none() {
            return Ok(StoredTable::Wait);
        }
        Ok(StoredTable::Table(Box::new(BTreeTable::from_stored_sql(
            self, sql, root_page, false,
        )?)))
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
        tbl_name: &QualifiedName,
        _body: &CreateTableBody,
    ) -> Result<String> {
        if tbl_name.name.as_str().starts_with('w') {
            return Ok(format!("{}{input}", Self::PREFIX));
        }
        Ok(input.to_string())
    }
}

struct CatalogWithAState {
    loads_pending_tables: bool,
}

impl turso_core::Catalog for CatalogWithAState {
    fn emit(
        &self,
        program: &mut turso_core::ProgramBuilder,
        ctx: &turso_core::CmdContext<'_>,
        cmd: &turso_core::CatalogCmd<'_>,
    ) -> Result<()> {
        turso_core::SqliteCatalog.emit(program, ctx, cmd)
    }

    fn load_steps(&self) -> Vec<Box<dyn turso_core::LoadStep>> {
        vec![Box::new(StoresTheState {
            loads_pending_tables: self.loads_pending_tables,
        })]
    }
}

/// A step with no statement: it puts the state of the dialect in the
/// schema, then loads the tables that wait for it.
struct StoresTheState {
    loads_pending_tables: bool,
}

impl turso_core::LoadStep for StoresTheState {
    fn next_query(
        &mut self,
        load: &mut turso_core::SchemaLoad,
    ) -> Result<Option<turso_core::LoadQuery>> {
        if load.schema().dialect_schema.is_none() {
            assert!(
                !load.schema().has_table(turso_core::NamespaceId::ROOT, "w"),
                "the table waits for the state"
            );
            load.schema_mut()?.dialect_schema = Some(Arc::new(()));
            if self.loads_pending_tables {
                load.load_pending_tables()?;
            }
        }
        Ok(None)
    }

    fn row(&mut self, _load: &mut turso_core::SchemaLoad, _row: &turso_core::Row) -> Result<()> {
        unreachable!("the step has no statement")
    }
}

/// A table that waits for the state of the dialect is loaded with its
/// index, its place among the tables, and the view that reads it, when
/// the step of the dialect loads it.
#[test]
fn a_table_that_waits_for_the_state_of_the_dialect_is_loaded_by_its_step() {
    let db = Database::open_file(
        Arc::new(MemoryIO::new()),
        ":memory:",
        Arc::new(DialectThatMakesTablesWait::new(true)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE a (x)").unwrap();
    conn.execute("CREATE TABLE w (x)").unwrap();
    conn.execute("CREATE INDEX wi ON w (x)").unwrap();
    conn.execute("CREATE TABLE z (x)").unwrap();
    conn.execute("CREATE VIEW v AS SELECT x FROM w").unwrap();
    conn.execute("INSERT INTO w VALUES (1)").unwrap();

    conn.force_reparse_schema_without_publish().unwrap();

    let schema = conn.current_schema();
    let order = |name: &str| {
        schema
            .get_btree_table(turso_core::NamespaceId::ROOT, name)
            .unwrap()
            .schema_order
    };
    assert!(order("a") < order("w") && order("w") < order("z"));
    assert_eq!(
        schema
            .get_indices(turso_core::NamespaceId::ROOT, "w")
            .map(|index| index.name.as_str().to_string())
            .collect::<Vec<_>>(),
        ["wi"]
    );
    let mut stmt = conn.prepare("SELECT x FROM v").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(1)]]
    );
}

/// When the step of the dialect does not load the tables that wait, the
/// load fails: the schema would miss them.
#[test]
fn a_load_fails_when_a_table_still_waits_at_its_end() {
    let db = Database::open_file(
        Arc::new(MemoryIO::new()),
        ":memory:",
        Arc::new(DialectThatMakesTablesWait::new(false)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE w (x)").unwrap();

    let error = conn.force_reparse_schema_without_publish().unwrap_err();

    assert!(
        error
            .to_string()
            .contains("the dialect loaded no state for the tables that wait for it"),
        "{error}"
    );
}

/// A statement that the engine writes for itself has the rules of the
/// engine, whatever the dialect of the database is: the typer of the dialect
/// does not get it. A database file in the MVCC journal mode runs such
/// statements when it opens. They make and read the table of the MVCC
/// metadata, and they read `sqlite_schema` with its `rowid`, which has no
/// type in a dialect that types.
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

    // The rows are in the logical log, so the open reads `sqlite_schema` to
    // replay the log.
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
