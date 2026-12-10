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
use turso_core::type_ordering::{EnumRanks, RankSource, TypeOrdering};
use turso_core::types::Conversion;
use turso_core::types::EnumValue;
use turso_core::types::IOResultOr;
use turso_core::types::Order;
use turso_core::types::Type;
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

impl TestDialect {
    /// The type of a column declared INT.
    const TYPED: turso_core::ast::DialectType = turso_core::ast::DialectType {
        id: turso_core::ast::TypeId(1),
        modifier: turso_core::ast::TypeMod::NONE,
    };
    /// The id of extension function test_max.
    const MAX: turso_core::ast::FunctionId = turso_core::ast::FunctionId(7);
    /// An id that no function is registered under.
    const UNREGISTERED: turso_core::ast::FunctionId = turso_core::ast::FunctionId(8);
}

/// test_max(a, b): the larger of two integers.
#[derive(Debug)]
struct TestMax;

impl turso_core::native_ext::ScalarFunction for TestMax {
    type Call = TestMax;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(TestMax)
    }
}

impl turso_core::native_ext::ScalarCall for TestMax {
    type Output = Value;

    fn step(
        &mut self,
        _context: &turso_core::dialect::ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Value> {
        // test_max is strict, as TestDialect::is_strict says.
        if args
            .iter()
            .any(|arg| matches!(arg.get_value(), Value::Null))
        {
            return Ok(IOResult::Done(Value::Null));
        }
        let integer = |register: &Register| match register.get_value() {
            Value::Numeric(Numeric::Integer(value)) => *value,
            value => panic!("test_max reads integers, not {value:?}"),
        };
        Ok(IOResult::Done(Value::from_i64(
            integer(&args[0]).max(integer(&args[1])),
        )))
    }
}

impl Dialect for TestDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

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

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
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

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        turso_sqlite::SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        turso_sqlite::SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        turso_sqlite::SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        turso_sqlite::SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        turso_sqlite::SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        turso_sqlite::SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        turso_sqlite::SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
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
    ) -> Result<Option<SqlFunction>> {
        use turso_core::ast::{Literal, Name, Operator, Parameter};

        if argument_count != 1 {
            return Ok(None);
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
            _ => return Ok(None),
        };
        Ok(Some(SqlFunction {
            qualified_name: name.to_string(),
            return_type: turso_core::ast::Type {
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

impl Dialect for StrictTestDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "strict-test"
    }

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        turso_sqlite::SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        turso_sqlite::SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        turso_sqlite::SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        turso_sqlite::SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        turso_sqlite::SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn binds_frame_offsets(&self) -> bool {
        turso_sqlite::SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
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

    fn table_sql_as_sqlite(&self, sql: &str) -> Result<String> {
        Ok(sql.strip_prefix(Self::PREFIX).unwrap_or(sql).to_string())
    }

    fn format_table_sql(
        &self,
        input: &str,
        _tbl_name: &QualifiedName,
        _body: &CreateTableBody,
    ) -> Result<String> {
        Ok(format!("{}{input}", Self::PREFIX))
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

impl Dialect for NoFunctionsDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "nofuncs"
    }

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        turso_sqlite::SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        turso_sqlite::SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        turso_sqlite::SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        turso_sqlite::SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        turso_sqlite::SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        turso_sqlite::SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        turso_sqlite::SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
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

    fn resolve_function(&self, _name: &str, _arg_count: usize) -> Result<Option<Func>> {
        Ok(None)
    }
}

/// A dialect that resolves the built-in names but runs `upper` its own
/// way, as a frontend does for a built-in whose behavior differs in its
/// dialect.
struct ShoutingUpperDialect;

impl Dialect for ShoutingUpperDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "shouting"
    }

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        turso_sqlite::SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        turso_sqlite::SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        turso_sqlite::SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        turso_sqlite::SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        turso_sqlite::SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        turso_sqlite::SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        turso_sqlite::SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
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

impl Dialect for NoMinusForTextDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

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

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        turso_sqlite::SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        turso_sqlite::SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        turso_sqlite::SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        turso_sqlite::SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        turso_sqlite::SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        turso_sqlite::SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        turso_sqlite::SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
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
                    name: "BLOB".to_string(),
                    size: None,
                    array_dimensions: 0,
                }),
            })),
            "abs" if args.iter().any(is_integer) => Ok(FunctionChoice::Chosen(ChosenFunction {
                function: None,
                cast_args: vec![],
                cast_result: Some(turso_core::ast::Type {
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
        // As in SQLite, RENAME TO writes the new name in double quotes.
        "strict: CREATE TABLE \"u\" (x INTEGER)"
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

impl Dialect for NamespacesAndOwnBuilderDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "namespaces-and-own-builder"
    }

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        turso_sqlite::SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        turso_sqlite::SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        turso_sqlite::SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        turso_sqlite::SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        turso_sqlite::SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        turso_sqlite::SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        turso_sqlite::SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn supports_namespaces(&self) -> bool {
        true
    }

    fn schema_builder(
        &self,
        enable_custom_types: bool,
    ) -> Result<turso_core::schema::SchemaBuilder> {
        turso_core::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)
    }
}

#[test]
fn schema_has_at_most_one_type_of_conditions() {
    let builder = || {
        turso_core::schema::builtin::schema_builder(
            turso_core::schema::ident::SqliteIdentRules::get(),
            true,
        )
        .unwrap()
        .builtin_type(&Truth)
    };
    assert!(builder().unwrap().builtin_type(&Truth).is_ok());
    let Err(error) = builder().unwrap().builtin_type(&Verdict) else {
        panic!("a second type of conditions was accepted");
    };
    assert!(
        error
            .to_string()
            .contains("truth and verdict are both the type of conditions"),
        "{error}"
    );
}

#[test]
fn a_type_with_an_encode_cannot_be_a_rowid_alias() {
    let Err(error) = turso_core::schema::builtin::schema_builder(
        turso_core::schema::ident::SqliteIdentRules::get(),
        true,
    )
    .unwrap()
    .builtin_type(&EncodedRowid) else {
        panic!("a rowid alias type with an ENCODE was accepted");
    };
    assert!(
        error
            .to_string()
            .contains("must have BASE integer and no ENCODE"),
        "{error}"
    );
}

/// The type of conditions: it stores the integers 1 and 0 as they are.
#[derive(Debug)]
struct Truth;

impl Type for Truth {
    fn name(&self) -> &str {
        "truth"
    }

    fn params(&self) -> Vec<turso_core::ast::TypeParam> {
        vec![value_param("integer")]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn is_type_of_conditions(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

/// A second type of conditions, which a schema refuses.
#[derive(Debug)]
struct Verdict;

impl Type for Verdict {
    fn name(&self) -> &str {
        "verdict"
    }

    fn params(&self) -> Vec<turso_core::ast::TypeParam> {
        vec![value_param("integer")]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn is_type_of_conditions(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

/// A type that says its primary key is the rowid although it has an ENCODE,
/// which a schema refuses.
#[derive(Debug)]
struct EncodedRowid;

impl Type for EncodedRowid {
    fn name(&self) -> &str {
        "encoded_rowid"
    }

    fn params(&self) -> Vec<turso_core::ast::TypeParam> {
        vec![value_param("integer")]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Unchanged)
    }

    fn can_be_rowid_alias(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

fn value_param(ty: &str) -> turso_core::ast::TypeParam {
    turso_core::ast::TypeParam {
        name: "value".to_string(),
        ty: Some(ty.to_string()),
    }
}

/// A dialect that is SQLite's with catalog `C`, and with namespaces when
/// `namespaces` is set.
struct DialectWithCatalog<C> {
    catalog: C,
    namespaces: bool,
}

impl<C: turso_core::Catalog + 'static> Dialect for DialectWithCatalog<C> {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "catalog-test"
    }

    fn requires_custom_types(&self) -> bool {
        true
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse(sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> Result<turso_core::ast::ColumnDefinition> {
        SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(&self, sql: &str) -> Result<Option<turso_core::ast::Cmd>> {
        SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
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
            turso_core::CatalogCmd::CreateType(ty) => {
                let sql = match ty.sql {
                    turso_core::TypeText::Literal(sql) => sql.to_string(),
                    turso_core::TypeText::Register(reg) => format!("built in r[{reg}]"),
                };
                self.commands
                    .lock()
                    .unwrap()
                    .push(format!("create type {}: {sql}", ty.name));
            }
            turso_core::CatalogCmd::DropType(ty) => {
                self.commands
                    .lock()
                    .unwrap()
                    .push(format!("drop type {}", ty.name));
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
fn the_catalog_gets_new_and_dropped_types_and_domains() {
    let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dialect = Arc::new(DialectWithCatalog {
        catalog: NotesCommands {
            commands: commands.clone(),
        },
        namespaces: false,
    });
    let options = OpenOptions::new(dialect);
    let db = Database::open(Arc::new(MemoryIO::new()), ":memory:", options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TYPE cents AS ENUM ('a', 'b')")
        .unwrap();
    conn.execute("CREATE DOMAIN positive AS integer CHECK (value > 0)")
        .unwrap();
    conn.execute("DROP TYPE cents").unwrap();
    conn.execute("DROP DOMAIN positive").unwrap();

    let commands = commands.lock().unwrap();
    let names: Vec<&str> = commands
        .iter()
        .map(|command| command.split(':').next().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "create type cents",
            "create type positive",
            "drop type cents",
            "drop type positive"
        ]
    );
    assert!(commands[0].contains("CREATE TYPE cents"), "{}", commands[0]);
    assert!(
        commands[1].contains("CREATE DOMAIN positive"),
        "{}",
        commands[1]
    );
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

impl Dialect for DialectThatKeepsNan {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "nan-test"
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse(sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> Result<turso_core::ast::ColumnDefinition> {
        SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(&self, sql: &str) -> Result<Option<turso_core::ast::Cmd>> {
        SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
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

const LABEL_IDS: [(&str, i64); 3] = [("a", 30), ("b", 10), ("c", 20)];

/// A type that stores the id of a label and sorts by the order of a
/// definition that lists some of the labels `a`, `b` and `c`.
#[derive(Debug)]
struct Labelled(TypeOrdering);

impl Type for Labelled {
    fn name(&self) -> &str {
        "labelled"
    }

    fn params(&self) -> Vec<turso_core::ast::TypeParam> {
        vec![value_param("text")]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(|value, _params| {
            let id = LABEL_IDS
                .iter()
                .find(|(label, _)| value.to_string() == *label)
                .map(|(_, id)| *id);
            id.map(Value::from_i64)
                .ok_or_else(|| LimboError::Constraint(format!("{value} is not a label")))
        }))
    }

    fn order(&self) -> Order {
        Order::Own(self.0.clone())
    }
}

/// A dialect with the type `labelled`, whose order is that of `ordering`.
struct LabelledDialect(TypeOrdering);

impl Dialect for LabelledDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "labelled"
    }

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
    }

    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn requires_custom_types(&self) -> bool {
        true
    }

    fn schema_builder(
        &self,
        enable_custom_types: bool,
    ) -> Result<turso_core::schema::SchemaBuilder> {
        turso_core::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)?
            .builtin_type(&Labelled(self.0.clone()))
    }
}

fn labelled_order(ranks: &turso_core::type_ordering::EnumRanks, labels: &[&str]) -> TypeOrdering {
    let values: Vec<EnumValue> = LABEL_IDS
        .iter()
        .filter(|(label, _)| labels.contains(label))
        .map(|(label, id)| EnumValue {
            id: *id,
            label: label.to_string(),
        })
        .collect();
    ranks.order(1, &values, RankSource::Added).unwrap()
}

fn labels(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    first_column(conn, sql)
        .iter()
        .map(|value| match value {
            Value::Numeric(Numeric::Integer(id)) => LABEL_IDS
                .iter()
                .find(|(_, label_id)| label_id == id)
                .map(|(label, _)| label.to_string())
                .unwrap(),
            other => other.to_string(),
        })
        .collect()
}

#[test]
fn a_ranked_order_sorts_and_compares_by_position_and_survives_a_new_label() {
    let ranks = EnumRanks::default();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ranked.db");
    let open = |order: TypeOrdering| {
        crate::common::TempDatabase::builder()
            .with_db_path(&path)
            .with_dialect(Arc::new(LabelledDialect(order)))
            .build()
    };

    {
        let db = open(labelled_order(&ranks, &["a", "c"]));
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v labelled) STRICT")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t (v)").unwrap();
        conn.execute("CREATE TABLE u (v labelled) STRICT").unwrap();
        conn.execute("CREATE UNIQUE INDEX u_v ON u (v)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'c'), (2, 'a'), (3, 'c'), (4, 'a'), (5, NULL)")
            .unwrap();
        conn.execute("INSERT INTO u VALUES ('c'), ('a')").unwrap();
        assert_eq!(
            labels(&conn, "SELECT v FROM t INDEXED BY t_v ORDER BY v, id"),
            ["", "a", "a", "c", "c"]
        );
        conn.close().unwrap();
    }

    let db = open(labelled_order(&ranks, &["a", "b", "c"]));
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (6, 'b'), (7, 'b')")
        .unwrap();
    conn.execute("INSERT INTO u VALUES ('b')").unwrap();
    assert!(conn
        .execute("INSERT INTO u VALUES ('b')")
        .unwrap_err()
        .to_string()
        .contains("UNIQUE"));

    assert_eq!(
        labels(&conn, "SELECT v FROM t ORDER BY v, id"),
        ["", "a", "a", "b", "b", "c", "c"]
    );
    assert_eq!(
        labels(&conn, "SELECT v FROM t INDEXED BY t_v ORDER BY v DESC, id"),
        ["c", "c", "b", "b", "a", "a", ""]
    );
    assert_eq!(
        labels(&conn, "SELECT v FROM u INDEXED BY u_v ORDER BY v"),
        ["a", "b", "c"]
    );
    for (condition, expected) in [
        ("v = 'b'", vec![6, 7]),
        ("v < 'b'", vec![2, 4]),
        ("v >= 'b'", vec![1, 3, 6, 7]),
        ("v BETWEEN 'a' AND 'b'", vec![2, 4, 6, 7]),
        ("v IN ('a', 'c')", vec![1, 2, 3, 4]),
    ] {
        let expected: Vec<Vec<i64>> = expected.into_iter().map(|id| vec![id]).collect();
        assert_eq!(
            integers(
                &conn,
                &format!("SELECT id FROM t WHERE {condition} ORDER BY id")
            ),
            expected,
            "{condition}"
        );
        assert_eq!(
            integers(
                &conn,
                &format!("SELECT id FROM t INDEXED BY t_v WHERE {condition} ORDER BY id")
            ),
            expected,
            "{condition} through the index"
        );
    }
    assert_eq!(
        labels(&conn, "SELECT v FROM t GROUP BY v ORDER BY v"),
        ["", "a", "b", "c"]
    );
    assert_eq!(
        integers(&conn, "SELECT count(*) FROM (SELECT DISTINCT v FROM t)"),
        vec![vec![4]]
    );
    assert_eq!(
        integers(
            &conn,
            "SELECT t.id FROM t JOIN u ON t.v = u.v WHERE u.v = 'b' ORDER BY t.id"
        ),
        vec![vec![6], vec![7]]
    );
    assert_eq!(
        first_column(&conn, "PRAGMA integrity_check"),
        [Value::build_text("ok")]
    );
    conn.close().unwrap();
}

/// Text that is stored in upper case and read with a question mark after it.
#[derive(Debug)]
struct Loud;

impl Type for Loud {
    fn name(&self) -> &str {
        "loud"
    }

    fn params(&self) -> Vec<turso_core::ast::TypeParam> {
        vec![value_param("text")]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(|value, _params| {
            Ok(Value::build_text(value.to_string().to_uppercase()))
        }))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}
