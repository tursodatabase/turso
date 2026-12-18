//! SQL dialects.
//!
//! The [`Dialect`] trait is the boundary between the engine and the SQL
//! dialect a frontend speaks. The engine owns the mechanics — pages,
//! B-trees, the `sqlite_schema` table itself, bytecode — and consults the
//! dialect wherever the meaning of SQL text is dialect-specific: parsing
//! statements into the engine AST and interpreting persisted schema text.
//! The frontends live in their own crates: the SQLite dialect in
//! `turso_sqlite` and the PostgreSQL dialect in `turso_pg`. Both compose
//! with what ships with every Turso build: the built-in functions
//! ([`resolve_builtin_function`], [`call_builtin_scalar`]) and the catalog
//! tables (`pragma_*`, `json_each`/`json_tree`, `sqlite_dbpage`,
//! `btree_dump`, `sqlite_turso_types`) that
//! [`crate::schema::builtin::schema_builder`] installs.
//!
//! The SQL text that core keeps, such as the definitions in
//! `sqlite_schema`, is SQLite syntax in every database. Core parses it with
//! [`Dialect::parse_internal`] of the database's dialect.

#[cfg(test)]
pub(crate) mod cannot_parse;
pub mod catalog;
pub mod checks;
pub mod code;
mod refusal;
pub mod typer;

pub use crate::functions::builtin::{
    call_builtin_scalar, resolve_builtin_function, SQLITE_VERSION, SQLITE_VERSION_NUMBER,
};
pub use crate::translate::expr::SelfReference;
pub use crate::translate::planner::ROWID_STRS;
pub use crate::translate::schema::sqlite_column_type_check;
pub use crate::translate::schema::SqliteCatalog;
pub use crate::translate::stored_names::StoredNames;
pub use crate::vdbe::value::push_hex_upper;
pub use catalog::{
    AccessStatement, AddColumn, AddConstraint, AlterColumn, AutomaticIndex, BoundExpressions,
    Catalog, CatalogApply, CatalogCmd, CmdContext, CmdOrigin, CreateFunction, CreateIndex,
    CreateMaterializedView, CreateSchema, CreateSequence, CreateTable, CreateTrigger, CreateView,
    CreateVirtualTable, Dependent, DependentObject, DialectCatalog, DropColumn, DropFunction,
    DropIndex, DropSchema, DropSequence, DropTable, DropTrigger, DropView, GrantedPrivilege,
    NewOwner, OwnerColumn, RelationName, RenameColumn, RenameTable, RewrittenTrigger,
    RewrittenView, TableText, TempTriggerOfRenamedTable,
};
pub use checks::{
    sqlite_cte_column_names_check, sqlite_insert_value_count_error, sqlite_recursive_term_check,
    CollatePlace, DialectChecks, InsertTargets, JoinSide, RecursiveTerm, RowCountColumn,
    UngroupedColumn,
};
pub use code::{
    AggregateCode, AggregateRequest, AggregateState, ArrayCode, CallContext, CallSite,
    ComparisonCode, DialectAggregate, DialectAggregateState, DialectArray, DialectCall,
    DialectOrdering, IoCoercion, NodeCode, ScalarCode, ScalarRequest, SetRows, TableFunctionCode,
};
pub use refusal::Refusal;
pub use typer::{
    AssignKind, AssignTarget, BinaryExprSide, CallKind, CallShape, CallTarget, ChosenCall,
    DeclaredType, DialectTyper, DomainCheck, DomainConstraints, ExprPlace, FunctionProperties,
    FunctionVolatility, HashKeys, KeyNeed, KeyOrder, KeySearch, OperatorFamily, ResultListUse,
    SequenceFunction, SqlBody, StatementTyper, Strategy, UnifyPlace,
};

use crate::ast::{self, Cmd, CreateTableBody, Expr, IdentityKind, Privilege, QualifiedName, Stmt};
use crate::{
    function::ScalarFunc,
    namespace::{NamespaceId, NamespaceRef, Qualifiers},
    schema::{BTreeTable, Schema, SchemaBuilder},
    security::{policy::RowPolicy, roles::RoleId},
    vdbe::Register,
    Clock, CollationSeq, Connection, Func, LimboError, OpenOptions, Result, Value,
    WallClockInstant, IO,
};
use std::{cell::Cell, sync::Arc};

/// Prefix the PostgreSQL frontend puts before the `CREATE TABLE` text it
/// stores in `sqlite_schema`.
///
/// Workaround for a row of `sqlite_schema` that does not say which syntax
/// its text is in. In a database of the PostgreSQL frontend, the rows of the
/// tables that the engine makes for itself (`sqlite_sequence`, the tables of
/// sequences) hold SQLite text, and the rows of the tables of users hold
/// PostgreSQL text. This SQL comment is the only sign of the PostgreSQL
/// text, so the frontend reads text without it as SQLite text, and the
/// SQLite dialect refuses text with it ([reject_postgres_table_sql]).
// FIXME(pg-stored-text): no replacement is designed yet. It needs a record,
// outside the text, of the dialect that wrote each row. Then this prefix and
// the SQLite fallback of parse_table_sql, parse_table_sql_ast and
// table_sql_for_replay are deleted.
pub const POSTGRES_TABLE_SQL_PREFIX: &str = "/* turso_frontend:postgres */ ";

/// What [Dialect::parse_table_sql] gives for the SQL of a table.
#[derive(Debug)]
pub enum StoredTable {
    Table(Box<BTreeTable>),
    /// Workaround for the order of the schema load. Core builds the tables
    /// from the schema rows before the dialect has loaded its own state, so
    /// a PostgreSQL table whose column names a type of a user cannot be
    /// built at that time. The dialect gives `Wait` for such a table; core
    /// puts the row aside in `Schema::pending_tables` and builds it in a
    /// later load step ([crate::SchemaLoad::load_pending_tables]). Only the
    /// PostgreSQL frontend needs it; the SQLite dialect never gives `Wait`.
    // FIXME(pg-schema-load): a fixed load order (schema rows, then the state
    // tables of the dialect, then the tables, then the stored expressions)
    // replaces it. Then this variant, `PendingTables`,
    // `load_pending_tables` and `check_no_pending_tables` are deleted.
    Wait,
}

impl StoredTable {
    /// The table, for a caller whose schema has the state of the dialect:
    /// a statement, or the loader after the dialect loaded its state.
    pub fn into_table(self) -> BTreeTable {
        match self {
            Self::Table(table) => *table,
            Self::Wait => crate::turso_assert_unreachable!(
                "a table waits for the state of the dialect, which the schema has"
            ),
        }
    }
}

/// What a dialect looks its own functions up in when a statement calls one.
pub struct FunctionScope<'a> {
    pub schema: &'a Schema,
    /// The names that can qualify a function name, with their namespaces.
    pub qualifiers: &'a Qualifiers,
    /// The namespaces that a function name without a qualifier is looked up
    /// in, in order.
    pub search_order: &'a [NamespaceRef],
    /// The role that needs USAGE on the namespace that qualifies the name,
    /// or None when the call needs no privilege: a definition that is stored
    /// makes the call, or the role is a superuser.
    pub usage_role: Option<RoleId>,
}

/// A function that a user defined with an SQL expression, as a dialect
/// finds it for a call. The engine does not call such a function: it
/// compiles the body in place of the call, with the arguments in place of
/// the parameters, so the optimizer sees what the function computes.
pub struct SqlFunction {
    /// A name that finds this function with any search path, such as
    /// `public.f`. An expression stored in the schema calls the function
    /// by this name, so the expression keeps its function when the search
    /// path changes.
    pub qualified_name: String,
    /// The type of the value that a call returns. A call that the engine
    /// has not compiled the body in place of yet, such as one in a column
    /// default that is checked against its column, has this type.
    pub return_type: ast::Type,
    /// The expression that a call computes. The variable with the number n
    /// in it is parameter n of the function. The dialect puts in it the
    /// conversions that a parameter or the result needs.
    ///
    /// The body has no subquery. The engine compiles it in places that
    /// cannot run a subquery, such as a CHECK constraint, and it would
    /// compute the subquery by the rules of the statement that has the
    /// call, not as a query of the function.
    pub body: Expr,
}

/// A clause of UPDATE that [Dialect::update_clause_order] orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateClause {
    Set,
    Returning,
    Where,
}

/// What a scalar function may read besides its arguments.
pub struct ScalarFuncContext<'a> {
    pub connection: &'a Arc<Connection>,
    pub io: &'a dyn IO,
    /// The statement's clock: every function of one step sees the same time.
    pub clock: &'a dyn Clock,
    /// Set by the first call of `statement_times` in the statement.
    pub statement_times: &'a Cell<Option<StatementTimes>>,
    /// The collation of the call site, for functions that compare arguments.
    pub collation: &'a CollationSeq,
    /// Set when the call is in a CHECK constraint, an index or a generated
    /// column: the text that names that place. A date and time function then
    /// fails when it reads the clock or the local time zone, as SQLite's
    /// sqlite3NotPureFunc does.
    pub pure_call: Option<&'static str>,
}

impl ScalarFuncContext<'_> {
    /// The same times for every call until the statement ends, triggers
    /// included.
    pub fn statement_times(&self) -> StatementTimes {
        if let Some(times) = self.statement_times.get() {
            return times;
        }
        let times = StatementTimes::new(self.io.current_time_wall_clock(), self.connection);
        self.statement_times.set(Some(times));
        times
    }

    /// The wall clock now. The statement start is read first, so no time
    /// read during a statement is earlier than its `statement_times`.
    pub fn current_time(&self) -> WallClockInstant {
        self.statement_times();
        self.io.current_time_wall_clock()
    }
}

/// When a statement and its transaction started, as PostgreSQL's
/// `statement_timestamp()` and `now()` report them. A client command with
/// several statements, or an extended-protocol batch that ends at Sync, is
/// one transaction in autocommit mode, so its statements share these times.
#[derive(Debug, Clone, Copy)]
pub struct StatementTimes {
    pub statement: WallClockInstant,
    pub transaction: WallClockInstant,
}

impl StatementTimes {
    /// Times for a statement that starts at `now`. In autocommit mode the
    /// statement is its own transaction, unless a command set the times.
    pub(crate) fn new(now: WallClockInstant, connection: &Connection) -> Self {
        let command = connection.command_times();
        let statement = command.map_or(now, |times| times.statement);
        let transaction = if connection.get_auto_commit() {
            command.map_or(now, |times| times.transaction)
        } else {
            connection.explicit_transaction_start()
        };
        Self {
            statement,
            transaction,
        }
    }
}

/// Start of the comment in stored table SQL that lists the positions and kinds
/// of its identity columns, as in `/* turso_identity 0:always 2:default */ `.
// FIXME: temporary. Remove the marker once the real PostgreSQL catalog is
// adopted (pedrocarlo is working on it) and stores the identity kind itself.
pub const IDENTITY_TABLE_SQL_MARKER: &str = "/* turso_identity";

impl dyn Dialect {
    /// The schema a database of this dialect has before its objects are
    /// read from the file. Called when a database is opened and on every
    /// schema rebuild.
    pub fn new_schema(&self) -> Result<Schema> {
        Ok(self
            .schema_builder()?
            .ident_rules(self.ident_rules())
            .supports_namespaces(self.supports_namespaces())
            .default_namespaces(self.default_namespaces())
            .foreign_key_order(self.foreign_key_order())
            .build())
    }
}

/// SQL dialect layered on top of the engine.
///
/// Every [`crate::Database`] carries a dialect, supplied explicitly by
/// every open path and fixed for the lifetime of the database;
/// SQLite-compatible callers pass `turso_sqlite::SqliteDialect`. Initial statement
/// preparation, re-preparation, and every schema load go through this
/// interface.
///
/// The methods have no default bodies, so that each dialect decides each
/// method. A test dialect writes the methods where it differs from a dialect,
/// and forwards the others to it with `#[turso_macros::delegate(to = ..)]`.
#[turso_macros::delegatable(module = crate::dialect)]
pub trait Dialect: Send + Sync + 'static {
    /// Stable identifier for this dialect (e.g. "sqlite", "postgres").
    ///
    /// A database file must always be opened with the same dialect it was
    /// created with; the process-wide database registry uses this name to
    /// reject an open whose dialect differs from the already-open instance.
    fn name(&self) -> &'static str;

    fn format_error(&self, error: LimboError) -> LimboError;

    /// Parse the first statement in `sql`, text of a user or of the frontend
    /// in the syntax of the dialect, into the engine AST.
    ///
    /// Returns the parsed command, if any, and the number of input bytes
    /// consumed. The engine uses the same method for initial preparation and
    /// re-preparation, so dialect-specific SQL remains valid after schema or
    /// connection compilation state changes. The SQLite text that the engine
    /// writes does not come here: the engine parses it with
    /// [`Dialect::parse_internal`].
    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)>;

    /// Parse the first statement in SQL that core keeps: the stored
    /// definitions of tables, indexes, views, triggers and virtual tables,
    /// the statements that `ALTER TABLE` generates, the built-in
    /// `CREATE TYPE` text, the patterns of index methods, and the schema
    /// writes of the engine. The text is SQLite syntax in every dialect.
    ///
    /// Returns the parsed command, if any, and the number of input bytes
    /// consumed.
    fn parse_internal(&self, sql: &str) -> Result<(Option<Cmd>, usize)>;

    /// Parse the column definition that core keeps for `ALTER TABLE`, such
    /// as `b INTEGER DEFAULT 0`. The text is SQLite syntax in every dialect.
    fn parse_internal_column_definition(&self, sql: &str) -> Result<ast::ColumnDefinition>;

    /// The dialect for the statements that core and the frontend run for
    /// themselves. Those statements are SQLite syntax and expect SQLite
    /// rules in every database.
    fn get_internal_dialect(&self) -> Arc<dyn Dialect>;

    /// Parse a `sqlite_schema` `type='table'` row's SQL into a table
    /// definition, with the types of `schema`.
    ///
    /// Part of the workaround at [POSTGRES_TABLE_SQL_PREFIX]: rows written by
    /// internal engine paths (sequence backing tables, `sqlite_sequence`)
    /// are plain SQLite text without the marker, so the PostgreSQL frontend
    /// reads text without its marker as SQLite text. All text of the SQLite
    /// dialect is SQLite text.
    ///
    /// Part of the workaround at [StoredTable::Wait]: the PostgreSQL frontend gives
    /// [StoredTable::Wait] for a table that it cannot build before its state
    /// is loaded, and calls [crate::SchemaLoad::load_pending_tables] in a
    /// later load step. It decides from what the table is, not from an
    /// attempt to parse it. The SQLite dialect never gives `Wait`.
    // FIXME(pg-stored-text): the SQLite fallback is deleted with
    // [POSTGRES_TABLE_SQL_PREFIX].
    // FIXME(pg-schema-load): deleted with [StoredTable::Wait].
    fn parse_table_sql(&self, schema: &Schema, sql: &str, root_page: i64) -> Result<StoredTable>;

    /// Decode a storage-backed table's persisted SQL into its `CREATE TABLE`
    /// AST.
    ///
    /// Unlike [`Dialect::parse`], this method receives SQL read from
    /// `sqlite_schema` and must recognize the representation produced by
    /// [`Dialect::format_table_sql`] and
    /// [`Dialect::format_rewritten_table_sql`].
    ///
    /// Part of the workaround at [POSTGRES_TABLE_SQL_PREFIX]: internal engine
    /// tables use plain SQLite text, so the PostgreSQL frontend reads text
    /// without its marker as SQLite text, as in [`Dialect::parse_table_sql`].
    // FIXME(pg-stored-text): the SQLite fallback is deleted with
    // [POSTGRES_TABLE_SQL_PREFIX].
    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt>;

    /// Recover SQL that can be prepared to recreate a persisted table.
    ///
    /// The returned statement must create the table in the connection's main
    /// schema, even when the persisted statement originally qualified the
    /// source database. The PostgreSQL frontend removes its marker here, so
    /// replay preserves the DDL of the user.
    ///
    /// Part of the workaround at [POSTGRES_TABLE_SQL_PREFIX]: the PostgreSQL
    /// frontend reads text without its marker (an internal engine table) as
    /// SQLite text, as the SQLite dialect does.
    // FIXME(pg-stored-text): the SQLite fallback is deleted with
    // [POSTGRES_TABLE_SQL_PREFIX].
    fn table_sql_for_replay(&self, sql: &str) -> Result<String>;

    /// Produce the SQL text to store in `sqlite_schema` for a
    /// `CREATE TABLE`.
    ///
    /// `input` is the original statement text as the user wrote it, in the
    /// frontend's dialect; `tbl_name` and `body` are the translated AST.
    /// The SQLite dialect formats canonical SQLite text from the AST. The
    /// PostgreSQL frontend stores `input`, with the name of `tbl_name`.
    ///
    /// Part of the workaround at [POSTGRES_TABLE_SQL_PREFIX]: the PostgreSQL
    /// frontend puts that marker before `input`, because the row has no other
    /// sign that its text is PostgreSQL text.
    // FIXME(pg-stored-text): the marker is deleted with
    // [POSTGRES_TABLE_SQL_PREFIX].
    fn format_table_sql(
        &self,
        input: &str,
        tbl_name: &QualifiedName,
        body: &CreateTableBody,
    ) -> Result<String>;

    /// The text of `statement`, a `CREATE TABLE`, `ALTER TABLE`, `CREATE
    /// INDEX` or `CREATE POLICY` statement in the syntax of the dialect,
    /// with the schema of each call of `calls` before the name of the call,
    /// in the expressions of the statement that the schema stores: a
    /// DEFAULT, a CHECK constraint, a key and the predicate of an index, and
    /// a condition of a policy. A call of `statement` that is not in `calls`
    /// stays as it is. The stored text of a table is made
    /// from the result ([`Dialect::format_table_sql`],
    /// [`TableChange::Alter`]), and it is read with the search path of no
    /// session, as is the stored text of an index
    /// ([`Dialect::format_index_sql`]). The stored conditions of a policy are the conditions of the
    /// result, and each statement that applies the policy reads them with
    /// its own search path.
    ///
    /// The engine calls this only with calls for which the typer of the
    /// dialect gave a schema ([`DialectTyper::call_schema_qualifier`]), so a
    /// dialect whose typer gives none does not come here.
    fn table_statement_with_call_schemas(
        &self,
        statement: &str,
        calls: &[CallSchema],
    ) -> Result<String>;

    /// The text to store for `stmt`, a `CREATE TABLE` whose syntax tree the
    /// engine changed, so that the text of no statement says what the table
    /// holds. The engine changes a tree in two cases: it bound names in a
    /// `CREATE TABLE` ([`crate::dialect::TableText::Rewritten`]), and it
    /// changed stored text that [`Dialect::rewrite_stored_table_sql`] left to
    /// it ([`StoredRewrite::ByEngine`]).
    ///
    /// The text is the text of the engine, which SQLite prints with
    /// [`format_rewritten_table_sql`]. A dialect that stores a table of a user
    /// in its own syntax has no text for the tree, and refuses it.
    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String>;

    /// Changes `sql`, the stored text of a table, as `change` says. `sql` is
    /// the `sql` column of a row of the schema table, or the same text that a
    /// table of the schema holds ([`BTreeTable::dialect_sql`]).
    ///
    /// Stored text has two kinds, and the dialect says which kind `sql` is:
    ///
    /// - The dialect wrote `sql` in its own syntax. The dialect makes the new
    ///   text from that syntax and gives [`StoredRewrite::Text`], or
    ///   [`StoredRewrite::Unchanged`] when `change` does not touch the table.
    ///   The syntax tree of the engine, and its printer, have no part in it.
    /// - `sql` is text of the engine: the dialect stores its tables as the
    ///   engine prints them, or the engine made the table for itself. The
    ///   dialect gives [`StoredRewrite::ByEngine`].
    ///
    /// A dialect that stores the tables of users in its own syntax gives
    /// [`StoredRewrite::ByEngine`] only for a table that the engine made. Text
    /// of a table of a user that the dialect does not recognize as its own is
    /// an error of the kind [`crate::LimboError::Corrupt`]: the engine must
    /// not change such a row as if it were its own.
    ///
    /// The engine reads the text of [`StoredRewrite::Text`] with
    /// [`Dialect::parse_table_sql`] and the schema of the statement before a
    /// row stores it. Text that the dialect cannot read fails the statement.
    fn rewrite_stored_table_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite>;

    /// The text to store in the schema table for a new index. `engine_sql`
    /// is the statement as the engine prints it, with the names that the
    /// row stores: the index is `idx_name` and the table is `tbl_name`. The
    /// SQLite dialect stores `engine_sql`. A dialect with expressions that
    /// the parser of the engine does not read stores the text of its own
    /// statement, `index.input`, with the same two names and a marker that
    /// [`Dialect::parse_index_sql`] recognizes.
    fn format_index_sql(
        &self,
        index: &CreateIndex<'_>,
        engine_sql: String,
        idx_name: &ast::Name,
        tbl_name: &ast::Name,
    ) -> Result<String>;

    /// Parses `sql`, the stored text of an index, into its `CREATE INDEX`
    /// statement. `sql` is what [`Dialect::format_index_sql`] gave, or text
    /// of the engine for an index that the engine made for itself.
    fn parse_index_sql(&self, sql: &str) -> Result<Option<Cmd>>;

    /// Changes `sql`, the stored text of an index, for `change`, a rename of
    /// a table or of a column. As for the text of a table
    /// ([`Dialect::rewrite_stored_table_sql`]), the dialect gives
    /// [`StoredRewrite::ByEngine`] for text of the engine, and the new text
    /// or [`StoredRewrite::Unchanged`] for text that it wrote in its own
    /// syntax ([`Dialect::format_index_sql`]).
    fn rewrite_stored_index_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite>;

    /// The tables of the dialect whose rows give the state that it reads a
    /// stored table with. The SQLite dialect has no such table. Today the
    /// load reads these tables after the other tables, which is why
    /// [`StoredTable::Wait`] exists (a workaround).
    // FIXME(pg-schema-load): in the fixed load order (see [StoredTable::Wait])
    // the load reads these tables first.
    fn schema_state_tables(&self) -> &'static [&'static str];

    /// Workaround for the order of the schema load. The state of the dialect
    /// comes from statements that the load steps of the catalog
    /// ([`Catalog::load_steps`]) run after the tables are read, and the
    /// recovery of the logical log of MVCC can run no statement. So the
    /// recovery reads the stored tables of each transaction that it replays
    /// with a copy of the state of the connection, and first calls this to
    /// change the copy for `rows`: the rows of
    /// [`Dialect::schema_state_tables`] that the transaction wrote or
    /// deleted, in the order of the transaction. Only the PostgreSQL
    /// frontend has such rows; the SQLite dialect asserts that `rows` is
    /// empty.
    // FIXME(pg-schema-load): in the fixed load order (see [StoredTable::Wait])
    // every load, the recovery too, reads all rows of the state tables before
    // the tables, and gives them to a method of the dialect that builds the
    // state. That method replaces this one, and the copy of the state of the
    // connection in `build_schema_from_rows` is deleted.
    fn apply_schema_state_rows(&self, schema: &mut Schema, rows: &[SchemaStateRow]) -> Result<()>;

    /// Starts the schema a database of this dialect has before its objects
    /// are read from the file. [`crate::schema::builtin::schema_builder`] has
    /// the catalog tables that every dialect has. A dialect with catalog
    /// tables of its own adds them to that builder (constructed with
    /// [`crate::VirtualTable::new_internal`], which requires no connection).
    ///
    /// [`Dialect::new_schema`] finishes the schema.
    fn schema_builder(&self) -> Result<SchemaBuilder>;

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions;

    /// Whether a database of this dialect has the table-valued modules that
    /// the engine registers when it opens a database (`generate_series`).
    /// Their columns have the types of SQLite.
    fn engine_table_modules(&self) -> EngineTableModules;

    /// Resolve a function name in user SQL to the engine's function IR.
    ///
    /// The dialect owns its scalar function surface: the SQLite dialect
    /// resolves the built-in set, another dialect resolves its own —
    /// mapping names onto engine primitives where it wants them (usually
    /// by composing with [`resolve_builtin_function`]) and onto
    /// [`Func::Dialect`] for functions it executes
    /// itself via [`Dialect::exec_scalar_function`]. Consulted
    /// before extension functions; engine-generated helper statements
    /// always resolve with SQLite semantics instead.
    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>>;

    /// Whether `word` is a keyword of the dialect that stands for a value
    /// in an expression. The value is fixed while a statement runs and can
    /// be different in the next statement. The engine gets the value when
    /// the statement runs: it calls [Dialect::exec_scalar_function] with
    /// the word as the name and no arguments. A keyword literal with a
    /// word that the dialect does not know is an error in an expression.
    fn is_value_keyword(&self, word: &str) -> bool;

    /// Whether `expr` is a constant that cannot fail: it reads no row,
    /// gives the same value each time, and raises no error. The engine
    /// asks about an expression that it cannot decide itself, such as a
    /// cast of a literal, where the dialect knows which text the type
    /// accepts. The engine can leave such an expression out of a statement
    /// when nothing reads its value.
    fn is_constant_that_cannot_fail(&self, expr: &ast::Expr) -> bool;

    /// Run built-in scalar function `func` on the registers that hold its
    /// arguments.
    ///
    /// SQLite runs the shared implementation in [`call_builtin_scalar`]. A
    /// dialect runs the functions whose behavior differs itself, and gives
    /// the other functions to [`call_builtin_scalar`].
    fn call_scalar(
        &self,
        context: &ScalarFuncContext<'_>,
        func: &ScalarFunc,
        args: &[Register],
    ) -> Result<Value>;

    /// Execute a dialect scalar function at runtime.
    ///
    /// Receives the connection — unlike extension functions — because
    /// catalog functions need to inspect the
    /// schema. Only reached through [`Func::Dialect`],
    /// so a dialect that never resolves to that variant returns a
    /// "no such function" error.
    fn exec_scalar_function(&self, conn: &Connection, name: &str, args: &[Value]) -> Result<Value>;

    /// The SQL function that a call of `name` with `argument_count`
    /// arguments calls, or `None` when the call is of no SQL function. A
    /// dialect uses it for functions that users define with an SQL
    /// expression. Consulted for a name that
    /// [`Dialect::resolve_function`] does not resolve, before extension
    /// functions.
    fn resolve_sql_function(
        &self,
        scope: &FunctionScope<'_>,
        name: &str,
        argument_count: usize,
    ) -> Result<Option<SqlFunction>>;

    /// Whether `t.c` reads only the nearest query that has a table named `t`.
    ///
    /// SQLite keeps searching outer queries when that table has no column
    /// `c`. PostgreSQL stops there and reports that the column does not
    /// exist.
    fn qualified_column_uses_nearest_table_only(&self) -> bool;

    /// Whether the arguments of a table function can only name columns of the
    /// tables listed before it in FROM.
    ///
    /// SQLite looks in every table of the query, so `json_each(value)` reads
    /// `json_each.value` and `json_each(t.x), t` is accepted. PostgreSQL only
    /// lets a function in FROM read the tables to its left.
    fn table_function_arguments_read_only_earlier_tables(&self) -> bool;

    /// Whether the ON, USING or NATURAL condition of a join can only name the
    /// tables listed since the last comma in FROM.
    ///
    /// In SQLite a comma is one more join operator, so the condition of
    /// `a, b JOIN c ON ...` sees `a`. In PostgreSQL JOIN binds tighter than a
    /// comma: the condition only sees `b` and `c`.
    fn join_condition_reads_only_tables_since_comma(&self) -> bool;

    /// Whether RETURNING names the row that the statement wrote by the table
    /// name of the target, instead of through the FROM entry of the target.
    ///
    /// SQLite resolves RETURNING through the table name, so with
    /// `DELETE FROM t AS x` the term `t.a` works and `x.a` fails. The row is
    /// a pseudo table (trigger.c, codeReturningTrigger, NC_UBaseReg), which
    /// a name with a schema does not find (resolve.c, lookupName), so
    /// `main.t.a` fails. PostgreSQL resolves it through the FROM entry of the
    /// target: `x.a` works, `t.a` is an invalid reference to a FROM-clause
    /// entry, and without an alias `public.t.a` works.
    fn returning_uses_table_name(&self) -> bool;

    /// The name that a result column without a name takes from a scalar
    /// subquery in `expr`, the bound expression of the column. None leaves
    /// the column without a name, which a dialect that types must not do.
    /// `first_column_name` gives the name of the
    /// first result column of the subquery with an id.
    ///
    /// SQLite gives each result column a name in its parser: the text of an
    /// expression without an alias is its name (sqlite3ExprListSetSpan).
    /// PostgreSQL names a scalar subquery after the first result column of
    /// the subquery, which it names after it expands a `*` there. A cast, a
    /// COLLATE, a subscript and the ELSE of a CASE pass the name of the
    /// subquery through (parse_target.c, FigureColnameInternal). The
    /// PostgreSQL translator does not know the columns of a `*`, so it gives
    /// such a column no name.
    fn result_column_name_from_subquery(
        &self,
        expr: &ast::Expr,
        first_column_name: &dyn Fn(ast::TableInternalId) -> Option<String>,
    ) -> Option<String>;

    /// The rules that say when two names are the same name.
    fn ident_rules(&self) -> &'static dyn crate::schema::ident::IdentRules;

    /// Whether an expression stored in the schema is bound when it is
    /// created. A sequence, or an SQL function of the dialect, named without
    /// a schema is bound to the schema it is found in, and a call in a
    /// column DEFAULT is chosen and checked.
    ///
    /// SQLite stores such an expression as written and resolves it when a
    /// statement uses it, so a database can hold a DEFAULT that names no
    /// function and must still open.
    fn binds_names_at_create(&self) -> bool;

    /// Workaround for the order of the schema load. The load reads the
    /// schema rows before the load steps of the catalog
    /// ([`Catalog::load_steps`]) read the state of the dialect, and an
    /// expression that the schema stores (a DEFAULT, a CHECK constraint, a
    /// generated column, an index expression) of the PostgreSQL frontend can
    /// name a function, a type or a relation of a user from that state. When
    /// this gives true, the load binds such expressions in a last load step,
    /// after the load steps of the catalog, and not when it reads the schema
    /// rows. The loads are the open of a database, a reload of the schema,
    /// and the recovery of an MVCC log at an open, which runs before the
    /// load steps of the open. True for the PostgreSQL frontend, false for
    /// SQLite.
    // FIXME(pg-schema-load): in the fixed load order (see [StoredTable::Wait])
    // the bind of the stored expressions is the last step of every load. Then
    // this method, `StoredExpressionBind` and the load step
    // `StoredExpressions` are deleted.
    fn binds_stored_expressions_after_load_steps(&self) -> bool;

    /// The error of a statement that changed the schema, when an expression
    /// that the schema stores cannot be bound afterwards as a load of the
    /// schema binds it ([`Schema::bind_schema_expressions`]). `cause` is
    /// the failure of that bind, and `malformed` is the error that a load
    /// of such a schema gives. The statement fails with the result, and
    /// its change is not stored.
    ///
    /// SQLite gives `malformed`.
    fn stored_expression_bind_failure(
        &self,
        cause: &LimboError,
        malformed: LimboError,
    ) -> LimboError;

    /// The names that read the row id of a table that has no column with the
    /// name. SQLite has three (lookupName in resolve.c).
    fn row_id_names(&self) -> &'static [&'static str];

    /// The error of a statement that every dialect refuses for the reason
    /// `refusal`. SQLite gives [Refusal::sqlite_error].
    fn refusal_error(&self, refusal: Refusal<'_>) -> LimboError;

    /// The name that a message gives the relation `name` of `namespace`.
    fn relation_name_in_messages(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> String;

    /// The objects that depend on the table or view `name` of `namespace`,
    /// directly or through other objects, which DROP without CASCADE refuses
    /// to leave without it: views and the foreign keys of other tables. Each
    /// object comes before the objects that it depends on, so they can be
    /// dropped in this order.
    ///
    /// SQLite records no dependencies: it drops the relation, a view that
    /// reads it fails when it is read, and its foreign keys are handled as
    /// for a `DELETE` of every row
    /// ([Dialect::table_removal_runs_foreign_key_actions]).
    fn relation_dependents(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> Vec<Dependent>;

    /// Whether a database of this dialect supports namespaces: the objects of
    /// a namespace are kept in the schema rows of the main database
    /// under names that encode the namespace's id, which the loader decodes
    /// and which no user object may be named.
    ///
    /// PostgreSQL stores its schemas this way. SQLite has no namespaces, so
    /// a name that looks like a mangled name is an ordinary name.
    fn supports_namespaces(&self) -> bool;

    /// Whether a relation name is unique within its schema across kinds, so
    /// that a table and a sequence cannot share one. PostgreSQL's are.
    /// SQLite lets a sequence take a table's name, and keeps its own rules
    /// for tables, views and indexes.
    fn relation_names_unique_across_kinds(&self) -> bool;

    /// Where the dialect stores the objects of a database. SQLite stores them
    /// as rows of `sqlite_schema`, with [`SqliteCatalog`].
    fn catalog(&self) -> &dyn Catalog;

    /// The decisions of the dialect to accept or refuse a statement. A
    /// dialect that implements [DialectChecks] itself returns `self`.
    fn checks(&self) -> &dyn DialectChecks;

    /// The dialect's type system for `schema`, the schema of the main
    /// database that a statement is compiled against. A dialect can store
    /// types and functions of its users in the schema, and its typer must
    /// see them. `schema` is None for a definition that is read without a
    /// schema: the stored SQL of a table that [Dialect::parse_table_sql]
    /// reads, and the columns of a virtual table that a module declares.
    /// A dialect that implements [DialectTyper] itself returns `Some(self)`.
    ///
    /// None for a dialect with no type system of this kind, such as SQLite.
    /// Its statements have no typed nodes and its columns have no types of
    /// a dialect, so the rules of the engine run for them.
    fn typer<'a>(&'a self, schema: Option<&'a Schema>) -> Option<&'a dyn DialectTyper>;

    /// The id of the role named `name`, case-sensitively, when the dialect
    /// stores roles. A dialect without roles has none, so a connection can
    /// run only as the superuser.
    fn role_by_name(&self, schema: &Schema, name: &str) -> Option<RoleId>;

    /// Whether `role` passes every privilege check. [`RoleId::SUPERUSER`]
    /// does in every dialect.
    fn role_is_superuser(&self, schema: &Schema, role: RoleId) -> bool;

    /// Whether row-level security does not limit `role`. As in PostgreSQL,
    /// it does not limit a superuser.
    fn role_bypass_rls(&self, schema: &Schema, role: RoleId) -> bool;

    /// Whether a session whose current role is `member` may switch to `role`
    /// with `SET ROLE`. A superuser may switch to any role, any role may
    /// switch to itself, and no session may switch to [`RoleId::PUBLIC`].
    fn can_set_role(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool;

    /// Whether `member` has the privileges of `role`: it is `role`, a
    /// superuser, or, in a dialect with role membership, a role that
    /// inherits the privileges of `role`. An owner check asks this of the
    /// owner, so a role with the owner's privileges acts as the owner.
    fn role_has_privileges_of(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool;

    /// The role that owns relation `name` of `namespace`, when the dialect
    /// stores ownership. None means ownership is unknown, and only a
    /// superuser may drop or alter the relation.
    fn relation_owner(&self, schema: &Schema, namespace: NamespaceId, name: &str)
        -> Option<RoleId>;

    /// The sequences of `namespace` that `column` of table `table` owns, or
    /// that any column of the table owns when `column` is None.
    ///
    /// Which column owns a sequence has to be stored in a table of its own,
    /// so only a dialect that keeps one has owned sequences. SQLite has none.
    fn owned_sequences(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &str,
        column: Option<&str>,
    ) -> Vec<String>;

    /// Whether `role` has `privilege` on relation `name` of `namespace`,
    /// from the privileges the dialect stores. A dialect without privileges
    /// gives every role every privilege.
    fn role_has_relation_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        role: RoleId,
        privilege: Privilege,
    ) -> bool;

    /// Whether `role` has `privilege` on column `column` of relation `name`
    /// of `namespace`, from the privileges the dialect stores for single
    /// columns. A privilege on the whole relation, which
    /// [`Self::role_has_relation_privilege`] gives, does not count here: a
    /// statement asks for it first, and asks for the columns it uses only
    /// when the role lacks it. A dialect without column privileges gives
    /// none.
    fn role_has_column_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        column: &str,
        role: RoleId,
        privilege: Privilege,
    ) -> bool;

    /// Whether `role` has `privilege` on at least one column of relation
    /// `name` of `namespace`, as [`Self::role_has_column_privilege`] says for
    /// one column. A statement that needs the privilege and uses no column
    /// asks this, such as `SELECT count(*) FROM t`.
    fn role_has_any_column_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        role: RoleId,
        privilege: Privilege,
    ) -> bool;

    /// Whether `role` has `privilege`, USAGE or CREATE, on `namespace` of the
    /// main database, from the privileges the dialect stores. A dialect
    /// without privileges on namespaces gives every role both.
    fn role_has_namespace_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        role: RoleId,
        privilege: Privilege,
    ) -> bool;

    /// Whether table `name` of `namespace` has row-level security enabled.
    /// A dialect without row-level security never has it enabled.
    fn table_rls_enabled(&self, schema: &Schema, namespace: NamespaceId, name: &str) -> bool;

    /// The policies of table `name` of `namespace`, for every role and
    /// command. A dialect without row-level security has none.
    fn row_security_policies<'a>(
        &self,
        schema: &'a Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> &'a [RowPolicy];

    /// The namespaces that a new database has. The catalog stores no row
    /// for them. When DROP SCHEMA drops one, the catalog records that, and
    /// gives its id to [`Schema::load_namespace_names`] when the schema is
    /// loaded.
    ///
    /// PostgreSQL has the schema public. SQLite has no namespaces.
    fn default_namespaces(&self) -> &'static [(NamespaceId, &'static str)];

    /// The order in which the foreign keys that reference a row apply to it
    /// when a statement deletes the row or changes its key. The order decides
    /// the result when one key has `RESTRICT` and the action of another key
    /// removes the reference.
    ///
    /// SQLite puts each key that it reads from the schema at the front of
    /// the list of the keys of the parent table, so the newest key comes
    /// first. PostgreSQL fires the triggers of the keys in the order in which
    /// the keys were created.
    fn foreign_key_order(&self) -> ForeignKeyOrder;

    /// When an UPDATE of a row changes a key of the row that a foreign key
    /// references. Only a changed key runs the ON UPDATE action of the
    /// foreign key and the checks of its child rows.
    ///
    /// SQLite compares the old and the new value of each key column with the
    /// comparison of the column (`old.k IS new.k`). PostgreSQL compares the
    /// stored bytes of the two values (`datum_image_eq` in `ri_KeysEqual`),
    /// so that a new value that is equal to the old one but has other bytes,
    /// such as the numeric 1.00 for 1.0, reaches the child rows.
    fn referenced_key_change(&self) -> ReferencedKeyChange;

    /// Whether a new connection checks foreign keys. The connection can
    /// change it later with [crate::Connection::set_foreign_keys_enabled].
    ///
    /// PostgreSQL always checks foreign keys. SQLite checks them only after
    /// `PRAGMA foreign_keys = ON`.
    fn enforces_foreign_keys_by_default(&self) -> bool;

    /// Whether `ON DELETE RESTRICT` and `ON UPDATE RESTRICT` fail a statement
    /// before the row is deleted or updated and before the action of any
    /// other key runs, when a child row references the old key.
    ///
    /// In SQLite, RESTRICT is one step in [Dialect::foreign_key_order]. It
    /// runs after the row is deleted or updated, and fails only if a child
    /// row still references the old key at its turn.
    fn checks_restrict_before_actions(&self) -> bool;

    /// Whether `DROP TABLE` and `TRUNCATE` run the foreign key actions on the
    /// rows that they remove, as a `DELETE` does: `CASCADE`, `SET NULL` and
    /// `SET DEFAULT` change the child rows, and `RESTRICT` and `NO ACTION`
    /// fail when a child row references a removed row.
    ///
    /// SQLite runs them: when foreign keys are on and a key references the
    /// table, or the table has a deferred key, `DROP TABLE` first deletes
    /// every row of the table (`sqlite3FkDropTable`). PostgreSQL runs none.
    /// A dialect can return false only if [Dialect::relation_dependents]
    /// lists the foreign keys of other tables that reference the table, so
    /// that DROP TABLE refuses them, and [DialectChecks::check_truncate]
    /// refuses them for TRUNCATE, unless the statement removes their tables.
    /// Then the statement, with the other statements of the same removal,
    /// removes every row that references a removed row, so no immediate
    /// violation remains. The removal does not count rows for deferred keys:
    /// with [crate::Connection::set_defer_foreign_keys] on, a violation that
    /// the transaction counted for a removed row stays counted, and COMMIT
    /// fails. PostgreSQL refuses such a removal earlier, with 55006, because
    /// the table has pending trigger events.
    fn table_removal_runs_foreign_key_actions(&self) -> bool;

    /// Which UPDATE checks a child key that it assigns without changing it
    /// (see [UnchangedChildKeyCheck]).
    fn unchanged_child_key_check(&self) -> UnchangedChildKeyCheck;

    /// Whether `INSERT ... ON CONFLICT DO UPDATE` fails when the conflicting
    /// row was already inserted or updated by the same statement.
    ///
    /// PostgreSQL raises an error so that the result does not depend on the
    /// order of the proposed rows. SQLite updates the row again.
    fn upsert_rejects_row_written_by_same_statement(&self) -> bool;

    /// How `argument` names a sequence. `argument` is the first argument of
    /// a call of `nextval`, `currval` or `setval` in an expression as a
    /// statement wrote it or as the schema stores it. None when it is not a
    /// constant that names a sequence.
    ///
    /// In SQLite it is a string with the name. In PostgreSQL it is a string
    /// with the name, also when the string is cast to regclass, and the oid
    /// of the relation in a stored definition.
    fn sequence_named_by<'a>(&self, argument: &'a ast::Expr) -> Option<SequenceArgument<'a>>;

    /// Which operands of `a AND b` and `a OR b` run when the expression is
    /// computed as a value.
    ///
    /// SQLite computes both operands, so an error of the right operand
    /// shows when the left operand alone decides the result:
    /// `0 AND abs(-9223372036854775807 - 1)` fails with "integer overflow".
    /// PostgreSQL does not run the right operand then (the BoolExpr steps of
    /// its executor): `false AND 1 / 0 = 1` is false.
    fn boolean_value_evaluation(&self) -> BooleanEvaluation;

    /// How the counts of LIMIT and OFFSET are computed.
    ///
    /// SQLite computes the LIMIT and then the OFFSET. A count that is not
    /// an integer fails with "datatype mismatch", as NULL does. A negative
    /// LIMIT is no limit, and a negative OFFSET skips no rows.
    /// PostgreSQL computes the OFFSET and then the LIMIT (recompute_limits
    /// of its executor). A NULL count is no LIMIT and no OFFSET, and a
    /// negative count is an error.
    fn row_count_evaluation(&self) -> RowCountEvaluation;

    /// Whether a subquery used as an expression, such as `x = (SELECT ...)`,
    /// raises an error when it returns more than one row.
    ///
    /// PostgreSQL raises SQLSTATE 21000. SQLite uses the first row.
    fn rejects_scalar_subquery_with_several_rows(&self) -> bool;

    /// Which names a clause of a SELECT can read besides the tables of its
    /// own FROM clause.
    ///
    /// SQLite (resolve.c, resolveSelectStep) binds WHERE, ON and HAVING with
    /// the result aliases (NC_UEList), and GROUP BY and ORDER BY with them in
    /// resolveOrderGroupBy. A subquery in such a clause reads the aliases too.
    /// SQLite binds GROUP BY and ORDER BY without the enclosing queries: "The
    /// ORDER BY and GROUP BY clauses may not refer to terms in outer queries".
    /// The tables on the left of a LATERAL subquery, which SQLite does not
    /// have, are not an enclosing query, so every clause of the subquery
    /// reads them, as in PostgreSQL.
    ///
    /// PostgreSQL finds a result alias only in a GROUP BY or ORDER BY term
    /// that is only a name (parse_clause.c, findTargetlistEntrySQL92), and
    /// every clause reads the enclosing queries.
    fn clause_scope(&self, clause: ClauseKind) -> Visibility;

    /// Whether the body of a CTE can name the columns of the queries around
    /// the FROM clause that uses the CTE.
    ///
    /// SQLite binds the body where a FROM clause names the CTE (select.c,
    /// resolveFromTermToCte), so in
    /// `WITH c AS (SELECT a) SELECT (SELECT a FROM c) FROM t` the body reads
    /// `t.a`. PostgreSQL binds the body where the WITH clause is: it sees
    /// only the queries around the query that has the WITH clause, and
    /// PostgreSQL 18 reports that `a` does not exist (42703).
    fn cte_body_sees_queries_around_its_use(&self) -> bool;

    /// Whether a query of a WITH clause without RECURSIVE sees its own name
    /// and the names of the queries after it in the clause.
    ///
    /// SQLite gives the names of a WITH clause to all of its queries, with
    /// RECURSIVE or without it (select.c, searchWith), so
    /// `WITH c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3)`
    /// is a recursive query. In PostgreSQL only WITH RECURSIVE does that
    /// (transformWithClause in parse_cte.c). Without RECURSIVE a query sees
    /// the queries before it, and another name is the name of a query of a
    /// WITH clause around this one, or of a table.
    fn plain_with_query_sees_itself_and_later_queries(&self) -> bool;

    /// What a term of the ORDER BY of a compound SELECT can be.
    fn compound_order_by_terms(&self) -> CompoundOrderByTerms;

    /// Whether EXISTS drops the result columns, the DISTINCT and the ORDER BY
    /// of `query`, so that it never evaluates them.
    ///
    /// SQLite always drops them: it generates no code for the result columns
    /// of EXISTS (select.c, selectInnerLoop with SRT_Exists) and drops its
    /// ORDER BY (select.c, IgnorableDistinct). It also reports a misused
    /// aggregate only when it generates the code that reads it (expr.c,
    /// TK_AGG_FUNCTION), so `SELECT a FROM t WHERE EXISTS (SELECT sum(t.a))`
    /// returns rows.
    ///
    /// PostgreSQL 18 drops them only when simplify_EXISTS_query
    /// (subselect.c) accepts the query, and it runs the other queries as
    /// they are. So `EXISTS (SELECT max(a), 1/0 FROM t)` fails.
    fn exists_drops_result_columns(&self, query: &ExistsQuery) -> bool;

    /// Whether binding names stops at the first error.
    /// - SQLite's resolver (resolve.c) goes on after an error, and each later
    ///   error replaces the one before it (sqlite3ErrorMsg). It reports an
    ///   aggregate that no query computes later, in the code that reads it
    ///   (expr.c, TK_AGG_FUNCTION).
    /// - PostgreSQL's parse analysis reports each error with ereport(ERROR),
    ///   which leaves the statement at once (elog.c, errfinish), so the first
    ///   error wins. A misused aggregate is one of these errors: 42803 from
    ///   parse_agg.c, check_agglevels_and_constraints, when transformExpr
    ///   reaches the call. Its planner never sees the statement.
    fn binding_stops_at_first_error(&self) -> bool;

    /// Whether an ORDER BY or DISTINCT ON term can call an aggregate when the
    /// query has no GROUP BY and no aggregate in its result columns or HAVING.
    /// - In SQLite it cannot. A query is an aggregate query when it has a
    ///   GROUP BY or an aggregate in its result columns (resolve.c, resolveSelectStep, which
    ///   sets SF_Aggregate before it resolves the ORDER BY). An aggregate in
    ///   the ORDER BY of another query is a misuse, which the code that reads
    ///   it reports (expr.c, TK_AGG_FUNCTION).
    /// - In PostgreSQL, an aggregate is allowed in ORDER BY and DISTINCT ON
    ///   (parse_agg.c, check_agglevels_and_constraints, EXPR_KIND_ORDER_BY and
    ///   EXPR_KIND_DISTINCT_ON). It sets p_hasAggs, and transformSelectStmt
    ///   (analyze.c) then checks the query as an aggregate query
    ///   (parseCheckAggregates).
    ///
    /// When this is true, binding does not report such an aggregate as a
    /// misuse.
    fn sort_term_allows_aggregate(&self) -> bool;

    /// Whether the SET values of `UPDATE ... FROM` are an aggregate context:
    /// an aggregate there aggregates over all the joined rows.
    /// - In SQLite they are. It codes UPDATE FROM as a SELECT whose result
    ///   columns are the SET values (update.c, updateFromSelect), so an
    ///   aggregate in SET makes that SELECT an aggregate query.
    /// - In PostgreSQL they are not. An aggregate in SET is an error, with
    ///   or without FROM (parse_agg.c, check_agglevels_and_constraints,
    ///   EXPR_KIND_UPDATE_SOURCE).
    fn update_from_set_computes_aggregates(&self) -> bool;

    /// The order in which UPDATE binds its SET values, its RETURNING list
    /// and its WHERE clause, after FROM. The order decides which use of a
    /// parameter gives the parameter its type, and which error a statement
    /// with several errors reports.
    /// - SQLite binds SET, then RETURNING, then WHERE.
    /// - PostgreSQL binds WHERE, then RETURNING, then SET
    ///   (transformUpdateStmt).
    fn update_clause_order(&self) -> [UpdateClause; 3];

    /// Whether a HAVING clause makes the query an aggregate query when the
    /// query has no GROUP BY and no aggregate in its result columns.
    /// - In SQLite it does not. A query is an aggregate query when it has a
    ///   GROUP BY or an aggregate in its result columns (resolve.c,
    ///   resolveSelectStep). Otherwise HAVING is an error: "HAVING clause on
    ///   a non-aggregate query".
    /// - In PostgreSQL it does. The query is grouped into one group, even
    ///   when HAVING calls no aggregate (analyze.c, transformSelectStmt, and
    ///   parse_agg.c, parseCheckAggregates, which checks a query that has
    ///   havingQual), so `SELECT 1 FROM t HAVING true` returns one row.
    fn having_makes_query_grouped(&self) -> bool;

    /// Whether each ORDER BY term of a SELECT DISTINCT must be a result
    /// column.
    ///
    /// PostgreSQL raises SQLSTATE 42P10 (parse_clause.c,
    /// transformDistinctClause). SQLite sorts by any expression.
    fn distinct_order_by_must_be_result_column(&self) -> bool;

    /// Whether integer division by zero raises an error.
    ///
    /// PostgreSQL raises SQLSTATE 22012. SQLite returns NULL.
    fn errors_on_zero_divisor(&self) -> bool;

    /// Whether a constant expression that can raise an error, such as
    /// `abs(-9223372036854775808)`, is evaluated only when the statement reaches it.
    ///
    /// SQLite evaluates it the first time it is reached, so
    /// `SELECT abs(-9223372036854775808) FROM t` returns no rows when t is empty.
    /// PostgreSQL evaluates constants when it plans the statement and raises the error.
    fn evaluates_failing_constants_when_reached(&self) -> bool;

    /// Whether `sum()` and `avg()` count their infinite inputs apart from
    /// the total of the finite ones.
    ///
    /// PostgreSQL does, so a moving window frame gives a finite result again
    /// once its infinite values leave it. SQLite adds them to the total.
    /// Removing a row from a window frame adds its negation, so once an
    /// infinite value leaves, the total is `Inf - Inf`, which is NaN, and
    /// the result stays NULL.
    fn sum_counts_infinite_inputs(&self) -> bool;

    /// Whether a REAL can be NaN.
    ///
    /// SQLite cannot: a result that is not a number is NULL, and the bits of a
    /// NaN in a database file are read as NULL. So the SQLite dialect never
    /// writes a NaN to a record, and reads one from a record as NULL.
    /// PostgreSQL's float4 and float8 have NaN as a value.
    fn nan_is_a_value(&self) -> bool;

    /// Whether `ALTER TABLE ADD COLUMN` with a non-constant default works on
    /// a table that has rows.
    ///
    /// PostgreSQL rewrites the table and computes the default for each
    /// existing row. SQLite raises an error unless the table is empty.
    fn add_column_computes_default_for_existing_rows(&self) -> bool;

    /// Whether constraint errors report the values that broke the constraint.
    ///
    /// PostgreSQL shows them in the error DETAIL, so the output function of
    /// the type of each column writes them before the error is raised.
    /// SQLite's messages name only the columns, so no output function runs.
    fn constraint_errors_show_values(&self) -> bool;

    /// Whether INSERT generates a rowid for an `INTEGER PRIMARY KEY` that is
    /// NULL or not given.
    ///
    /// SQLite does. PostgreSQL gives a key that is not given the column
    /// DEFAULT, and rejects a NULL key.
    fn generates_integer_primary_keys(&self) -> bool;

    /// Whether each column of a PRIMARY KEY is NOT NULL.
    ///
    /// In PostgreSQL it is. In SQLite the kind of the table decides: a key
    /// column of a STRICT table or of a WITHOUT ROWID table is NOT NULL, and
    /// each other key column accepts NULL, except the rowid alias
    /// ([Dialect::generates_integer_primary_keys]).
    fn primary_key_implies_not_null(&self) -> bool;

    /// Whether the triggers that a statement fires at the same time run in
    /// the order of their names.
    ///
    /// PostgreSQL runs them in the byte order of their names. SQLite runs the
    /// triggers of a table from the newest to the oldest. The schema keeps a
    /// quoted name of tursopg in lower case, so the order is the order of
    /// PostgreSQL only for names in lower case: PostgreSQL runs `"B"` before
    /// `a`.
    fn fires_triggers_in_name_order(&self) -> bool;

    /// Whether CREATE TABLE AS declares a column of a registered type that
    /// keeps its stored value, such as a float, with the name of the type, as
    /// PostgreSQL keeps the type of each result column. If not, it declares
    /// the affinity of the expression, as SQLite does.
    fn ctas_declares_registered_types(&self) -> bool;
    /// Appends a blob element of an array to the array's text, as in
    /// `{"X'6162'"}`.
    ///
    /// PostgreSQL writes a bytea element as quoted hex: `{"\\x6162"}`.
    fn write_array_blob_element(&self, out: &mut String, blob: &[u8]);

    /// The type of the expression `expr`. The answer is final: the dialect
    /// has no type to fall back on, and types the sub-expressions of `expr`
    /// itself through `typer`. `expr` has no parentheses, unary plus or
    /// COLLATE around it.
    fn type_of(&self, expr: &ast::Expr, typer: &ExprTyper<'_, '_>) -> ExprType;

    /// Whether core compares the types of the two sides of each comparison in
    /// a CHECK constraint of a STRICT table when it creates the table, and
    /// refuses a mismatch such as a text column against an integer. A dialect
    /// whose typer resolves each operator from the types of its operands
    /// answers false: its own rules refuse the operators that have no row,
    /// and cast the operands that have one.
    fn core_checks_check_constraint_types(&self) -> bool;

    /// What ALTER TABLE DROP COLUMN does with a `FOREIGN KEY (...)` table
    /// constraint that names the dropped column.
    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey;

    /// Whether a statement converts the new values of a row to the types of
    /// their columns before it checks NOT NULL.
    ///
    /// PostgreSQL does, so a value that its conversion turns into NULL fails
    /// the check. SQLite checks NOT NULL first, unless the table is STRICT
    /// and has generated columns.
    fn converts_values_before_not_null(&self) -> bool;

    /// When CREATE TABLE refuses a foreign key that has a different number
    /// of columns than the column list after `REFERENCES`.
    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck;
}

/// The parts of the query of EXISTS that can make EXISTS evaluate its result
/// columns. See [Dialect::exists_drops_result_columns].
#[derive(Debug, Clone, Copy, Default)]
pub struct ExistsQuery {
    /// The query is a compound SELECT.
    pub set_operation: bool,
    /// The query has HAVING.
    pub having: bool,
    /// The query computes an aggregate or a window function. `None` before
    /// the query is bound, when this is not known yet.
    pub aggregates_or_windows: Option<bool>,
    /// The query has OFFSET, also OFFSET NULL.
    pub offset: bool,
    /// The LIMIT of the query is the constant 0, or is not a constant. `None`
    /// before the query is bound, when this is not known yet.
    pub limit_not_positive_constant: Option<bool>,
}

pub use crate::translate::alter::literal_default_value;
pub use crate::translate::expr::expr_type::{
    cast_type, first_and_third_arguments, iif_values, BuiltinType, ExprType, ExprTyper,
};

/// A type in a cast: the type of the operand, or the target.
#[derive(Debug, Clone)]
pub struct TypeRef {
    pub identity: TypeIdentity,
    /// 0 for a type that is not an array.
    pub array_dimensions: u32,
    /// The modifiers of the type as they are written or declared, such as the
    /// 3 of `varchar(3)` or the 10 and 2 of `numeric(10, 2)`. Core does not
    /// interpret them. Empty for a type without modifiers, and for the type of
    /// an expression.
    pub modifiers: Vec<ast::Expr>,
}

/// How core knows a type.
#[derive(Debug, Clone)]
pub enum TypeIdentity {
    /// A type by the name it is written with, such as `INTEGER`. The same name can stand for different types in a column,
    /// in a CAST and as the type of an expression.
    Name(String),
}

impl TypeRef {
    /// The name the type is written with.
    pub fn name(&self) -> &str {
        match &self.identity {
            TypeIdentity::Name(name) => name,
        }
    }
}

/// A clause of a SELECT whose names `Dialect::clause_scope` describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClauseKind {
    Where,
    On,
    GroupBy,
    Having,
    /// ORDER BY and DISTINCT ON.
    OrderBy,
}

/// The names that a clause of a SELECT can read besides its own FROM clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Visibility {
    /// Where the clause can name the aliases of the result columns.
    pub result_aliases: ResultAliases,
    /// Whether the clause can name the columns of the enclosing queries, and
    /// the result aliases that the enclosing clause can name. The tables on
    /// the left of a LATERAL subquery are not an enclosing query.
    pub enclosing_queries: bool,
}

/// What a term of the ORDER BY of a compound SELECT can be. In each dialect
/// it can be the number of a result column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompoundOrderByTerms {
    /// The alias or the name of a result column of a SELECT, or an
    /// expression that is equal to a result column of a SELECT. The first
    /// SELECT that has the name or the expression decides. A COLLATE around
    /// the term gives the collation of the sort. This is SQLite's
    /// resolveCompoundOrderBy and resolveOrderByTermToExprList (resolve.c).
    AnyArm,
    /// The name of one result column of the first SELECT. A name that no
    /// result column of the first SELECT has, a name that two of them have,
    /// and each other expression is an error. This is PostgreSQL's
    /// transformSetOperationStmt (analyze.c).
    FirstArmName,
}

/// Where a clause can name the aliases of the result columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultAliases {
    /// Nowhere.
    None,
    /// Only as a term that is only a name, with a COLLATE counted as a part
    /// of the term. A subquery in the clause cannot name them. In ORDER BY it
    /// is an error when result columns with different expressions have the
    /// name. The term is then that result column, and not a copy of its
    /// value: a subquery in it is evaluated one time for each row. This is
    /// PostgreSQL's findTargetlistEntrySQL92 (parse_clause.c).
    WholeTerm,
    /// Anywhere in the clause, the subqueries in it included. In ORDER BY,
    /// SQLite ignores a COLLATE around a name (resolveOrderGroupBy), and the
    /// first result column with the name is used.
    AnyName,
}

/// The table-valued modules of the engine that a dialect has
/// ([Dialect::engine_table_modules]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineTableModules {
    /// All of them, as in SQLite.
    All,
    /// None of them. The dialect has its own functions in FROM.
    None,
}

/// The order in which the foreign keys that reference a row apply to it. A
/// key is newer than another key when its table was created later, or when it
/// comes later in the definition of the same table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForeignKeyOrder {
    /// The newest key comes first, as in SQLite.
    NewestFirst,
    /// The oldest key comes first, as in PostgreSQL.
    OldestFirst,
}

/// When an UPDATE changes a key that a foreign key references
/// ([Dialect::referenced_key_change]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReferencedKeyChange {
    /// When the new value of a key column is not equal to the old value under
    /// the comparison of the column, where two NULLs are equal. As in SQLite.
    UnequalValue,
    /// When the new stored value of a key column has other bytes than the old
    /// stored value, also when the two values are equal. As in PostgreSQL.
    OtherStoredBytes,
}

/// How the first argument of a call of a function of a sequence names the
/// sequence ([Dialect::sequence_named_by]).
#[derive(Debug, Clone, PartialEq)]
pub enum SequenceArgument<'a> {
    /// The text of a string constant with the name, as the engine keeps the
    /// text of a string: with its quotes.
    Name(&'a str),
    /// A value that the typer of the dialect reads
    /// ([DialectTyper::sequence_of]).
    Value(ast::Datum),
}

/// The operands of `a AND b` and `a OR b` that run when the expression is
/// computed as a value ([Dialect::boolean_value_evaluation]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BooleanEvaluation {
    /// Both operands run, as in SQLite.
    BothOperands,
    /// The right operand does not run when the left operand decides the
    /// result: a false left operand of AND, or a true left operand of OR,
    /// as in PostgreSQL.
    StopWhenDecided,
}

/// How the counts of LIMIT and OFFSET are computed
/// ([Dialect::row_count_evaluation]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCountEvaluation {
    /// The LIMIT, then the OFFSET. Each count must be an integer, and NULL
    /// is not one. A negative LIMIT is no limit, as in SQLite.
    MustBeInteger,
    /// The OFFSET, then the LIMIT. The code of the dialect for a count
    /// ([NodeCode::RowCount]) tests each count, and a NULL count is no
    /// LIMIT and no OFFSET, as in PostgreSQL. The typer of the dialect
    /// gives each count the type that the code reads.
    DialectCode,
}

/// Which UPDATE of a child row checks the foreign key of the row when the
/// UPDATE assigns the child key columns, and the new child key is equal to
/// the old one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnchangedChildKeyCheck {
    /// Every such UPDATE checks the key, as SQLite does.
    Always,
    /// Only an UPDATE of a row that the current transaction inserted checks
    /// the key, as PostgreSQL does (RI_FKey_fk_upd_check_required). Turso
    /// does not record which transaction inserted a row, so a check of an
    /// unchanged key that finds no parent row fails with
    /// [crate::LimboError::NotSupported].
    RowsOfThisTransaction,
}

/// How a foreign key compares a value of a child key column with a value of
/// the parent key column that it references (see
/// [crate::dialect::DialectTyper::foreign_key_comparison]). The two values
/// compare with the collation of the parent column.
#[derive(Debug, Clone)]
pub enum ForeignKeyComparison {
    /// The stored values compare as they are. Every key of SQLite compares so.
    StoredValues,
    /// The child value is cast to the type `to`, without type modifiers,
    /// before it compares with a parent value. `to` names the type with its
    /// namespace, so that a type of the user with the same name does not
    /// take its place. Only a dialect that types gives this variant, and the
    /// typer types the cast. A search of child rows casts the value of each
    /// row, so it cannot seek an index of the child key.
    CastChildToType { to: ast::Type },
}

/// What ALTER TABLE DROP COLUMN does with a `FOREIGN KEY (...)` table
/// constraint that names the dropped column. A `REFERENCES` clause in the
/// definition of the column always goes away with the column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropColumnInTableForeignKey {
    /// The statement fails, as in SQLite.
    Refuse,
    /// The constraint goes away with the column, as in PostgreSQL.
    DropConstraint,
}

/// When CREATE TABLE refuses a foreign key that has a different number of
/// columns than the column list after `REFERENCES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForeignKeyColumnCountCheck {
    /// When the foreign key is parsed, before the referenced table is
    /// looked up, as in SQLite.
    WhenParsed,
    /// As [crate::schema::ForeignKeyTargetProblem::ColumnCountMismatch], after the
    /// referenced table, its columns and its unique key are looked up, as in
    /// PostgreSQL.
    AfterTargetLookup,
}

/// A change that `ALTER TABLE` makes to the stored text of a table. The
/// names of tables are the names in the schema table, with the namespace in
/// them.
#[derive(Debug, Clone, Copy)]
pub enum TableChange<'a> {
    /// `statement` adds a column or a constraint to the table of the text,
    /// or drops a column of it. `statement` is the text of the `ALTER TABLE`
    /// statement that the engine got. `names` says whether the engine bound
    /// a name in the syntax tree of the statement: then `statement` does not
    /// say what the table holds.
    Alter {
        statement: &'a str,
        names: StoredNames,
    },
    /// The table `from` gets the name `to`. The text is of that table, or
    /// of a table with a foreign key that names it.
    RenameTable { from: &'a str, to: &'a str },
    /// The column `from` of the table `table` gets the name `to`. The text
    /// is of that table, or of a table with a foreign key that names the
    /// column.
    RenameColumn {
        table: &'a str,
        from: &'a str,
        to: &'a str,
    },
}

/// A call that a statement writes without a schema, and the schema of the
/// function that the typer chose for it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CallSchema {
    /// The name of the function as the statement writes it.
    pub name: String,
    /// The number of arguments that the statement writes.
    pub args: usize,
    /// The name of the schema of the function.
    pub schema: String,
}

/// A change of a row of a table of [`Dialect::schema_state_tables`].
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaStateRow {
    /// The name of the table, as the dialect gave it.
    pub table: &'static str,
    pub rowid: i64,
    /// The values of the columns of the row, in the order of the table. A
    /// column that is the row id has NULL, as in the stored record. None
    /// for a row that the transaction deleted.
    pub values: Option<Vec<Value>>,
}

/// What [`Dialect::rewrite_stored_table_sql`] gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredRewrite {
    /// The text is text of the engine. The engine reads it with
    /// [`Dialect::parse_table_sql_ast`], changes the syntax tree, and writes
    /// it with [`Dialect::format_rewritten_table_sql`].
    ByEngine,
    /// The dialect wrote the text, and the change does not touch it.
    Unchanged,
    /// The dialect wrote the text, and this is the new text.
    Text(String),
}

/// Refuses table SQL stored by the PostgreSQL frontend. The SQL comment that
/// marks it is valid SQLite syntax, so without this check the SQLite parser
/// would accept the PostgreSQL DDL with SQLite column semantics.
pub fn reject_postgres_table_sql(sql: &str) -> Result<()> {
    if sql.starts_with(POSTGRES_TABLE_SQL_PREFIX) {
        return Err(LimboError::Corrupt(format!(
            "malformed database schema: table was created by the postgres frontend: {sql}"
        )));
    }
    Ok(())
}

/// Formats canonical SQLite `CREATE TABLE` text from its AST.
pub fn format_table_sql(tbl_name: &QualifiedName, body: &CreateTableBody) -> Result<String> {
    match body {
        CreateTableBody::ColumnsAndConstraints { .. } => Ok(format!(
            "CREATE TABLE {} {}",
            tbl_name.name.as_ident(),
            body
        )),
        CreateTableBody::AsSelect(_) => {
            crate::bail_parse_error!("CREATE TABLE AS SELECT is not supported")
        }
    }
}

/// Formats the stored SQL of a `CREATE TABLE` that the engine rewrote, with
/// [`Dialect::format_table_sql`] of `dialect`. This is the SQLite behavior of
/// [`Dialect::format_rewritten_table_sql`].
pub fn format_rewritten_table_sql(
    dialect: &(impl Dialect + ?Sized),
    stmt: &Stmt,
) -> Result<String> {
    let Stmt::CreateTable { tbl_name, body, .. } = stmt else {
        return Err(LimboError::InternalError(
            "format_rewritten_table_sql requires CREATE TABLE".to_string(),
        ));
    };
    dialect.format_table_sql(&stmt.to_string(), tbl_name, body)
}

/// Recover persisted SQLite table SQL for schema replay.
///
/// SQLite text without a database qualifier can be replayed unchanged. A
/// qualified name must be removed because the vacuum target only exposes its
/// main schema.
pub fn table_sql_for_replay(dialect: &(impl Dialect + ?Sized), sql: &str) -> Result<String> {
    let stmt = parse_table_sql_ast(dialect, sql)?;
    let Stmt::CreateTable {
        mut tbl_name,
        temporary,
        if_not_exists,
        body,
    } = stmt
    else {
        unreachable!("parse_table_sql_ast returned a non-CREATE TABLE statement");
    };

    if tbl_name.namespace.take().is_none() {
        return Ok(sql.to_string());
    }

    Ok(Stmt::CreateTable {
        tbl_name,
        temporary,
        if_not_exists,
        body,
    }
    .to_string())
}

/// Parse persisted SQLite table SQL into a `CREATE TABLE` statement.
pub fn parse_table_sql_ast(dialect: &(impl Dialect + ?Sized), sql: &str) -> Result<Stmt> {
    match parse_statement(dialect, sql)? {
        Some(Cmd::Stmt(stmt @ Stmt::CreateTable { .. })) => Ok(stmt),
        other => Err(LimboError::Corrupt(format!(
            "persisted table SQL is not CREATE TABLE: {other:?}"
        ))),
    }
}

/// Returns true if `sql` parses as a `CREATE VIRTUAL TABLE` statement.
///
/// Like SQLite (whose `sqlite3InitCallback` feeds schema SQL to the real
/// parser, so a row is a virtual table purely as a byproduct of the
/// `create_vtab` grammar rule), classification is done by parsing rather than
/// by substring or token matching, which would misclassify regular tables
/// whose SQL merely contains the text (e.g. in a DEFAULT literal).
pub fn sql_is_create_virtual_table(dialect: &dyn Dialect, sql: &str) -> bool {
    matches!(
        parse_statement(dialect, sql),
        Ok(Some(ast::Cmd::Stmt(ast::Stmt::CreateVirtualTable(_))))
    )
}

/// Parse the first statement in SQL that core keeps, which is SQLite syntax.
pub fn parse_statement(dialect: &(impl Dialect + ?Sized), sql: &str) -> Result<Option<Cmd>> {
    Ok(dialect.parse_internal(sql)?.0)
}

/// The comment that marks the columns at the given positions as identity
/// columns of the given kinds in stored table SQL, or nothing when there are none.
pub fn identity_table_sql_marker(
    columns: impl IntoIterator<Item = (usize, IdentityKind)>,
) -> String {
    let columns: Vec<String> = columns
        .into_iter()
        .map(|(position, kind)| {
            let kind = match kind {
                IdentityKind::Always => "always",
                IdentityKind::ByDefault => "default",
            };
            format!("{position}:{kind}")
        })
        .collect();
    if columns.is_empty() {
        return String::new();
    }
    format!("{IDENTITY_TABLE_SQL_MARKER} {} */ ", columns.join(" "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_marker_keeps_each_columns_position_and_kind() {
        let marker =
            identity_table_sql_marker([(0, IdentityKind::Always), (2, IdentityKind::ByDefault)]);
        assert_eq!(marker, "/* turso_identity 0:always 2:default */ ");
    }

    #[test]
    fn identity_marker_is_absent_without_identity_columns() {
        assert_eq!(identity_table_sql_marker([]), "");
    }
}
