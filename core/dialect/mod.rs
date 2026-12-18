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
pub mod typer;
mod typing;

pub use crate::functions::builtin::{
    call_builtin_scalar, resolve_builtin_function, SQLITE_VERSION, SQLITE_VERSION_NUMBER,
};
pub use crate::translate::expr::SelfReference;
pub use crate::translate::schema::SqliteCatalog;
pub use crate::vdbe::value::push_hex_upper;
pub use catalog::{
    AccessStatement, AddColumn, AddConstraint, AlterColumn, AutomaticIndex, Catalog, CatalogApply,
    CatalogCmd, CmdContext, CmdOrigin, CreateFunction, CreateIndex, CreateMaterializedView,
    CreateSchema, CreateSequence, CreateTable, CreateTrigger, CreateType, CreateView,
    CreateVirtualTable, Dependent, DependentObject, DropColumn, DropFunction, DropIndex,
    DropSchema, DropSequence, DropTable, DropTrigger, DropType, DropView, EnumLabelChange,
    GrantedPrivilege, NewOwner, OwnerColumn, RelationName, RenameColumn, RenameTable,
    RewrittenTrigger, RewrittenView, TableText, TempTriggerOfRenamedTable,
};
pub use checks::DialectChecks;
pub use code::{
    AggregateCode, AggregateRequest, AggregateState, ArrayCode, CallContext, CallSite,
    ComparisonCode, DialectAggregate, DialectAggregateState, DialectArray, DialectCall,
    DialectOrdering, IoCoercion, NodeCode, ScalarCode, ScalarRequest, SetRows, TableFunctionCode,
};
pub use typer::{
    AssignKind, AssignTarget, BinaryExprSide, CallKind, CallShape, CallTarget, ChosenCall,
    DeclaredType, DialectTyper, DomainCheck, DomainConstraints, ExprPlace, FunctionProperties,
    FunctionVolatility, HashKeys, KeyNeed, KeyOrder, KeySearch, OperatorFamily, ResultListUse,
    SequenceFunction, SqlBody, StatementTyper, Strategy, UnifyPlace,
};
pub use typing::{DialectTyping, FunctionInfo, Untyped, Volatility};

use crate::ast::{self, Cmd, CreateTableBody, Expr, IdentityKind, Privilege, QualifiedName, Stmt};
use crate::{
    function::ScalarFunc,
    namespace::{NamespaceId, NamespaceRef, Qualifiers},
    schema::{BTreeTable, Schema, SchemaBuilder, TypeDef},
    security::{policy::RowPolicy, roles::RoleId},
    vdbe::Register,
    Clock, CollationSeq, Connection, Func, LimboError, OpenOptions, Result, Value,
    WallClockInstant, IO,
};
use std::{cell::Cell, sync::Arc};

/// Prefix the PostgreSQL frontend puts before the `CREATE TABLE` text it
/// stores in `sqlite_schema`.
pub const POSTGRES_TABLE_SQL_PREFIX: &str = "/* turso_frontend:postgres */ ";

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

/// What a dialect finds for a call of an SQL function.
pub enum SqlFunctionLookup {
    /// The call is of no SQL function.
    None,
    Found(SqlFunction),
    /// Several SQL functions take that number of arguments, and the types of
    /// the arguments choose between them. The error refuses a call whose
    /// argument types are not known.
    NeedsArgumentTypes(crate::LimboError),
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
    pub fn new_schema(&self, enable_custom_types: bool) -> Result<Schema> {
        Ok(self
            .schema_builder(enable_custom_types)?
            .ident_rules(self.ident_rules())
            .supports_namespaces(self.supports_namespaces())
            .default_namespaces(self.default_namespaces())
            .foreign_key_order(self.foreign_key_order())
            .foreign_key_comparison_lookup(self.foreign_key_comparison_lookup())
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

    /// Parse the first statement in `sql` into the engine AST.
    ///
    /// Returns the parsed command, if any, and the number of input bytes
    /// consumed. The engine uses the same method for initial preparation and
    /// re-preparation, so dialect-specific SQL remains valid after schema or
    /// connection compilation state changes. Implementations must accept the
    /// canonical SQLite text produced by the engine AST formatter because
    /// engine-generated and AST-only statements use that representation.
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
    /// definition.
    ///
    /// Rows written by internal engine paths (sequence backing tables,
    /// `sqlite_sequence`) are plain SQLite text and carry no frontend
    /// marker, so every implementation must fall back to SQLite parsing
    /// for text it does not recognize as its own.
    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable>;

    /// Decode a storage-backed table's persisted SQL into its `CREATE TABLE`
    /// AST.
    ///
    /// Unlike [`Dialect::parse`], this method receives SQL read from
    /// `sqlite_schema` and must recognize the representation produced by
    /// [`Dialect::format_table_sql`] and
    /// [`Dialect::format_rewritten_table_sql`]. Internal engine tables use
    /// plain SQLite text, so implementations must retain the same SQLite
    /// fallback required by [`Dialect::parse_table_sql`].
    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt>;

    /// Recover SQL that can be prepared to recreate a persisted table.
    ///
    /// Dialects that wrap original frontend DDL in their stored representation
    /// must unwrap it here so replay preserves that DDL. The returned statement
    /// must create the table in the connection's main schema, even when the
    /// persisted statement originally qualified the source database. Unmarked
    /// internal engine tables must retain the SQLite fallback used by the
    /// schema parsing methods.
    fn table_sql_for_replay(&self, sql: &str) -> Result<String>;

    /// Produce the SQL text to store in `sqlite_schema` for a
    /// `CREATE TABLE`.
    ///
    /// `input` is the original statement text as the user wrote it, in the
    /// frontend's dialect; `tbl_name` and `body` are the translated AST.
    /// The SQLite dialect formats canonical SQLite text from the AST; a
    /// frontend dialect typically stores `input` with a marker it can
    /// recognize in [`Dialect::parse_table_sql`].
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
    /// stays as it is. The stored text of a table is made from the result
    /// ([`Dialect::format_table_sql`]), and it is read with the search path
    /// of no session. The stored conditions of a policy are the conditions
    /// of the result, and each statement that applies the policy reads them
    /// with its own search path.
    ///
    /// The engine calls this only with calls for which the typer of the
    /// dialect gave a schema ([`DialectTyper::call_schema_qualifier`]), so a
    /// dialect whose typer gives none does not come here.
    fn table_statement_with_call_schemas(
        &self,
        statement: &str,
        calls: &[CallSchema],
    ) -> Result<String>;

    /// Produce stored SQL after the engine rewrites a `CREATE TABLE` AST.
    ///
    /// Schema rewrites cannot reuse the original frontend text because it no
    /// longer describes the rewritten table. SQLite formats the rewritten AST
    /// with [`format_rewritten_table_sql`]. A dialect that needs syntax beyond
    /// a marker around canonical SQL renders its native table definition from
    /// the rewritten AST.
    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String>;

    /// Starts the schema a database of this dialect has before its objects
    /// are read from the file. [`crate::schema::builtin::schema_builder`] has
    /// the catalog tables that every dialect has. A dialect with catalog
    /// tables of its own adds them to that builder (constructed with
    /// [`crate::VirtualTable::new_internal`], which requires no connection).
    ///
    /// [`Dialect::new_schema`] finishes the schema.
    fn schema_builder(&self, enable_custom_types: bool) -> Result<SchemaBuilder>;

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions;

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

    /// Whether `func` is stable: while one statement runs, every call of
    /// `func` with the same arguments returns the same value, and a call has
    /// no side effects. The value can differ from one statement to the next.
    /// Examples are a function that returns the time at which the statement
    /// started and a function that reads a session setting.
    ///
    /// A function that is not stable is volatile: two calls in one statement
    /// can return different values, as for a random number or a clock that
    /// is read at each call.
    ///
    /// The engine asks only about a function that is not deterministic. It
    /// can compute a stable call once and use the value in several places,
    /// or compute the call several times where one value is expected.
    fn is_stable_function(&self, func: &Func) -> bool;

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
    /// catalog functions (e.g. `pg_get_tabledef`) need to inspect the
    /// schema. Only reached through [`Func::Dialect`],
    /// so a dialect that never resolves to that variant returns a
    /// "no such function" error.
    fn exec_scalar_function(&self, conn: &Connection, name: &str, args: &[Value]) -> Result<Value>;

    /// The SQL function that a call of `name` with `argument_count`
    /// arguments calls. A dialect uses it for functions that users define
    /// with an SQL expression. Consulted for a name that
    /// [`Dialect::resolve_function`] does not resolve, before extension
    /// functions. `argument_types` gives the types of the arguments once
    /// they are bound, and is None before that.
    fn resolve_sql_function(
        &self,
        scope: &FunctionScope<'_>,
        name: &str,
        argument_count: usize,
        argument_types: Option<&dyn Fn() -> Vec<OperandType>>,
    ) -> Result<SqlFunctionLookup>;

    /// Whether this dialect needs the custom-type machinery (ENCODE,
    /// affinity metadata) regardless of the experimental database flag.
    /// A dialect whose type system leans on custom types (e.g. PostgreSQL)
    /// returns true so its databases never open with the machinery off.
    fn requires_custom_types(&self) -> bool;

    /// Whether a column of a virtual table that declares a registered type
    /// holds values of that type, as the columns of PostgreSQL's catalogs do.
    fn virtual_columns_have_declared_types(&self) -> bool;

    /// Whether a comparison of a `timestamp` with a `timestamptz` is allowed.
    ///
    /// FIXME(pg-catalog): HACK. This stands in for pg_operator's comparison
    /// operators of the two types and for pg_cast's implicit cast of timestamp
    /// to timestamptz. It is correct ONLY while both types store the same
    /// number and the session time zone is always UTC. Delete it with the
    /// pg_operator and pg_cast lookup. The SQLite frontend has no such cast,
    /// so the comparison is an error there.
    fn compares_timestamp_with_timestamptz(&self) -> bool;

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

    /// Whether a qualified name such as `x.y`, where no table in scope is
    /// named `x`, is reported as a missing table instead of a missing column.
    ///
    /// SQLite reports "no such column: x.y" (lookupName). PostgreSQL reports
    /// a missing FROM-clause entry for `x`, which is an undefined table.
    fn unknown_qualifier_is_missing_table(&self) -> bool;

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
    /// the column without a name. `first_column_name` gives the name of the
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

    /// How the dialect types expressions. A dialect that implements
    /// [DialectTyping] itself returns `self`.
    fn typing(&self) -> &dyn DialectTyping;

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

    /// How a foreign key compares a value of a child key column with a value
    /// of the parent key column that it references, when the two columns
    /// have different types (see [ForeignKeyComparisonLookup]). The schema
    /// keeps the lookup and calls it when it resolves a foreign key. SQLite
    /// compares the stored values of every key.
    fn foreign_key_comparison_lookup(&self) -> ForeignKeyComparisonLookup;

    /// Which UPDATE checks a child key that it assigns without changing it
    /// (see [UnchangedChildKeyCheck]).
    fn unchanged_child_key_check(&self) -> UnchangedChildKeyCheck;

    /// Whether `INSERT ... ON CONFLICT DO UPDATE` fails when the conflicting
    /// row was already inserted or updated by the same statement.
    ///
    /// PostgreSQL raises an error so that the result does not depend on the
    /// order of the proposed rows. SQLite updates the row again.
    fn upsert_rejects_row_written_by_same_statement(&self) -> bool;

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

    /// FIXME(pg-catalog): This hand-codes prorettype of the pg_proc entries mod(smallint, smallint), mod(integer, integer) and mod(bigint, bigint), which return their argument type. A lookup in a pg_proc table replaces this.
    /// Whether `mod` of two integers returns an integer.
    ///
    /// PostgreSQL returns an integer. SQLite always returns a REAL.
    fn mod_of_integers_is_integer(&self) -> bool;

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

    /// Whether `CREATE INDEX` accepts qualified column names such as `t.a`
    /// in its indexed terms.
    ///
    /// PostgreSQL accepts them. SQLite raises an error.
    fn allows_qualified_columns_in_index_terms(&self) -> bool;

    /// FIXME(pg-catalog): This hand-codes the absence of pg_cast entries from date and json to numbers, booleans and bytea. It decides a CAST only when `apply_cast` gives `CastDecision::EngineRules`, which the PostgreSQL frontend gives for the types of its `ENGINE_RULE_TYPES`. It also decides what such a column stores, which no cast table covers. Rows for these types in the frontend's cast table replace the CAST half.
    /// Whether a CAST from a custom type that reads text and has an ENCODE
    /// (such as date, timestamp or json) is refused when its target does
    /// not read text.
    ///
    /// PostgreSQL has no cast from these types to numbers, booleans or bytea:
    /// `date '2020-01-01'::int` fails. SQLite reads the text as a number, so
    /// it gives 2020, which is a wrong answer. A number stored into or cast
    /// to one of these types is read as its text, so `20200101::date` gives
    /// 2020-01-01 where PostgreSQL refuses it: tursopg binds a parameter sent
    /// without a type as a number when its text is one, and refusing numbers
    /// would refuse such parameters too.
    fn text_input_types_refuse_other_kinds(&self) -> bool;

    /// Whether constraint errors report the values that broke the constraint.
    ///
    /// PostgreSQL shows them in the error DETAIL, so custom type and array
    /// values are written with their OUTPUT before the error is raised.
    /// SQLite's messages name only the columns, so no OUTPUT runs.
    fn constraint_errors_show_values(&self) -> bool;

    /// Whether INSERT generates a rowid for an `INTEGER PRIMARY KEY` that is
    /// NULL or not given.
    ///
    /// SQLite does. PostgreSQL gives a key that is not given the column
    /// DEFAULT, and rejects a NULL key.
    fn generates_integer_primary_keys(&self) -> bool;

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

    /// The name of the function that runs `a @> b` when neither operand is
    /// an array, or None when the array function runs it too.
    ///
    /// PostgreSQL's `@>` also compares jsonb values: the frontend gives a
    /// function that it registers. SQLite has no `@>`, and Turso's `@>`
    /// compares arrays.
    ///
    /// FIXME(pg-catalog): This hand-codes the pg_operator entry `jsonb @> jsonb`, whose function is jsonb_contains, beside the entry `anyarray @> anyarray`, whose function is arraycontains. A lookup in pg_operator by the types of the operands replaces this.
    fn json_contains_function(&self) -> Option<&'static str>;

    /// The type of the expression `expr`. The answer is final: the dialect
    /// has no type to fall back on, and types the sub-expressions of `expr`
    /// itself through `typer`. `expr` has no parentheses, unary plus or
    /// COLLATE around it.
    fn type_of(&self, expr: &ast::Expr, typer: &ExprTyper<'_, '_>) -> ExprType;

    /// Chooses the operator `op` for operands of the given types: one type
    /// for a prefix operator, two for the others. `op` is an arithmetic, bit
    /// or comparison operator, `||`, `~~` (LIKE), `@>` or `&&`. An error refuses the
    /// operator. `operands` gives
    /// the types, and is only called by a dialect that needs them.
    fn choose_operator(
        &self,
        op: &str,
        operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<OperatorChoice>;

    /// The type that the inputs of a construct that gives one value or one
    /// column from several, have in common, which each input is cast to.
    /// `construct` is the name of the construct as a dialect words it in an
    /// error: `CASE`, `COALESCE`, `GREATEST`, `LEAST`, `UNION`, `INTERSECT` or
    /// `EXCEPT`. `inputs` gives the types of the inputs, and is only called by
    /// a dialect that needs them. The inputs are in the order of the construct,
    /// but for a CASE, whose ELSE result comes first and then the THEN results,
    /// as PostgreSQL lists them. A NULL input has no type. An error refuses
    /// the inputs, as PostgreSQL does when they have no type in common. `None`
    /// leaves the type to the engine.
    fn choose_common_type(
        &self,
        construct: &str,
        inputs: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<ast::Type>>;

    /// Whether core compares the types of the two sides of each comparison in
    /// a CHECK constraint of a STRICT table when it creates the table, and
    /// refuses a mismatch such as a text column against an integer. A dialect
    /// that resolves each operator from the types of its operands
    /// ([Dialect::choose_operator]) answers false: its own rules refuse the
    /// operators that have no row, and cast the operands that have one.
    fn core_checks_check_constraint_types(&self) -> bool;

    /// Chooses how the call of function `name` runs, from the types of its
    /// arguments, and then of the sort terms of its WITHIN GROUP. `windowed`
    /// is true for a call with an OVER clause. `args` gives the types, and is
    /// only called by a dialect that needs them. An error refuses the call. A
    /// function that the dialect does not choose runs as the engine runs it,
    /// whatever the arguments are.
    fn choose_function(
        &self,
        name: &str,
        windowed: bool,
        args: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<FunctionChoice>;

    /// Whether the dialect chooses the calls of a function of this name
    /// ([Dialect::choose_function]), although the engine has none. A call of
    /// the name is not refused as an unknown function, for any number of
    /// arguments: the choice refuses a call that no function takes, or gives
    /// the function that runs it.
    fn chooses_function_named(&self, name: &str) -> bool;

    /// Chooses the `=` of `x IN (a, b, ...)` for the values that read no
    /// column, when the dialect picks one type for `x` and all of them at
    /// once. `operands` gives the types of `x` and then of each value, and is
    /// only called by a dialect that needs them. `None` compares each value
    /// with `x` alone through [Dialect::choose_operator], as SQLite does, and
    /// so is a value that reads a column.
    fn choose_list_operator(
        &self,
        op: &str,
        operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<OperatorChoice>>;

    /// The error for an operator that no function runs for operands of these
    /// types, such as `date * 2`. `operand_types` has one name for a prefix
    /// operator and two for the others.
    fn undefined_operator_error(&self, op: &str, operand_types: &[String]) -> LimboError;

    /// What ALTER TABLE DROP COLUMN does with a `FOREIGN KEY (...)` table
    /// constraint that names the dropped column.
    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey;

    /// Decides a cast of `operand` to the type `target`, as written. `source`
    /// gives the type of the operand, and is only called by a dialect that
    /// needs it.
    fn apply_cast(
        &self,
        operand: &ast::Expr,
        source: &dyn Fn() -> CastSource,
        target: &TypeRef,
        context: CastContext,
    ) -> Result<CastDecision>;

    /// Whether a statement converts the new values of a row to the types of
    /// their columns before it checks NOT NULL.
    ///
    /// PostgreSQL does, so a value that its conversion turns into NULL fails
    /// the check. SQLite checks NOT NULL first, unless the table is STRICT
    /// and has generated columns.
    fn converts_values_before_not_null(&self) -> bool;

    /// The function that stands for an assignment to NEW: the command
    /// `SELECT f('column', value)` of a BEFORE trigger sets the column of NEW
    /// to the value, where `f` is this function. None when the dialect has no
    /// such function, as SQLite has none.
    ///
    /// Only tests use this, until tursopg runs the PL/pgSQL trigger functions
    /// that assign to NEW.
    fn trigger_assign_function(&self) -> Option<&'static str>;

    /// When CREATE TABLE refuses a foreign key that has a different number
    /// of columns than the column list after `REFERENCES`.
    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck;
}

/// The message of the default [Dialect::undefined_operator_error].
pub fn undefined_operator_message(op: &str, operand_types: &[String]) -> String {
    match operand_types {
        [operand] => format!("operator does not exist: {op} {operand}"),
        [left, right] => format!("operator does not exist: {left} {op} {right}"),
        _ => unreachable!("an operator has one or two operands"),
    }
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
    /// The LIMIT of the query is the constant 0, or is not a constant.
    pub limit_not_positive_constant: bool,
}

/// What a dialect decided for an operator.
#[derive(Debug, Clone)]
pub enum OperatorChoice {
    /// The engine's own rules run the operator. SQLite always gives this.
    LeftToTheEngine,
    /// The dialect's operator runs. The engine reads each operand that is a
    /// string literal as the type the operator takes.
    Chosen(ChosenOperator),
}

/// The operator a dialect chose: which operator it is, the type it takes for
/// each operand, and the function that runs it.
///
/// FIXME(registered-types): The engine reads `id` for nothing yet. It can read a string literal as a type but cannot cast any other operand, so a dialect names a function only when the operands already have the types the function takes. Once every type is registered, the operand casts come from the operator that `id` names too.
#[derive(Debug, Clone)]
pub struct ChosenOperator {
    /// The dialect's own identifier of the operator: the oid of its pg_operator row for PostgreSQL.
    pub id: i64,
    pub operands: Vec<ast::Type>,
    /// Which operands are cast to their type in `operands` when they are not
    /// string literals. Empty when only string literals are cast.
    pub cast_operands: Vec<bool>,
    /// `None` when the engine's own rules run the operator.
    pub function: Option<OperatorFunction>,
}

/// The function that runs an operator: it takes the operands in order.
#[derive(Debug, Clone)]
pub struct OperatorFunction {
    pub name: String,
    /// The type of the value the function returns.
    pub result: ast::Type,
}

pub use crate::translate::alter::literal_default_value;
pub use crate::translate::expr::expr_type::{
    array_valued_type, cast_type, column_type_refs, field_type, first_and_third_arguments,
    iif_values, is_domain, same_type_def, without_domain, BuiltinType, ExprType, ExprTyper,
};

/// What a dialect decided for the call of a function.
#[derive(Debug, Clone)]
pub enum FunctionChoice {
    /// The engine's own rules run the call. SQLite always gives this.
    ///
    /// FIXME(pg-proc-only): The PostgreSQL frontend must not give this. It runs
    /// a SQLite function on the stored form of the arguments. Every call of the
    /// PostgreSQL frontend is resolved through pg_proc and runs the function of
    /// the `prosrc` of its row. It is to be removed from that frontend.
    LeftToTheEngine,
    /// The call runs with the changes of the choice.
    Chosen(ChosenFunction),
}

/// How a dialect changes the call of a function: the function that runs, and
/// the type each argument is cast to before the call.
#[derive(Debug, Clone)]
pub struct ChosenFunction {
    /// The function that runs in place of the one that was written, with the
    /// same arguments. `None` keeps the function.
    pub function: Option<String>,
    /// For each argument in order, the type it is cast to, or `None` to leave
    /// it. Arguments after the last entry are left.
    pub cast_args: Vec<Option<ast::Type>>,
    /// The type the call is cast to, which gives the result the type of the
    /// function that runs. The engine does not ask the dialect about the
    /// call that it has cast.
    pub cast_result: Option<ast::Type>,
}

/// What is known about the type of an operand.
#[derive(Debug, Clone)]
pub enum OperandType {
    /// A string literal, with its text. Its type comes from where it is used.
    StringLiteral(String),
    /// A parameter. Its type comes from where it is used.
    Untyped,
    /// A type registered in the schema, such as `smallint`, `date` or `uuid`.
    /// The name is exactly the type of the value.
    Registered(ast::Type),
    /// An enum type registered in the schema. A domain over an enum is the enum.
    Enum(ast::Type),
    /// FIXME(registered-types): The engine's own storage type of a value that has no registered type. One engine type stands for several types that the dialect tells apart: see [EngineType]. Once those types are registered, they are `Registered`, and this variant and the workarounds in `postgres/frontend/operators.rs` go away.
    Engine {
        ty: EngineType,
        array_dimensions: u32,
    },
    /// A record, such as the row of a table.
    Record,
    /// The literal NULL. Its type comes from where it is used.
    Null,
    /// FIXME(registered-types): Every value has a registered type, so this variant goes away.
    /// A value that nothing declares a type for: a subquery, or a value
    /// read from a column of a table that is not STRICT.
    Unnamed,
}

/// The types that the engine stores without registering them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineType {
    /// An integer column, an integer expression or a boolean when the schema
    /// registers no type for conditions. A dialect with a 32-bit and a 64-bit
    /// integer cannot tell them apart: `count(*)` is the same type as an
    /// integer column.
    Integer,
    /// A real number. A dialect with a single and a double precision cannot
    /// tell them apart.
    Real,
    /// A decimal number written in the statement, such as `0.5`.
    Decimal,
    /// A number that may be an integer or a real.
    Number,
    /// Text. It is also the type of a value that a cast to a registered type
    /// such as uuid or json gives.
    Text,
    Blob,
}

impl EngineType {
    /// The SQL name that a CAST to this type uses.
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::Integer => "INTEGER",
            Self::Real => "REAL",
            Self::Decimal | Self::Number => "NUMERIC",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
        }
    }
}

/// Where a cast is written, from the narrowest to the widest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CastContext {
    Implicit,
    Assignment,
    Explicit,
}

/// What is known about the type of a cast operand.
#[derive(Debug, Clone)]
pub enum CastSource {
    /// A string literal or a parameter. Its type comes from where it is used.
    Untyped,
    /// A value of a known type, and the type the dialect assigns to it when
    /// the dialect typed the expression of the value.
    Typed(TypeRef, Option<ast::DialectType>),
    /// A value that nothing declares a type for, such as NULL.
    Unnamed,
}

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
    /// A type of the schema's type registry. Every name and alias of the type
    /// gives this one definition.
    Registered(Arc<TypeDef>),
    /// A type that is not registered, by the name it is written with, such
    /// as `INTEGER`. The same name can stand for different types in a column,
    /// in a CAST and as the type of an expression.
    Name(String),
}

impl TypeRef {
    /// The name of the type: the one it is registered with, or the one it is
    /// written with.
    pub fn name(&self) -> &str {
        match &self.identity {
            TypeIdentity::Registered(type_def) => type_def.stored_name(),
            TypeIdentity::Name(name) => name,
        }
    }

    /// The enum type that this type names. None for any other type, and for
    /// an array of an enum.
    pub fn enum_type(&self) -> Option<&TypeDef> {
        match &self.identity {
            TypeIdentity::Registered(type_def)
                if self.array_dimensions == 0
                    && !type_def.is_builtin
                    && type_def.enum_values().is_some() =>
            {
                Some(type_def)
            }
            _ => None,
        }
    }
}

/// What `Dialect::apply_cast` decides about a cast.
#[derive(Debug, Clone)]
pub enum CastDecision {
    /// The dialect decided the cast. The engine casts this operand, which
    /// may be the operand of the cast wrapped in a conversion, to the target.
    /// The engine makes no check of the source type, but a target of a
    /// custom type still runs its ENCODE.
    Applied(ast::Expr),
    /// The dialect leaves the cast to the rules of the engine.
    EngineRules,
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

/// Where a clause can name the aliases of the result columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultAliases {
    /// Nowhere.
    None,
    /// Only as a term that is only a name, with a COLLATE counted as a part
    /// of the term. A subquery in the clause cannot name them. In ORDER BY it
    /// is an error when result columns with different expressions have the
    /// name. This is PostgreSQL's findTargetlistEntrySQL92 (parse_clause.c).
    WholeTerm,
    /// Anywhere in the clause, the subqueries in it included. In ORDER BY,
    /// SQLite ignores a COLLATE around a name (resolveOrderGroupBy), and the
    /// first result column with the name is used.
    AnyName,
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

/// Decides how a foreign key compares a value of a child key column with a
/// value of the parent key column that it references, from the types of the
/// two columns. The schema calls it when it resolves a foreign key, for two
/// columns of STRICT tables whose declared types differ.
pub type ForeignKeyComparisonLookup =
    fn(child: &KeyColumnTypes, parent: &KeyColumnTypes) -> ForeignKeyComparison;

/// The types of a key column of a foreign key (see [column_type_refs]).
#[derive(Debug)]
pub struct KeyColumnTypes {
    /// The declared type, which can be a domain.
    pub declared: TypeRef,
    /// The type of the values: the declared type without its domains.
    pub without_domains: TypeRef,
}

/// How a foreign key compares a value of a child key column with a value of
/// the parent key column that it references (see
/// [ForeignKeyComparisonLookup]). The two values compare with the collation
/// of the parent column, unless the variant says otherwise.
#[derive(Debug, Clone)]
pub enum ForeignKeyComparison {
    /// The stored values compare as they are. Every key of SQLite compares so.
    StoredValues,
    /// The two types store equal values differently. A search converts the
    /// key value to the stored form of the column whose rows it searches,
    /// so it can seek an index of that column. A search of child rows
    /// compares with the collation of the child column.
    Converted(ForeignKeyConversion),
    /// The child value is cast to the type named `to`, without type
    /// modifiers, before it compares with a parent value. A search of child
    /// rows casts the value of each row, so it cannot seek an index of the
    /// child key.
    CastChild { to: &'static str },
    /// The child value is cast to the type `to`, without type modifiers,
    /// before it compares with a parent value. Only a dialect that types
    /// gives this variant (see
    /// [crate::dialect::DialectTyper::foreign_key_comparison]), and the
    /// typer types the cast. A search of child rows casts the value of each
    /// row, so it cannot seek an index of the child key.
    CastChildToType { to: ast::Type },
}

/// The scalar functions that convert a key value of a foreign key between the
/// stored forms of the types of its child and parent key columns (see
/// [ForeignKeyComparison::Converted]). Each function takes one stored value of
/// one type and gives the stored value of the other type that is equal to it,
/// or NULL when no value of the other type is equal to it. NULL gives NULL,
/// because NULL is equal to no value. A function fails when its argument is
/// not a stored value of its type. A dialect gives the functions themselves,
/// so SQL cannot call them by name.
///
/// Both types must read their stored values unchanged (see
/// [crate::schema::ResolvedType::reads_stored_values_unchanged]), because an
/// ON DELETE or ON UPDATE action gets the stored key values as parameters of
/// these types. An action fails with an error when a type of one of its
/// parameters does not.
#[derive(Debug, Clone)]
pub struct ForeignKeyConversion {
    /// From the type of the child key column to that of the parent key column.
    pub to_parent: crate::function::Func,
    /// From the type of the parent key column to that of the child key column.
    pub to_child: crate::function::Func,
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

/// Splits the identity comment off the start of `sql`, returning the column
/// positions and kinds it lists and the rest of the text.
pub fn split_identity_table_sql_marker(
    sql: &str,
) -> crate::Result<(Vec<(usize, IdentityKind)>, &str)> {
    let Some(marked) = sql.strip_prefix(IDENTITY_TABLE_SQL_MARKER) else {
        return Ok((Vec::new(), sql));
    };
    let corrupt =
        || crate::LimboError::Corrupt(format!("malformed identity marker in table SQL: {sql}"));
    let (list, rest) = marked.split_once(" */ ").ok_or_else(corrupt)?;
    let columns = list
        .split_whitespace()
        .map(|entry| {
            let (position, kind) = entry.split_once(':').ok_or_else(corrupt)?;
            let kind = match kind {
                "always" => IdentityKind::Always,
                "default" => IdentityKind::ByDefault,
                _ => return Err(corrupt()),
            };
            Ok((position.parse::<usize>().map_err(|_| corrupt())?, kind))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    if columns.is_empty() {
        return Err(corrupt());
    }
    Ok((columns, rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_marker_keeps_each_columns_position_and_kind() {
        let marker =
            identity_table_sql_marker([(0, IdentityKind::Always), (2, IdentityKind::ByDefault)]);
        assert_eq!(marker, "/* turso_identity 0:always 2:default */ ");

        let sql = format!("{marker}CREATE TABLE t (a, b, c)");
        let (columns, rest) = split_identity_table_sql_marker(&sql).unwrap();
        assert_eq!(
            columns,
            [(0, IdentityKind::Always), (2, IdentityKind::ByDefault)]
        );
        assert_eq!(rest, "CREATE TABLE t (a, b, c)");
    }

    #[test]
    fn identity_marker_is_absent_without_identity_columns() {
        assert_eq!(identity_table_sql_marker([]), "");
        let (columns, rest) = split_identity_table_sql_marker("CREATE TABLE t (a)").unwrap();
        assert!(columns.is_empty());
        assert_eq!(rest, "CREATE TABLE t (a)");
    }

    #[test]
    fn malformed_identity_marker_is_corruption() {
        for sql in [
            "/* turso_identity */ CREATE TABLE t (a)",
            "/* turso_identity 0 */ CREATE TABLE t (a)",
            "/* turso_identity 0:sometimes */ CREATE TABLE t (a)",
            "/* turso_identity x:always */ CREATE TABLE t (a)",
            "/* turso_identity 0:always CREATE TABLE t (a)",
        ] {
            assert!(split_identity_table_sql_marker(sql).is_err(), "{sql}");
        }
    }
}
