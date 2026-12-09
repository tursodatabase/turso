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
//! A dialect can store the definitions of tables, views and indexes in
//! `sqlite_schema` in its own syntax: core writes them with
//! [`Dialect::format_table_sql`], [`Dialect::format_view_sql`] and
//! [`Dialect::format_index_sql`], and reads them with the matching parse
//! methods. The other SQL text that core keeps, such as the definitions of
//! triggers and the text that the engine writes when it rewrites a
//! definition, is SQLite syntax in every database. Core parses it with
//! [`Dialect::parse_internal`] of the database's dialect.

#[cfg(test)]
pub(crate) mod cannot_parse;
pub mod catalog;
mod checks;
mod typing;

pub use crate::functions::builtin::{
    call_builtin_scalar, resolve_builtin_function, SQLITE_VERSION, SQLITE_VERSION_NUMBER,
};
pub use crate::translate::schema::SqliteCatalog;
pub use catalog::{
    AccessStatement, AddColumn, AddConstraint, AlterColumn, AutomaticIndex, Catalog, CatalogApply,
    CatalogCmd, CmdContext, CmdOrigin, CreateIndex, CreateMaterializedView, CreateSchema,
    CreateSequence, CreateTable, CreateTrigger, CreateType, CreateView, CreateVirtualTable,
    Dependent, DependentObject, DropColumn, DropIndex, DropSchema, DropSequence, DropTable,
    DropTrigger, DropType, DropView, EnumLabelChange, NewOwner, OwnerColumn, RelationName,
    RenameColumn, RenameTable, RewrittenTrigger, RewrittenView, TableText,
    TempTriggerOfRenamedTable,
};
pub use checks::DialectChecks;
pub use typing::{DialectTyping, FunctionInfo, Untyped, Volatility};

use crate::ast::{self, Cmd, CreateTableBody, IdentityKind, Privilege, QualifiedName, Stmt};
use crate::{
    function::ScalarFunc,
    namespace::NamespaceId,
    schema::{BTreeTable, Schema, SchemaBuilder, TypeDef},
    security::{policy::RowPolicy, roles::RoleId},
    vdbe::Register,
    Clock, CollationSeq, Connection, Func, LimboError, OpenOptions, Result, Value,
    WallClockInstant, IO,
};
use std::{cell::Cell, ops::Range, sync::Arc};

/// Prefix the PostgreSQL frontend puts before the `CREATE TABLE`,
/// `CREATE VIEW` and `CREATE INDEX` text it stores in `sqlite_schema`.
pub const POSTGRES_SCHEMA_SQL_PREFIX: &str = "/* turso_frontend:postgres */ ";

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
pub trait Dialect: Send + Sync + 'static {
    /// Stable identifier for this dialect (e.g. "sqlite", "postgres").
    ///
    /// A database file must always be opened with the same dialect it was
    /// created with; the process-wide database registry uses this name to
    /// reject an open whose dialect differs from the already-open instance.
    fn name(&self) -> &'static str;

    fn format_error(&self, error: LimboError) -> LimboError {
        error.into_sqlite_error()
    }

    /// Parse the first statement in `sql` into the engine AST.
    ///
    /// Returns the parsed command, if any, and the number of input bytes
    /// consumed. The engine uses the same method for initial preparation and
    /// re-preparation, so dialect-specific SQL remains valid after schema or
    /// connection compilation state changes. Implementations must accept the
    /// canonical SQLite text produced by the engine AST formatter because
    /// engine-generated and AST-only statements use that representation.
    fn parse(&self, sql: &str) -> Result<(Option<Cmd>, usize)>;

    /// Parse the first statement in SQL that core keeps in SQLite syntax:
    /// the stored definitions of triggers and virtual tables, the
    /// definitions of tables, indexes and views that are SQLite text, the
    /// statements that `ALTER TABLE` generates, the built-in `CREATE TYPE`
    /// text, the patterns of index methods, and the schema writes of the
    /// engine. The text is SQLite syntax in every dialect.
    ///
    /// Returns the parsed command, if any, and the number of input bytes
    /// consumed.
    fn parse_internal(&self, sql: &str) -> Result<(Option<Cmd>, usize)>;

    /// Parse the column definition that core keeps for `ALTER TABLE`, such
    /// as `b INTEGER DEFAULT 0`. The text is SQLite syntax in every dialect.
    fn parse_internal_column_definition(&self, sql: &str) -> Result<ast::ColumnDefinition>;

    /// The byte ranges of the parameter markers in a statement that
    /// [`Dialect::parse`] accepted, in the order they appear. Markers inside
    /// string literals, quoted identifiers and comments are not parameters.
    fn parameter_marker_ranges(&self, sql: &str) -> Result<Vec<Range<usize>>>;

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
    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
        reject_postgres_schema_sql(sql)?;
        BTreeTable::from_stored_sql(self, sql, root_page, false)
    }

    /// Decode a storage-backed table's persisted SQL into its `CREATE TABLE`
    /// AST.
    ///
    /// Unlike [`Dialect::parse`], this method receives SQL read from
    /// `sqlite_schema` and must recognize the representation produced by
    /// [`Dialect::format_table_sql`] and
    /// [`Dialect::format_rewritten_table_sql`]. Internal engine tables use
    /// plain SQLite text, so implementations must retain the same SQLite
    /// fallback required by [`Dialect::parse_table_sql`].
    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        reject_postgres_schema_sql(sql)?;
        parse_table_sql_ast(self, sql)
    }

    /// Recover SQL that can be prepared to recreate a persisted table.
    ///
    /// Dialects that wrap original frontend DDL in their stored representation
    /// must unwrap it here so replay preserves that DDL. The returned statement
    /// must create the table in the connection's main schema, even when the
    /// persisted statement originally qualified the source database. Unmarked
    /// internal engine tables must retain the SQLite fallback used by the
    /// schema parsing methods.
    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        reject_postgres_schema_sql(sql)?;
        table_sql_for_replay(self, sql)
    }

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
        _input: &str,
        tbl_name: &QualifiedName,
        body: &CreateTableBody,
    ) -> Result<String> {
        format_table_sql(tbl_name, body)
    }

    /// Produce stored SQL after the engine rewrites a `CREATE TABLE` AST.
    ///
    /// Schema rewrites cannot reuse the original frontend text because it no
    /// longer describes the rewritten table. Dialects that need syntax beyond
    /// a marker around canonical SQL can override this to render their native
    /// table definition from the rewritten AST.
    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String> {
        let Stmt::CreateTable { tbl_name, body, .. } = stmt else {
            return Err(LimboError::InternalError(
                "format_rewritten_table_sql requires CREATE TABLE".to_string(),
            ));
        };
        self.format_table_sql(&stmt.to_string(), tbl_name, body)
    }

    /// Produce the SQL text to store in `sqlite_schema` for a `CREATE VIEW`
    /// or `CREATE MATERIALIZED VIEW`.
    ///
    /// `input` is the statement as the user wrote it, in the frontend's
    /// dialect. `stmt` is the translated statement, with the name of the view
    /// as `sqlite_schema` stores it. [`Dialect::parse_view_sql`] must read the
    /// text back into the same statement.
    fn format_view_sql(&self, input: &str, stmt: &Stmt) -> Result<String>;

    /// Parse a `sqlite_schema` `type='view'` row's SQL into its `CREATE VIEW`
    /// or `CREATE MATERIALIZED VIEW` statement.
    ///
    /// The text is what [`Dialect::format_view_sql`] produced, or SQLite text
    /// that the engine wrote when it rewrote the view, as `ALTER TABLE ...
    /// RENAME` does. Every implementation must read SQLite text that it does
    /// not recognize as its own.
    fn parse_view_sql(&self, sql: &str) -> Result<Stmt>;

    /// Produce the SQL text to store in `sqlite_schema` for a `CREATE INDEX`.
    ///
    /// `input` is the statement as the user wrote it, in the frontend's
    /// dialect. `stmt` is the translated statement, with the names of the
    /// index and of its table as `sqlite_schema` stores them.
    /// [`Dialect::parse_index_sql`] must read the text back into the same
    /// statement.
    fn format_index_sql(&self, input: &str, stmt: &Stmt) -> Result<String>;

    /// Parse a `sqlite_schema` `type='index'` row's SQL into its
    /// `CREATE INDEX` statement.
    ///
    /// The text is what [`Dialect::format_index_sql`] produced, or SQLite
    /// text that the engine wrote, for an index that it rewrote or for an
    /// index of its own. Every implementation must read SQLite text that it
    /// does not recognize as its own.
    fn parse_index_sql(&self, sql: &str) -> Result<Stmt>;

    /// The text that `ALTER TABLE` stores in the `sql` column of the row of
    /// a table when it adds a column or a constraint to the table, or drops
    /// a column. The engine calls this while it runs the statement, on the
    /// row that the statement changes.
    ///
    /// `stored_sql` is the text that the row has before the change.
    /// `statement` is the `ALTER TABLE` statement as the user wrote it, in
    /// the frontend's dialect. `rebuilt_sql` is the SQLite text of the
    /// changed table, which the engine renders from its schema. A dialect
    /// that stores its own text for a table changes `stored_sql` as the
    /// statement changes the table.
    fn altered_table_sql(
        &self,
        stored_sql: &str,
        statement: &str,
        rebuilt_sql: &str,
    ) -> Result<String>;

    /// Starts the schema a database of this dialect has before its objects
    /// are read from the file. The default has the catalog tables that
    /// every dialect has. A dialect with catalog tables
    /// of its own adds them to the default (constructed with
    /// [`crate::VirtualTable::new_internal`], which requires no connection).
    ///
    /// [`Dialect::new_schema`] finishes the schema.
    fn schema_builder(&self, enable_custom_types: bool) -> Result<SchemaBuilder> {
        crate::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        options
    }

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
    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        resolve_builtin_function(name, arg_count)
    }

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

    /// Run built-in scalar function `func` on the registers that hold its
    /// arguments.
    ///
    /// The default runs the shared implementation in
    /// [`call_builtin_scalar`]; a dialect overrides it for the
    /// functions whose behavior differs and delegates the rest.
    fn call_scalar(
        &self,
        context: &ScalarFuncContext<'_>,
        func: &ScalarFunc,
        args: &[Register],
    ) -> Result<Value> {
        call_builtin_scalar(context, func, args)
    }

    /// Execute a dialect scalar function at runtime.
    ///
    /// Receives the connection — unlike extension functions — because
    /// catalog functions (e.g. `pg_get_tabledef`) need to inspect the
    /// schema. Only reached through [`Func::Dialect`],
    /// so a dialect that never resolves to that variant can keep the
    /// default "no such function" error.
    fn exec_scalar_function(
        &self,
        _conn: &Connection,
        name: &str,
        _args: &[Value],
    ) -> Result<Value> {
        Err(LimboError::ParseError(format!("no such function: {name}")))
    }

    /// Whether this dialect needs the custom-type machinery (ENCODE,
    /// affinity metadata) regardless of the experimental database flag.
    /// A dialect whose type system leans on custom types (e.g. PostgreSQL)
    /// returns true so its databases never open with the machinery off.
    fn requires_custom_types(&self) -> bool {
        false
    }

    /// Whether a column of a virtual table that declares a registered type
    /// holds values of that type, as the columns of PostgreSQL's catalogs do.
    fn virtual_columns_have_declared_types(&self) -> bool {
        false
    }

    /// Whether a comparison of a `timestamp` with a `timestamptz` is allowed.
    ///
    /// FIXME(pg-catalog): HACK. This stands in for pg_operator's comparison
    /// operators of the two types and for pg_cast's implicit cast of timestamp
    /// to timestamptz. It is correct ONLY while both types store the same
    /// number and the session time zone is always UTC. Delete it with the
    /// pg_operator and pg_cast lookup. The SQLite frontend has no such cast,
    /// so the comparison is an error there.
    fn compares_timestamp_with_timestamptz(&self) -> bool {
        false
    }

    /// Whether `t.c` reads only the nearest query that has a table named `t`.
    ///
    /// SQLite keeps searching outer queries when that table has no column
    /// `c`. PostgreSQL stops there and reports that the column does not
    /// exist.
    fn qualified_column_uses_nearest_table_only(&self) -> bool {
        false
    }

    /// Whether the arguments of a table function can only name columns of the
    /// tables listed before it in FROM.
    ///
    /// SQLite looks in every table of the query, so `json_each(value)` reads
    /// `json_each.value` and `json_each(t.x), t` is accepted. PostgreSQL only
    /// lets a function in FROM read the tables to its left.
    fn table_function_arguments_read_only_earlier_tables(&self) -> bool {
        false
    }

    /// Whether the ON, USING or NATURAL condition of a join can only name the
    /// tables listed since the last comma in FROM.
    ///
    /// In SQLite a comma is one more join operator, so the condition of
    /// `a, b JOIN c ON ...` sees `a`. In PostgreSQL JOIN binds tighter than a
    /// comma: the condition only sees `b` and `c`.
    fn join_condition_reads_only_tables_since_comma(&self) -> bool {
        false
    }

    /// Whether a qualified name such as `x.y`, where no table in scope is
    /// named `x`, is reported as a missing table instead of a missing column.
    ///
    /// SQLite reports "no such column: x.y" (lookupName). PostgreSQL reports
    /// a missing FROM-clause entry for `x`, which is an undefined table.
    fn unknown_qualifier_is_missing_table(&self) -> bool {
        false
    }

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
    fn returning_uses_table_name(&self) -> bool {
        true
    }

    /// The rules that say when two names are the same name.
    fn ident_rules(&self) -> &'static dyn crate::schema::ident::IdentRules;

    /// Whether an expression stored in the schema is bound when it is
    /// created. A sequence named without a schema is bound to the schema it
    /// is found in, and a call in a column DEFAULT is chosen and checked.
    ///
    /// SQLite stores such an expression as written and resolves it when a
    /// statement uses it, so a database can hold a DEFAULT that names no
    /// function and must still open.
    fn binds_names_at_create(&self) -> bool {
        false
    }

    /// The name that a message gives the relation `name` of `namespace`.
    fn relation_name_in_messages(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> String {
        let _ = (connection, schema, namespace);
        name.to_string()
    }

    /// The objects that depend on the table or view `name` of `namespace`,
    /// directly or through other objects, which DROP without CASCADE refuses
    /// to leave without it. Each object comes before the objects that it
    /// depends on, so they can be dropped in this order.
    ///
    /// SQLite records no dependencies: it drops the relation, and a view
    /// that reads it fails when it is read.
    fn relation_dependents(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> Vec<Dependent> {
        let _ = (schema, namespace, name);
        Vec::new()
    }

    /// Whether a database of this dialect supports namespaces: the objects of
    /// a namespace are kept in the schema rows of the main database
    /// under names that encode the namespace's id, which the loader decodes
    /// and which no user object may be named.
    ///
    /// PostgreSQL stores its schemas this way. SQLite has no namespaces, so
    /// a name that looks like a mangled name is an ordinary name.
    fn supports_namespaces(&self) -> bool {
        false
    }

    /// Whether a relation name is unique within its schema across kinds, so
    /// that a table and a sequence cannot share one. PostgreSQL's are.
    /// SQLite lets a sequence take a table's name, and keeps its own rules
    /// for tables, views and indexes.
    fn relation_names_unique_across_kinds(&self) -> bool {
        false
    }

    /// Where the dialect stores the objects of a database. The default
    /// stores them as rows of `sqlite_schema`.
    fn catalog(&self) -> &dyn Catalog {
        &SqliteCatalog
    }

    /// The decisions of the dialect to accept or refuse a statement. A
    /// dialect that implements [DialectChecks] itself returns `self`.
    fn checks(&self) -> &dyn DialectChecks;

    /// How the dialect types expressions. A dialect that implements
    /// [DialectTyping] itself returns `self`.
    fn typing(&self) -> &dyn DialectTyping;

    /// The id of the role named `name`, case-sensitively, when the dialect
    /// stores roles. A dialect without roles has none, so a connection can
    /// run only as the superuser.
    fn role_by_name(&self, schema: &Schema, name: &str) -> Option<RoleId> {
        let _ = (schema, name);
        None
    }

    /// Whether `role` passes every privilege check. [`RoleId::SUPERUSER`]
    /// does in every dialect.
    fn role_is_superuser(&self, schema: &Schema, role: RoleId) -> bool {
        let _ = schema;
        role == RoleId::SUPERUSER
    }

    /// Whether row-level security does not limit `role`. As in PostgreSQL,
    /// it does not limit a superuser.
    fn role_bypass_rls(&self, schema: &Schema, role: RoleId) -> bool {
        self.role_is_superuser(schema, role)
    }

    /// Whether a session whose current role is `member` may switch to `role`
    /// with `SET ROLE`. A superuser may switch to any role, any role may
    /// switch to itself, and no session may switch to [`RoleId::PUBLIC`].
    fn can_set_role(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool {
        role != RoleId::PUBLIC && (member == role || self.role_is_superuser(schema, member))
    }

    /// Whether `member` has the privileges of `role`: it is `role`, a
    /// superuser, or, in a dialect with role membership, a role that
    /// inherits the privileges of `role`. An owner check asks this of the
    /// owner, so a role with the owner's privileges acts as the owner.
    fn role_has_privileges_of(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool {
        member == role || self.role_is_superuser(schema, member)
    }

    /// The role that owns relation `name` of `namespace`, when the dialect
    /// stores ownership. None means ownership is unknown, and only a
    /// superuser may drop or alter the relation.
    fn relation_owner(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<RoleId> {
        let _ = (schema, namespace, name);
        None
    }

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
    ) -> Vec<String> {
        let _ = (schema, namespace, table, column);
        Vec::new()
    }

    /// Whether `role` has `privilege` on relation `name` of `namespace`,
    /// from the privileges the dialect stores. A dialect without privileges
    /// gives every role every privilege.
    fn role_has_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        role: RoleId,
        privilege: Privilege,
    ) -> bool {
        let _ = (schema, namespace, name, role, privilege);
        true
    }

    /// Whether table `name` of `namespace` has row-level security enabled.
    /// A dialect without row-level security never has it enabled.
    fn table_rls_enabled(&self, schema: &Schema, namespace: NamespaceId, name: &str) -> bool {
        let _ = (schema, namespace, name);
        false
    }

    /// The policies of table `name` of `namespace`, for every role and
    /// command. A dialect without row-level security has none.
    fn row_security_policies<'a>(
        &self,
        schema: &'a Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> &'a [RowPolicy] {
        let _ = (schema, namespace, name);
        &[]
    }

    /// The namespaces of a database whose catalog stores no namespaces,
    /// with their ids.
    ///
    /// PostgreSQL has the schema public. SQLite has no namespaces.
    fn default_namespaces(&self) -> &'static [(NamespaceId, &'static str)] {
        &[]
    }

    /// The order in which the foreign keys that reference a row apply to it
    /// when a statement deletes the row or changes its key. The order decides
    /// the result when one key has `RESTRICT` and the action of another key
    /// removes the reference.
    ///
    /// SQLite puts each key that it reads from the schema at the front of
    /// the list of the keys of the parent table, so the newest key comes
    /// first. PostgreSQL fires the triggers of the keys in the order in which
    /// the keys were created.
    fn foreign_key_order(&self) -> ForeignKeyOrder {
        ForeignKeyOrder::NewestFirst
    }

    /// Whether `ON DELETE RESTRICT` and `ON UPDATE RESTRICT` fail a statement
    /// before the row is deleted or updated and before the action of any
    /// other key runs, when a child row references the old key.
    ///
    /// In SQLite, RESTRICT is one step in [Dialect::foreign_key_order]. It
    /// runs after the row is deleted or updated, and fails only if a child
    /// row still references the old key at its turn.
    fn checks_restrict_before_actions(&self) -> bool {
        false
    }

    /// Whether `INSERT ... ON CONFLICT DO UPDATE` fails when the conflicting
    /// row was already inserted or updated by the same statement.
    ///
    /// PostgreSQL raises an error so that the result does not depend on the
    /// order of the proposed rows. SQLite updates the row again.
    fn upsert_rejects_row_written_by_same_statement(&self) -> bool {
        false
    }

    /// Whether a subquery used as an expression, such as `x = (SELECT ...)`,
    /// raises an error when it returns more than one row.
    ///
    /// PostgreSQL raises SQLSTATE 21000. SQLite uses the first row.
    fn rejects_scalar_subquery_with_several_rows(&self) -> bool {
        false
    }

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
    fn clause_scope(&self, clause: ClauseKind) -> Visibility {
        Visibility {
            result_aliases: ResultAliases::AnyName,
            enclosing_queries: !matches!(clause, ClauseKind::GroupBy | ClauseKind::OrderBy),
        }
    }

    /// Whether the body of a CTE can name the columns of the queries around
    /// the FROM clause that uses the CTE.
    ///
    /// SQLite binds the body where a FROM clause names the CTE (select.c,
    /// resolveFromTermToCte), so in
    /// `WITH c AS (SELECT a) SELECT (SELECT a FROM c) FROM t` the body reads
    /// `t.a`. PostgreSQL binds the body where the WITH clause is: it sees
    /// only the queries around the query that has the WITH clause, and
    /// PostgreSQL 18 reports that `a` does not exist (42703).
    fn cte_body_sees_queries_around_its_use(&self) -> bool {
        true
    }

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
    fn exists_drops_result_columns(&self, query: &ExistsQuery) -> bool {
        let _ = query;
        true
    }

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
    fn binding_stops_at_first_error(&self) -> bool {
        false
    }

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
    fn sort_term_allows_aggregate(&self) -> bool {
        false
    }

    /// Whether the SET values of `UPDATE ... FROM` are an aggregate context:
    /// an aggregate there aggregates over all the joined rows.
    /// - In SQLite they are. It codes UPDATE FROM as a SELECT whose result
    ///   columns are the SET values (update.c, updateFromSelect), so an
    ///   aggregate in SET makes that SELECT an aggregate query.
    /// - In PostgreSQL they are not. An aggregate in SET is an error, with
    ///   or without FROM (parse_agg.c, check_agglevels_and_constraints,
    ///   EXPR_KIND_UPDATE_SOURCE).
    fn update_from_set_computes_aggregates(&self) -> bool {
        true
    }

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
    fn having_makes_query_grouped(&self) -> bool {
        false
    }

    /// Whether each ORDER BY term of a SELECT DISTINCT must be a result
    /// column.
    ///
    /// PostgreSQL raises SQLSTATE 42P10 (parse_clause.c,
    /// transformDistinctClause). SQLite sorts by any expression.
    fn distinct_order_by_must_be_result_column(&self) -> bool {
        false
    }

    /// Whether integer division by zero raises an error.
    ///
    /// PostgreSQL raises SQLSTATE 22012. SQLite returns NULL.
    fn errors_on_zero_divisor(&self) -> bool {
        false
    }

    /// Whether a constant expression that can raise an error, such as
    /// `abs(-9223372036854775808)`, is evaluated only when the statement reaches it.
    ///
    /// SQLite evaluates it the first time it is reached, so
    /// `SELECT abs(-9223372036854775808) FROM t` returns no rows when t is empty.
    /// PostgreSQL evaluates constants when it plans the statement and raises the error.
    fn evaluates_failing_constants_when_reached(&self) -> bool {
        true
    }

    /// FIXME(pg-catalog): This hand-codes prorettype of the pg_proc entries mod(smallint, smallint), mod(integer, integer) and mod(bigint, bigint), which return their argument type. A lookup in a pg_proc table replaces this.
    /// Whether `mod` of two integers returns an integer.
    ///
    /// PostgreSQL returns an integer. SQLite always returns a REAL.
    fn mod_of_integers_is_integer(&self) -> bool {
        false
    }

    /// Whether `sum()` and `avg()` count their infinite inputs apart from
    /// the total of the finite ones.
    ///
    /// PostgreSQL does, so a moving window frame gives a finite result again
    /// once its infinite values leave it. SQLite adds them to the total.
    /// Removing a row from a window frame adds its negation, so once an
    /// infinite value leaves, the total is `Inf - Inf`, which is NaN, and
    /// the result stays NULL.
    fn sum_counts_infinite_inputs(&self) -> bool {
        false
    }

    /// Whether a REAL can be NaN.
    ///
    /// SQLite cannot: a result that is not a number is NULL, and the bits of a
    /// NaN in a database file are read as NULL. So the SQLite dialect never
    /// writes a NaN to a record, and reads one from a record as NULL.
    /// PostgreSQL's float4 and float8 have NaN as a value.
    fn nan_is_a_value(&self) -> bool {
        false
    }

    /// Whether `ALTER TABLE ADD COLUMN` with a non-constant default works on
    /// a table that has rows.
    ///
    /// PostgreSQL rewrites the table and computes the default for each
    /// existing row. SQLite raises an error unless the table is empty.
    fn add_column_computes_default_for_existing_rows(&self) -> bool {
        false
    }

    /// Whether `CREATE INDEX` accepts qualified column names such as `t.a`
    /// in its indexed terms.
    ///
    /// PostgreSQL accepts them. SQLite raises an error.
    fn allows_qualified_columns_in_index_terms(&self) -> bool {
        false
    }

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
    fn text_input_types_refuse_other_kinds(&self) -> bool {
        false
    }

    /// Whether constraint errors report the values that broke the constraint.
    ///
    /// PostgreSQL shows them in the error DETAIL, so custom type and array
    /// values are written with their OUTPUT before the error is raised.
    /// SQLite's messages name only the columns, so no OUTPUT runs.
    fn constraint_errors_show_values(&self) -> bool {
        false
    }

    /// Whether INSERT generates a rowid for an `INTEGER PRIMARY KEY` that is
    /// NULL or not given.
    ///
    /// SQLite does. PostgreSQL gives a key that is not given the column
    /// DEFAULT, and rejects a NULL key.
    fn generates_integer_primary_keys(&self) -> bool {
        true
    }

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
    /// PostgreSQL keeps the type of each result column. By default it declares
    /// the affinity of the expression, as SQLite does.
    fn ctas_declares_registered_types(&self) -> bool {
        false
    }
    /// Appends a blob element of an array to the array's text, as in
    /// `{"X'6162'"}`.
    ///
    /// PostgreSQL writes a bytea element as quoted hex: `{"\\x6162"}`.
    fn write_array_blob_element(&self, out: &mut String, blob: &[u8]) {
        out.push_str("\"X'");
        crate::vdbe::value::push_hex_upper(out, blob);
        out.push_str("'\"");
    }

    /// The name of the function that runs `a @> b` when neither operand is
    /// an array, or None when the array function runs it too.
    ///
    /// PostgreSQL's `@>` also compares jsonb values: the frontend gives a
    /// function that it registers. SQLite has no `@>`, and Turso's `@>`
    /// compares arrays.
    ///
    /// FIXME(pg-catalog): This hand-codes the pg_operator entry `jsonb @> jsonb`, whose function is jsonb_contains, beside the entry `anyarray @> anyarray`, whose function is arraycontains. A lookup in pg_operator by the types of the operands replaces this.
    fn json_contains_function(&self) -> Option<&'static str> {
        None
    }

    /// The type of the expression `expr`. The answer is final: the dialect
    /// has no type to fall back on, and types the sub-expressions of `expr`
    /// itself through `typer`. `expr` has no parentheses, unary plus or
    /// COLLATE around it.
    fn type_of(&self, expr: &ast::Expr, typer: &ExprTyper) -> ExprType;

    /// Chooses the operator `op` for operands of the given types: one type
    /// for a prefix operator, two for the others. `op` is an arithmetic, bit
    /// or comparison operator, `||`, `~~` (LIKE), `@>` or `&&`. An error refuses the
    /// operator. `operands` gives
    /// the types, and is only called by a dialect that needs them.
    fn choose_operator(
        &self,
        _op: &str,
        _operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<OperatorChoice> {
        Ok(OperatorChoice::LeftToTheEngine)
    }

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
        _construct: &str,
        _inputs: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<ast::Type>> {
        Ok(None)
    }

    /// Whether core compares the types of the two sides of each comparison in
    /// a CHECK constraint of a STRICT table when it creates the table, and
    /// refuses a mismatch such as a text column against an integer. A dialect
    /// that resolves each operator from the types of its operands
    /// ([Dialect::choose_operator]) answers false: its own rules refuse the
    /// operators that have no row, and cast the operands that have one.
    fn core_checks_check_constraint_types(&self) -> bool {
        true
    }

    /// Chooses how the call of function `name` runs, from the types of its
    /// arguments, and then of the sort terms of its WITHIN GROUP. `windowed`
    /// is true for a call with an OVER clause. `args` gives the types, and is
    /// only called by a dialect that needs them. An error refuses the call. A
    /// function that the dialect does not choose runs as the engine runs it,
    /// whatever the arguments are.
    fn choose_function(
        &self,
        _name: &str,
        _windowed: bool,
        _args: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<FunctionChoice> {
        Ok(FunctionChoice::LeftToTheEngine)
    }

    /// Whether the dialect chooses the calls of a function of this name
    /// ([Dialect::choose_function]), although the engine has none. A call of
    /// the name is not refused as an unknown function, for any number of
    /// arguments: the choice refuses a call that no function takes, or gives
    /// the function that runs it.
    fn chooses_function_named(&self, _name: &str) -> bool {
        false
    }

    /// Chooses the `=` of `x IN (a, b, ...)` for the values that read no
    /// column, when the dialect picks one type for `x` and all of them at
    /// once. `operands` gives the types of `x` and then of each value, and is
    /// only called by a dialect that needs them. `None` compares each value
    /// with `x` alone through [Dialect::choose_operator], as SQLite does, and
    /// so is a value that reads a column.
    fn choose_list_operator(
        &self,
        _op: &str,
        _operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<OperatorChoice>> {
        Ok(None)
    }

    /// The error for an operator that no function runs for operands of these
    /// types, such as `date * 2`. `operand_types` has one name for a prefix
    /// operator and two for the others.
    fn undefined_operator_error(&self, op: &str, operand_types: &[String]) -> LimboError {
        LimboError::ParseError(undefined_operator_message(op, operand_types))
    }

    /// What ALTER TABLE DROP COLUMN does with a `FOREIGN KEY (...)` table
    /// constraint that names the dropped column.
    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey {
        DropColumnInTableForeignKey::Refuse
    }

    /// Decides a cast of `operand` to the type `target`, as written. `source`
    /// gives the type of the operand, and is only called by a dialect that
    /// needs it.
    fn apply_cast(
        &self,
        _operand: &ast::Expr,
        _source: &dyn Fn() -> CastSource,
        _target: &TypeRef,
        _context: CastContext,
    ) -> Result<CastDecision> {
        Ok(CastDecision::EngineRules)
    }

    /// Whether a statement converts the new values of a row to the types of
    /// their columns before it checks NOT NULL.
    ///
    /// PostgreSQL does, so a value that its conversion turns into NULL fails
    /// the check. SQLite checks NOT NULL first, unless the table is STRICT
    /// and has generated columns.
    fn converts_values_before_not_null(&self) -> bool {
        false
    }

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
    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck {
        ForeignKeyColumnCountCheck::WhenParsed
    }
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
    array_valued_type, cast_type, field_type, first_and_third_arguments, iif_values, is_domain,
    same_type_def, without_domain, BuiltinType, ExprType, ExprTyper,
};

/// What a dialect decided for the call of a function.
#[derive(Debug, Clone)]
pub enum FunctionChoice {
    /// The engine's own rules run the call. SQLite always gives this.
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
    /// FIXME(registered-types): Every value has a registered type, so this variant goes away.
    /// A value that nothing declares a type for: NULL, a subquery, or a value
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
}

/// What `Dialect::apply_cast` decides about a cast.
#[derive(Debug, Clone)]
pub enum CastDecision {
    /// The dialect decided the cast. The engine casts this operand, which
    /// may be the operand of the cast wrapped in a conversion, to the target
    /// and checks nothing else.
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

/// Refuses schema SQL stored by the PostgreSQL frontend. The SQL comment that
/// marks it is valid SQLite syntax, so without this check the SQLite parser
/// would accept the PostgreSQL DDL with SQLite semantics.
pub fn reject_postgres_schema_sql(sql: &str) -> Result<()> {
    if sql.starts_with(POSTGRES_SCHEMA_SQL_PREFIX) {
        return Err(LimboError::Corrupt(format!(
            "malformed database schema: object was created by the postgres frontend: {sql}"
        )));
    }
    Ok(())
}

/// Formats canonical SQLite `CREATE VIEW` or `CREATE MATERIALIZED VIEW`
/// text from its AST.
pub fn format_view_sql(stmt: &Stmt) -> Result<String> {
    let (kind, view_name, columns, select) = match stmt {
        Stmt::CreateView {
            view_name,
            columns,
            select,
            ..
        } => ("VIEW", view_name, columns, select),
        Stmt::CreateMaterializedView {
            view_name,
            columns,
            select,
            ..
        } => ("MATERIALIZED VIEW", view_name, columns, select),
        _ => {
            return Err(LimboError::InternalError(
                "format_view_sql requires CREATE VIEW".to_string(),
            ))
        }
    };
    let view_name = view_name.name.as_ident();
    let columns = columns
        .iter()
        .map(|column| column.col_name.as_ident())
        .collect::<Vec<String>>()
        .join(", ");
    if columns.is_empty() {
        return Ok(format!("CREATE {kind} {view_name} AS {select}"));
    }
    Ok(format!("CREATE {kind} {view_name} ({columns}) AS {select}"))
}

/// Parse persisted SQLite view SQL into a `CREATE VIEW` or
/// `CREATE MATERIALIZED VIEW` statement.
pub fn parse_view_sql(dialect: &(impl Dialect + ?Sized), sql: &str) -> Result<Stmt> {
    match parse_statement(dialect, sql)? {
        Some(Cmd::Stmt(stmt @ (Stmt::CreateView { .. } | Stmt::CreateMaterializedView { .. }))) => {
            Ok(stmt)
        }
        other => Err(LimboError::Corrupt(format!(
            "persisted view SQL is not CREATE VIEW: {other:?}"
        ))),
    }
}

/// Parse persisted SQLite index SQL into a `CREATE INDEX` statement.
pub fn parse_index_sql(dialect: &(impl Dialect + ?Sized), sql: &str) -> Result<Stmt> {
    match parse_statement(dialect, sql)? {
        Some(Cmd::Stmt(stmt @ Stmt::CreateIndex { .. })) => Ok(stmt),
        other => Err(LimboError::Corrupt(format!(
            "persisted index SQL is not CREATE INDEX: {other:?}"
        ))),
    }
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
