pub mod check;
pub mod error;
pub mod fmt;
pub mod keyword;
pub mod typed;

pub use typed::{
    BooleanTest, CoercionForm, CollationId, Datum, DialectType, FunctionId, InSubqueryColumnTest,
    OperatorId, OperatorName, RowSource, SqlValueFunction, StoredTable, SubscriptIndex, TypeId,
    TypeMod, Typed, Unresolved, ValueType, WholeRow,
};

use std::{num::NonZeroU32, sync::Arc};

use crate::keyword::is_quotable_keyword;
use strum_macros::{EnumIter, EnumString};

/// Maximum nesting depth of queries: subqueries in a FROM clause or in an
/// expression, CTE bodies, and parenthesized FROM terms. SQLite has no such
/// limit. The parser, the planner and the code generator recurse one time for
/// each level, so this limit bounds their stack use.
pub const MAX_QUERY_DEPTH: usize = 500;

/// The message of the error for a query nested deeper than [`MAX_QUERY_DEPTH`].
/// The parser gives it for nesting in the SQL text, and the planner for
/// nesting that the SQL text does not show.
pub fn query_nested_too_deeply_message() -> String {
    format!("Query is nested too deeply (maximum depth {MAX_QUERY_DEPTH})")
}

/// `?` or `$` Prepared statement arg placeholder(s)
#[derive(Default)]
pub struct ParameterInfo {
    /// Number of SQL parameters in a prepared statement, like `sqlite3_bind_parameter_count`
    pub count: u32,
    /// Parameter name(s) if any
    pub names: Vec<String>,
}

/// Output format of an `EXPLAIN QUERY PLAN` statement.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EqpFormat {
    /// `FORMAT=TEXT`
    #[default]
    Text,
    /// `FORMAT=JSON`
    Json,
}

/// Statement or Explain statement
// https://sqlite.org/syntax/sql-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// `EXPLAIN` statement
    Explain(Stmt),
    /// `EXPLAIN QUERY PLAN` statement
    ExplainQueryPlan { stmt: Stmt, format: EqpFormat },
    /// statement
    Stmt(Stmt),
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CreateVirtualTable {
    /// `IF NOT EXISTS`
    pub if_not_exists: bool,
    /// table name
    pub tbl_name: QualifiedName,
    /// module name
    pub module_name: Name,
    /// args
    pub args: Vec<String>, // TODO smol str
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Update {
    /// CTE
    pub with: Option<With>,
    /// `OR`
    pub or_conflict: Option<ResolveType>,
    /// table name
    pub tbl_name: QualifiedName,
    /// `INDEXED`
    pub indexed: Option<Indexed>,
    /// `SET` assignments
    pub sets: Vec<Set>,
    /// `FROM`
    pub from: Option<FromClause>,
    /// `WHERE` clause
    pub where_clause: Option<Box<Expr>>,
    /// `RETURNING`
    pub returning: Vec<ResultColumn>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AlterTable {
    // table name
    pub name: QualifiedName,
    // `ALTER TABLE` body
    pub body: AlterTableBody,
}
/// SQL statement
// https://sqlite.org/syntax/sql-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Stmt {
    /// `ALTER TABLE`: table name, body
    AlterTable(AlterTable),
    /// `ANALYSE`: object name
    Analyze {
        // object name
        name: Option<QualifiedName>,
    },
    /// `ATTACH DATABASE`
    Attach {
        /// filename
        // TODO distinction between ATTACH and ATTACH DATABASE
        expr: Box<Expr>,
        /// schema name
        db_name: Box<Expr>,
        /// password
        key: Option<Box<Expr>>,
    },
    /// `BEGIN`: tx type, tx name, access mode
    Begin {
        // transaction type
        typ: Option<TransactionType>,
        // transaction name
        name: Option<Name>,
        // READ ONLY or READ WRITE (None = use connection default, i.e. READ WRITE)
        access_mode: Option<AccessMode>,
    },
    /// `COMMIT`/`END`: tx name
    Commit {
        // tx name
        name: Option<Name>,
    }, // TODO distinction between COMMIT and END
    /// `CREATE INDEX`
    CreateIndex {
        /// `UNIQUE`
        unique: bool,
        /// `IF NOT EXISTS`
        if_not_exists: bool,
        /// index name
        idx_name: QualifiedName,
        /// table name
        tbl_name: Name,
        /// USING module
        using: Option<Name>,
        /// indexed columns or expressions
        columns: Vec<SortedColumn>,
        /// WITH parameters
        with_clause: Vec<(Name, Box<Expr>)>,
        /// partial index
        where_clause: Option<Box<Expr>>,
    },
    /// `CREATE TABLE`
    CreateTable {
        /// `TEMPORARY`
        temporary: bool, // TODO distinction between TEMP and TEMPORARY
        /// `IF NOT EXISTS`
        if_not_exists: bool,
        /// table name
        tbl_name: QualifiedName,
        /// table body
        body: CreateTableBody,
    },
    /// `CREATE TRIGGER`
    CreateTrigger {
        /// `TEMPORARY`
        temporary: bool,
        /// `IF NOT EXISTS`
        if_not_exists: bool,
        /// trigger name
        trigger_name: QualifiedName,
        /// `BEFORE`/`AFTER`/`INSTEAD OF`
        time: Option<TriggerTime>,
        /// `DELETE`/`INSERT`/`UPDATE`
        event: TriggerEvent,
        /// table name
        tbl_name: QualifiedName,
        /// `FOR EACH ROW`
        for_each_row: bool,
        /// `WHEN`
        when_clause: Option<Box<Expr>>,
        /// statements
        commands: Vec<TriggerCmd>,
    },
    /// `CREATE VIEW`
    CreateView {
        /// `TEMPORARY`
        temporary: bool,
        /// `IF NOT EXISTS`
        if_not_exists: bool,
        /// view name
        view_name: QualifiedName,
        /// columns
        columns: Vec<IndexedColumn>,
        /// query
        select: Select,
    },
    /// `CREATE MATERIALIZED VIEW`
    CreateMaterializedView {
        /// `IF NOT EXISTS`
        if_not_exists: bool,
        /// view name
        view_name: QualifiedName,
        /// columns
        columns: Vec<IndexedColumn>,
        /// query
        select: Select,
    },

    /// `CREATE VIRTUAL TABLE`
    CreateVirtualTable(CreateVirtualTable),
    /// `CREATE ROLE`
    CreateRole {
        /// role name
        role_name: String,
        /// role options
        options: RoleOptions,
    },
    /// `DROP ROLE`. Not SQLite syntax; a frontend with roles translates its
    /// own DROP ROLE into this.
    DropRole {
        /// `IF EXISTS`
        if_exists: bool,
        /// The roles to drop, as the statement names them.
        roles: Vec<Grantee>,
    },
    /// `GRANT`: privileges on relations for roles. Not SQLite syntax; a
    /// frontend with roles translates its own GRANT into this.
    Grant(Grant),
    /// `CREATE [OR REPLACE] FUNCTION`: a function that a user defines. Not
    /// SQLite syntax; a frontend with such functions translates its own
    /// statement into this. The dialect's catalog stores the function.
    CreateFunction {
        /// `OR REPLACE`
        or_replace: bool,
        /// The function's name, with the schema that the statement names.
        name: QualifiedName,
        /// The number of parameters. A schema has one function of a name
        /// for each number of parameters.
        argument_count: usize,
        /// The expression that the engine compiles in place of a call of
        /// the function, with the parameters of the function as numbered
        /// parameters. The engine checks that it can compile the expression
        /// in place of a call. None when the frontend refuses each call of
        /// the function, such as a call of a trigger function in PostgreSQL:
        /// then the engine compiles no call of it.
        inlined_expression: Option<Box<Expr>>,
        /// The declared parameter and result types. None in SQLite, and when the types are
        /// known only at a call, as for a parameter of type `anyelement`.
        types: Option<FunctionTypes>,
        /// The text of the statement in the frontend's syntax. The engine
        /// does not read it; the dialect stores it.
        sql: String,
    },
    /// `DROP FUNCTION`. Not SQLite syntax; a frontend with functions that
    /// users define translates its own DROP FUNCTION into this.
    DropFunction {
        /// `IF EXISTS`
        if_exists: bool,
        /// The functions to drop, as the statement names them.
        functions: Vec<FunctionSignature>,
    },
    /// A statement that only the dialect's catalog knows, such as PostgreSQL's
    /// `CREATE TYPE` or `CREATE DOMAIN`. The engine only gives it a write transaction,
    /// the catalog's instructions and a new schema cookie.
    DialectCatalog {
        /// The statement text as the frontend got it. The catalog parses it again.
        sql: String,
    },
    /// `DELETE`
    Delete {
        /// CTE
        with: Option<With>,
        /// `FROM` table name
        tbl_name: QualifiedName,
        /// `INDEXED`
        indexed: Option<Indexed>,
        /// `WHERE` clause
        where_clause: Option<Box<Expr>>,
        /// `RETURNING`
        returning: Vec<ResultColumn>,
        /// Whether the statement is PostgreSQL's `TRUNCATE`, which deletes
        /// every row and needs the TRUNCATE privilege rather than DELETE.
        truncate: bool,
    },
    /// `DETACH DATABASE`: db name
    Detach {
        // db name
        name: Box<Expr>,
    }, // TODO distinction between DETACH and DETACH DATABASE
    /// `DROP INDEX`
    DropIndex {
        /// `IF EXISTS`
        if_exists: bool,
        /// index name
        idx_name: QualifiedName,
    },
    /// `DROP TABLE`
    DropTable {
        /// `IF EXISTS`
        if_exists: bool,
        /// table name
        tbl_name: QualifiedName,
    },
    /// `DROP TRIGGER`
    DropTrigger {
        /// `IF EXISTS`
        if_exists: bool,
        /// trigger name
        trigger_name: QualifiedName,
    },
    /// `DROP VIEW`
    DropView {
        /// `IF EXISTS`
        if_exists: bool,
        /// view name
        view_name: QualifiedName,
    },
    /// `INSERT`
    Insert {
        /// CTE
        with: Option<With>,
        /// `OR`
        or_conflict: Option<ResolveType>, // TODO distinction between REPLACE and INSERT OR REPLACE
        /// table name
        tbl_name: QualifiedName,
        /// `COLUMNS`
        columns: Vec<Name>,
        /// `VALUES` or `SELECT`
        body: InsertBody,
        /// `RETURNING`
        returning: Vec<ResultColumn>,
        /// PostgreSQL `OVERRIDING SYSTEM VALUE`: the INSERT may write values to
        /// `GENERATED ALWAYS AS IDENTITY` columns. Not printed in SQL.
        overriding_system_value: bool,
        /// PostgreSQL: the columns that the statement named and gave the
        /// value `DEFAULT` in every row. They are not in `columns`, because
        /// a column that is left out gets its default. As in PostgreSQL, the
        /// INSERT still needs the INSERT privilege on them. Not printed in
        /// SQL.
        default_columns: Vec<Name>,
    },
    /// `PRAGMA`: pragma name, body
    Pragma {
        // pragma name
        name: QualifiedName,
        // pragma body
        body: Option<PragmaBody>,
    },
    /// `REINDEX`
    Reindex {
        /// collation or index or table name
        name: Option<QualifiedName>,
    },
    /// `RELEASE`: savepoint name
    Release {
        // savepoint name
        name: Name,
    }, // TODO distinction between RELEASE and RELEASE SAVEPOINT
    /// `ROLLBACK`
    Rollback {
        /// transaction name
        tx_name: Option<Name>,
        /// savepoint name
        savepoint_name: Option<Name>, // TODO distinction between TO and TO SAVEPOINT
    },
    /// `SAVEPOINT`: savepoint name
    Savepoint {
        // savepoint name
        name: Name,
    },
    /// `SELECT`
    Select(Select),
    /// `UPDATE`
    Update(Update),
    /// `VACUUM`: database name, into expr
    Vacuum {
        // database name
        name: Option<Name>,
        // into expression
        into: Option<Box<Expr>>,
    },
    /// `OPTIMIZE INDEX`: index name
    Optimize {
        /// index name (None means optimize all indexes)
        idx_name: Option<QualifiedName>,
    },
    /// `CREATE SEQUENCE`
    CreateSequence {
        /// `IF NOT EXISTS`
        if_not_exists: bool,
        /// sequence name
        seq_name: QualifiedName,
        /// start value
        start: Option<i64>,
        /// increment by
        increment: Option<i64>,
        /// minimum value
        min_value: Option<i64>,
        /// maximum value
        max_value: Option<i64>,
        /// cycle on overflow
        cycle: bool,
        /// the integer type that `AS` names
        data_type: Option<Type>,
    },
    /// `DROP SEQUENCE`
    DropSequence {
        /// `IF EXISTS`
        if_exists: bool,
        /// sequence name
        seq_name: QualifiedName,
    },
    /// `ALTER SEQUENCE name OWNED BY { table.column | NONE }`: PostgreSQL's
    /// link from a sequence to the column that draws from it, which makes
    /// the sequence belong to the table. Not SQLite syntax; a frontend
    /// builds it, as the PostgreSQL frontend does for a `serial` column.
    AlterSequenceOwnedBy {
        seq_name: QualifiedName,
        /// The table and its column, or None for `OWNED BY NONE`.
        owner: Option<(QualifiedName, Name)>,
    },
    /// `CREATE SCHEMA`: a namespace stored in the main database. Only a
    /// frontend that supports namespaces builds this statement; the SQLite
    /// parser has no such syntax.
    CreateSchema {
        /// schema name
        name: Name,
    },
    /// `DROP SCHEMA`, built only by a frontend that supports namespaces.
    DropSchema {
        /// schema name
        name: Name,
    },
    /// `CREATE POLICY`, built only by a frontend with row-level security.
    CreatePolicy(Box<CreatePolicy>),
    /// `DROP POLICY`, built only by a frontend with row-level security.
    DropPolicy {
        /// `IF EXISTS`
        if_exists: bool,
        /// policy name
        policy_name: Name,
        /// table the policy belongs to
        tbl_name: QualifiedName,
    },
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
/// Internal ID of a table reference.
///
/// Used by [Expr::Column] and [Expr::RowId] to refer to a table.
/// E.g. in 'SELECT * FROM t UNION ALL SELECT * FROM t', there are two table references,
/// so there are two TableInternalIds.
///
/// FIXME: rename this to TableReferenceId.
pub struct TableInternalId(usize);

impl TableInternalId {
    /// used in generated columns to signify "the table that the column belongs to"
    pub const SELF_TABLE: Self = Self(0);

    pub const fn is_self_table(&self) -> bool {
        self.0 == 0
    }
}

impl Default for TableInternalId {
    fn default() -> Self {
        Self(1)
    }
}

impl From<usize> for TableInternalId {
    fn from(value: usize) -> Self {
        Self(value)
    }
}

impl std::ops::AddAssign<usize> for TableInternalId {
    fn add_assign(&mut self, rhs: usize) {
        self.0 += rhs;
    }
}

impl From<TableInternalId> for usize {
    fn from(value: TableInternalId) -> Self {
        value.0
    }
}

impl std::fmt::Display for TableInternalId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "t{}", self.0)
    }
}

/// Returns the types of the columns and subqueries that a bound expression reads.
/// The typer calls it to type a column reference.
pub trait ColumnTypes {
    /// The type and collation of a column of a table, subquery, CTE or join.
    fn column_type(&self, table: TableInternalId, column: usize) -> ValueType;

    /// The result column types of the subquery behind an [Expr::SubqueryResult].
    fn subquery_columns(&self, subquery_id: TableInternalId) -> Vec<ValueType>;

    /// The number of query levels between a column of `table` and the expression that reads
    /// it: 0 for a table of the expression's own query, 1 for the query around it.
    fn column_level(&self, table: TableInternalId) -> usize;

    /// The tables of the queries around the subquery behind an [Expr::SubqueryResult] that the
    /// subquery and the subqueries in it read.
    fn subquery_outer_tables(&self, subquery_id: TableInternalId) -> Vec<TableInternalId>;
}

/// SQL expression
// https://sqlite.org/syntax/expr.html
//
// Large and rare parts, such as subqueries and window definitions, are boxed.
// Every expression is as large as its largest variant, and the functions that
// parse, clone, drop, and translate expressions recurse once per level of
// nesting, holding expressions in their stack frames.
#[derive(Clone, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Expr {
    /// `BETWEEN`
    Between {
        /// expression
        lhs: Box<Expr>,
        /// `NOT`
        not: bool,
        /// start
        start: Box<Expr>,
        /// end
        end: Box<Expr>,
    },
    /// binary expression
    Binary(Box<Expr>, Operator, Box<Expr>),
    /// A value already in a register, e.g. a column reference that the compiler
    /// replaced with the register holding the column's value. Not SQL syntax.
    Register {
        /// The register.
        register: usize,
    },
    /// An aggregate call that an enclosing query computes, written in a
    /// subquery that reads its value. Not SQL syntax. Like SQLite's
    /// TK_AGG_FUNCTION whose AggInfo belongs to an outer query, the subquery
    /// reads the value that the enclosing query computed for `call`, and
    /// nothing reads inside `call` from the subquery. `queries_out` is the
    /// number of queries from the query of the expression out to the query
    /// that computes `call`, as in the op2 of TK_AGG_FUNCTION.
    AggregateOfEnclosingQuery { call: Box<Expr>, queries_out: usize },
    /// `CASE` expression
    Case {
        /// operand
        base: Option<Box<Expr>>,
        /// `WHEN` condition `THEN` result
        when_then_pairs: Vec<(Box<Expr>, Box<Expr>)>,
        /// `ELSE` result
        else_expr: Option<Box<Expr>>,
    },
    /// CAST expression
    Cast {
        /// expression
        expr: Box<Expr>,
        /// `AS` type name
        type_name: Option<Type>,
    },
    /// `COLLATE`: expression
    Collate(Box<Expr>, Name),
    /// schema-name.table-name.column-name
    DoublyQualified(Name, Name, Name),
    /// `EXISTS` subquery
    Exists(Box<Select>),
    /// call to a built-in function
    FunctionCall {
        /// function name
        name: Name,
        /// `DISTINCT`
        distinctness: Option<Distinctness>,
        /// arguments
        args: Vec<Box<Expr>>,
        /// `ORDER BY` (aggregate argument ordering inside the parentheses)
        order_by: Vec<SortedColumn>,
        /// `WITHIN GROUP (ORDER BY ...)` for ordered-set aggregates
        within_group: Vec<SortedColumn>,
        /// `FILTER`
        filter_over: FunctionTail,
        /// The schema expression that holds the call. Name binding sets it.
        #[cfg_attr(feature = "serde", serde(default))]
        schema_expr: SchemaExprCall,
    },
    /// Function call expression with '*' as arg
    FunctionCallStar {
        /// function name
        name: Name,
        /// `FILTER`
        filter_over: FunctionTail,
        /// The schema expression that holds the call. Name binding sets it.
        #[cfg_attr(feature = "serde", serde(default))]
        schema_expr: SchemaExprCall,
    },
    /// The value of an unqualified USING column that more than one table can supply.
    ///
    /// In `SELECT a FROM t1 FULL JOIN t2 USING(a)`, a row can be missing from
    /// either table, so `a` is `t1.a` when that is not NULL and `t2.a` otherwise.
    /// This node holds the source columns in that order: `[t1.a, t2.a]`.
    ///
    /// The value is the same as `coalesce(t1.a, t2.a)`, but comparisons treat it
    /// like the column `t1.a`: it takes the affinity and collation of its first
    /// column. A user-written `coalesce()` has no affinity and can take its
    /// collation from any argument. With `t1.a INTEGER` and a row only in `t2`
    /// whose `a` is the text `'7'`, `a = 7` is true but `coalesce(t1.a, t2.a) = 7`
    /// is false. SQLite gets the same effect by marking its internal coalesce
    /// call with `SQLITE_AFF_DEFER`.
    ///
    /// The parser never creates this node. Name binding creates it.
    MergedColumn(Vec<Box<Expr>>),
    /// Identifier
    Id(Name),
    /// Column
    Column {
        /// the x in `x.y.z`. index of the db in catalog.
        database: Option<usize>,
        /// the y in `x.y.z`. index of the table in catalog.
        table: TableInternalId,
        /// the z in `x.y.z`. index of the column in the table.
        column: usize,
        /// is the column a rowid alias
        is_rowid_alias: bool,
    },
    /// `ROWID`
    RowId {
        /// the x in `x.y.z`. index of the db in catalog.
        database: Option<usize>,
        /// the y in `x.y.z`. index of the table in catalog.
        table: TableInternalId,
    },
    /// `IN`
    InList {
        /// expression
        lhs: Box<Expr>,
        /// `NOT`
        not: bool,
        /// values
        rhs: Vec<Box<Expr>>,
    },
    /// `IN` subselect
    InSelect {
        /// expression
        lhs: Box<Expr>,
        /// `NOT`
        not: bool,
        /// subquery
        rhs: Box<Select>,
    },
    /// `IN` table name / function
    InTable {
        /// expression
        lhs: Box<Expr>,
        /// `NOT`
        not: bool,
        /// table name
        rhs: Box<QualifiedName>,
        /// table function arguments
        args: Vec<Box<Expr>>,
    },
    /// `IS NULL`
    IsNull(Box<Expr>),
    /// `LIKE`
    Like {
        /// expression
        lhs: Box<Expr>,
        /// `NOT`
        not: bool,
        /// operator
        op: LikeOperator,
        /// pattern
        rhs: Box<Expr>,
        /// `ESCAPE` char
        escape: Option<Box<Expr>>,
    },
    /// Literal expression
    Literal(Literal),
    /// Name
    Name(Name),
    /// `NOT NULL` or `NOTNULL`
    NotNull(Box<Expr>),
    /// Parenthesized subexpression
    Parenthesized(Vec<Box<Expr>>),
    /// Qualified name
    Qualified(Name, Name),
    /// `RAISE` function call
    Raise(ResolveType, Option<Box<Expr>>),
    /// Subquery expression
    Subquery(Box<Select>),
    /// Unary expression
    Unary(UnaryOperator, Box<Expr>),
    /// A parameter: a value that the statement gets from outside, such as
    /// `?1` or `:name`, or a NEW or OLD column in a trigger body.
    Parameter(Parameter),
    /// Subqueries from e.g. the WHERE clause are planned separately
    /// and their results will be placed in registers or in an ephemeral index
    /// pointed to by this type.
    SubqueryResult {
        /// Internal "opaque" identifier for the subquery. When the translator encounters
        /// a [Expr::SubqueryResult], it needs to know which subquery in the corresponding
        /// query plan it references.
        subquery_id: TableInternalId,
        /// Left-hand side expression for IN subqueries.
        /// This property plus 'not_in' are only relevant for IN subqueries,
        /// and the reason they are not included in the [SubqueryType] enum is so that
        /// we don't have to clone this Box.
        lhs: Option<Box<Expr>>,
        /// Whether the IN subquery is a NOT IN subquery.
        not_in: bool,
        /// The type of subquery.
        query_type: SubqueryType,
    },
    /// `DEFAULT` keyword in INSERT VALUES
    Default,
    /// Syntax that a typed dialect resolves from types. Binding replaces it with [Expr::Typed].
    /// Example: PostgreSQL's `a + b` chooses its operator from the types of `a` and `b`.
    Unresolved(Box<Unresolved>),
    /// An expression that the typer typed. The parser never writes it.
    Typed(Box<Typed>),
}

impl Default for Expr {
    fn default() -> Self {
        Self::Literal(Literal::Null)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Parameter {
    pub index: NonZeroU32,
    pub kind: ParameterKind,
}

/// The kind of a [Parameter]. Each kind keeps only the data that it uses.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ParameterKind {
    /// A bare `?` marker.
    Anonymous,
    /// An explicit `?N` marker. It keeps no name: its "?N" name comes from
    /// the index.
    Numbered,
    /// A named marker, such as `:x`, `@x` or `$x`. The name is all of the
    /// marker, with its `:`, `@` or `$` character.
    Named(Box<str>),
    /// A marker numbered by its index, with a declared type. A parser does not
    /// make this kind.
    Declared(Box<Type>),
    /// A column of the row of the caller of a subprogram: a trigger's NEW or
    /// OLD column, or a key of the parent row in a foreign key action. A
    /// parser does not make this kind.
    ///
    /// The value is in a register of the caller, and the Param opcode reads
    /// it. A statement binds the parameters of the other kinds, and the
    /// Variable opcode reads them.
    CallerColumn {
        /// The collation of the column. Comparisons of the parameter use it
        /// like they use a column's collation.
        collation: Option<Box<str>>,
        /// True if the parameter holds a rowid, such as a trigger's
        /// OLD.rowid, or NEW.id when id is the INTEGER PRIMARY KEY. Like a
        /// rowid column, it has INTEGER affinity.
        is_rowid: bool,
        /// The value's type in a typed dialect, without a type modifier.
        dialect_type: Option<DialectType>,
    },
}

impl Parameter {
    /// A bare `?` marker.
    pub fn indexed(index: NonZeroU32) -> Self {
        Self {
            index,
            kind: ParameterKind::Anonymous,
        }
    }

    /// A marker numbered by `index` whose value has type `ty`.
    pub fn declared(index: NonZeroU32, ty: Type) -> Self {
        Self {
            index,
            kind: ParameterKind::Declared(Box::new(ty)),
        }
    }

    /// An explicit `?N` marker.
    pub fn numbered(index: NonZeroU32) -> Self {
        Self {
            index,
            kind: ParameterKind::Numbered,
        }
    }

    /// A parameter that stands for a column of the caller of a subprogram,
    /// with the given collation, or for the rowid when `is_rowid` is true.
    pub fn for_column(index: NonZeroU32, collation: Option<&str>, is_rowid: bool) -> Self {
        Self {
            index,
            kind: ParameterKind::CallerColumn {
                collation: collation.map(Into::into),
                is_rowid,
                dialect_type: None,
            },
        }
    }

    /// A parameter that reads a caller's column, such as a foreign key action's parent key,
    /// in a typed dialect.
    pub fn for_typed_column(index: NonZeroU32, dialect_type: DialectType) -> Self {
        Self {
            index,
            kind: ParameterKind::CallerColumn {
                collation: None,
                is_rowid: false,
                dialect_type: Some(dialect_type),
            },
        }
    }

    pub fn named(name: impl Into<Box<str>>, index: NonZeroU32) -> Self {
        Self {
            index,
            kind: ParameterKind::Named(name.into()),
        }
    }

    /// True for a bare `?`, an explicit `?N` and a declared marker.
    pub fn is_positional(&self) -> bool {
        match self.kind {
            ParameterKind::Anonymous | ParameterKind::Numbered | ParameterKind::Declared(_) => true,
            ParameterKind::Named(_) | ParameterKind::CallerColumn { .. } => false,
        }
    }

    /// The collation of the column that the parameter stands for, if any.
    pub fn collation(&self) -> Option<&str> {
        match &self.kind {
            ParameterKind::CallerColumn { collation, .. } => collation.as_deref(),
            ParameterKind::Anonymous
            | ParameterKind::Numbered
            | ParameterKind::Named(_)
            | ParameterKind::Declared(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SubqueryType {
    /// EXISTS subquery; result is stored in a single register.
    Exists { result_reg: usize },
    /// Row value subquery; result is stored in a range of registers.
    /// Example: x = (SELECT ...) or (x, y) = (SELECT ...)
    RowValue {
        result_reg_start: usize,
        num_regs: usize,
        /// The first result column of the subquery that this expression reads.
        /// It is 0 except for one column of a row value that was split into
        /// its columns, as SQLite's TK_SELECT_COLUMN names its iColumn.
        column: usize,
        /// When a second row is an error, the register that counts the
        /// subquery's rows: 0, 1, or NULL for more than one. Reading the
        /// result raises the error if it is NULL.
        row_count_reg: Option<usize>,
    },
    /// `ARRAY(subquery)` in a typed dialect. The array is stored in one register.
    Array { result_reg: usize },
    /// IN subquery; result is stored in an ephemeral index.
    /// Example: `x <NOT> IN (SELECT ...)`
    In {
        cursor_id: usize,
        /// Affinity string used by the IN operator probe and ephemeral materialization.
        /// Mirrors SQLite's exprINAffinity behavior.
        affinity_str: Arc<String>,
        /// The typer's comparison for each subquery column. Empty in SQLite, which compares
        /// by `affinity_str`.
        tests: Vec<InSubqueryColumnTest>,
        /// True when the probe calls the function of each test on every stored value, because
        /// a search of the ephemeral index cannot run the operator. No other index is searched
        /// with the stored values then. Example: `float8_col IN (SELECT float4_col ..)`.
        scan: bool,
    },
}

impl Expr {
    pub fn into_boxed(self) -> Box<Expr> {
        Box::new(self)
    }

    pub fn unary(operator: UnaryOperator, expr: Expr) -> Expr {
        Expr::Unary(operator, Box::new(expr))
    }

    pub fn binary(lhs: Expr, operator: Operator, rhs: Expr) -> Expr {
        Expr::Binary(Box::new(lhs), operator, Box::new(rhs))
    }

    /// The expression under each [Typed::Collate] around this one.
    /// Example: `s COLLATE "C"` gives `s`.
    pub fn without_typed_collate(&self) -> &Expr {
        match self {
            Expr::Typed(typed) => match &**typed {
                Typed::Collate { arg, .. } => arg.without_typed_collate(),
                _ => self,
            },
            _ => self,
        }
    }

    /// True for an aggregate call that an enclosing query computes, such as `max(t.id)` in
    /// `SELECT (SELECT count(*) FROM w WHERE w.a > max(t.id)) FROM t`. The query that contains the
    /// call only reads its value: the arguments read no table of that query, and a subquery in
    /// them belongs to the enclosing query.
    /// An untyped call is an [Expr::AggregateOfEnclosingQuery], and a typed one is a
    /// [Typed::Aggregate] with `levels_up` above 0.
    /// Ask it only of an expression of the query that contains the call. The enclosing query's own
    /// list of aggregates keeps a copy of a typed call with its `levels_up`.
    pub fn is_aggregate_of_enclosing_query(&self) -> bool {
        match self {
            Expr::AggregateOfEnclosingQuery { .. } => true,
            Expr::Typed(typed) => {
                matches!(&**typed, Typed::Aggregate { levels_up, .. } if *levels_up > 0)
            }
            _ => false,
        }
    }

    /// The value in `register`.
    pub fn register(register: usize) -> Expr {
        Expr::Register { register }
    }

    pub fn not_null(expr: Expr) -> Expr {
        Expr::NotNull(Box::new(expr))
    }

    pub fn between(lhs: Expr, not: bool, start: Expr, end: Expr) -> Expr {
        Expr::Between {
            lhs: Box::new(lhs),
            not,
            start: Box::new(start),
            end: Box::new(end),
        }
    }

    pub fn in_select(lhs: Expr, not: bool, select: Select) -> Expr {
        Expr::InSelect {
            lhs: Box::new(lhs),
            not,
            rhs: Box::new(select),
        }
    }

    pub fn like(
        lhs: Expr,
        not: bool,
        operator: LikeOperator,
        rhs: Expr,
        escape: Option<Expr>,
    ) -> Expr {
        Expr::Like {
            lhs: Box::new(lhs),
            not,
            op: operator,
            rhs: Box::new(rhs),
            escape: escape.map(Box::new),
        }
    }

    pub fn is_null(expr: Expr) -> Expr {
        Expr::IsNull(Box::new(expr))
    }

    pub fn collate(expr: Expr, name: Name) -> Expr {
        Expr::Collate(Box::new(expr), name)
    }

    pub fn cast(expr: Expr, type_name: Option<Type>) -> Expr {
        Expr::Cast {
            expr: Box::new(expr),
            type_name,
        }
    }

    pub fn raise(resolve_type: ResolveType, expr: Option<Expr>) -> Expr {
        Expr::Raise(resolve_type, expr.map(Box::new))
    }

    /// The columns of a subquery that returns one row, each as its own expression.
    /// None when `self` is not such a subquery.
    /// Example: `(SELECT x, y FROM t)` gives one expression that reads `x` and one that reads `y`.
    pub fn row_subquery_columns(&self) -> Option<impl ExactSizeIterator<Item = Expr> + '_> {
        let Expr::SubqueryResult {
            subquery_id,
            lhs,
            not_in,
            query_type:
                SubqueryType::RowValue {
                    result_reg_start,
                    num_regs,
                    column,
                    row_count_reg,
                },
        } = self
        else {
            return None;
        };
        Some((0..*num_regs).map(move |index| Expr::SubqueryResult {
            subquery_id: *subquery_id,
            lhs: lhs.clone(),
            not_in: *not_in,
            query_type: SubqueryType::RowValue {
                result_reg_start: *result_reg_start,
                num_regs: 1,
                column: column + index,
                row_count_reg: *row_count_reg,
            },
        }))
    }

    pub const fn can_be_null(&self) -> bool {
        // todo: better handling columns. Check sqlite3ExprCanBeNull
        match self {
            Expr::Literal(literal) => !matches!(
                literal,
                Literal::Numeric(_) | Literal::String(_) | Literal::Blob(_)
            ),
            _ => true,
        }
    }

    /// Whether SQLite's parser gives the expression the flag EP_HasFunc: the
    /// expression calls a function, also through an operator that the parser
    /// builds as a call, which LIKE, GLOB, MATCH, REGEXP, `->`, `->>` and
    /// CURRENT_TIME are. A node takes the flag of its operands, but only where
    /// the parser copies it: a COLLATE takes none of its operand
    /// (sqlite3ExprAddCollateToken), BETWEEN and the table of `x IN f(...)`
    /// take only the flag of their left operand, a row value only that of its
    /// first value, and a subquery none. SQLite keeps no node for parentheses.
    /// The FALSE of `x IN ()` and the TRUE of `x NOT IN ()` have the flag when
    /// SQLite keeps `x` (see [BoolSpelling::sqlite_keeps_operand]).
    pub fn calls_function_for_sqlite_parser(&self) -> bool {
        match self {
            Expr::FunctionCall { .. }
            | Expr::FunctionCallStar { .. }
            | Expr::Like { .. }
            | Expr::Literal(
                Literal::CurrentDate | Literal::CurrentTime | Literal::CurrentTimestamp,
            )
            | Expr::Binary(_, Operator::ArrowRight | Operator::ArrowRightShift, _)
            | Expr::AggregateOfEnclosingQuery { .. } => true,
            Expr::Literal(Literal::True(spelling) | Literal::False(spelling)) => {
                spelling.sqlite_keeps_operand()
            }
            Expr::Literal(
                Literal::Numeric(_)
                | Literal::String(_)
                | Literal::Blob(_)
                | Literal::Keyword(_)
                | Literal::Null,
            )
            | Expr::Collate(..)
            | Expr::Exists(_)
            | Expr::Subquery(_)
            | Expr::Id(_)
            | Expr::Name(_)
            | Expr::Qualified(..)
            | Expr::DoublyQualified(..)
            | Expr::Parameter(_)
            | Expr::Column { .. }
            | Expr::RowId { .. }
            | Expr::Register { .. }
            | Expr::Default => false,
            Expr::Parenthesized(exprs) => exprs
                .first()
                .is_some_and(|first| first.calls_function_for_sqlite_parser()),
            Expr::Between { lhs, .. } | Expr::InTable { lhs, .. } | Expr::InSelect { lhs, .. } => {
                lhs.calls_function_for_sqlite_parser()
            }
            Expr::Binary(lhs, _, rhs) => {
                lhs.calls_function_for_sqlite_parser() || rhs.calls_function_for_sqlite_parser()
            }
            Expr::Cast { expr, .. }
            | Expr::Unary(_, expr)
            | Expr::IsNull(expr)
            | Expr::NotNull(expr) => expr.calls_function_for_sqlite_parser(),
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => base
                .iter()
                .chain(when_then_pairs.iter().flat_map(|(when, then)| [when, then]))
                .chain(else_expr)
                .any(|expr| expr.calls_function_for_sqlite_parser()),
            Expr::InList { lhs, rhs, .. } => {
                lhs.calls_function_for_sqlite_parser()
                    || rhs
                        .iter()
                        .any(|expr| expr.calls_function_for_sqlite_parser())
            }
            Expr::MergedColumn(exprs) => exprs
                .iter()
                .any(|expr| expr.calls_function_for_sqlite_parser()),
            Expr::Raise(_, expr) | Expr::SubqueryResult { lhs: expr, .. } => expr
                .as_ref()
                .is_some_and(|expr| expr.calls_function_for_sqlite_parser()),
            Expr::Unresolved(unresolved) => {
                let mut calls = false;
                unresolved
                    .for_each_child(&mut |child| calls |= child.calls_function_for_sqlite_parser());
                calls
            }
            Expr::Typed(typed) => {
                let mut calls = false;
                typed
                    .for_each_child(&mut |child| calls |= child.calls_function_for_sqlite_parser());
                calls
            }
        }
    }
}

/// SQL literal
#[derive(Clone, Default, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Literal {
    /// Number
    Numeric(String),
    /// String
    // TODO Check that string is already quoted and correctly escaped
    String(String),
    /// BLOB
    // TODO Check that string is valid (only hexa)
    Blob(String),
    /// Keyword
    Keyword(String),
    #[default]
    /// `NULL`
    Null,
    /// `TRUE` - SQLite boolean literal (equivalent to 1 but semantically distinct for IS TRUE)
    True(BoolSpelling),
    /// `FALSE` - SQLite boolean literal (equivalent to 0 but semantically distinct for IS FALSE)
    False(BoolSpelling),
    /// `CURRENT_DATE`
    CurrentDate,
    /// `CURRENT_TIME`
    CurrentTime,
    /// `CURRENT_TIMESTAMP`
    CurrentTimestamp,
}

impl Literal {
    /// Whether the literal can have a different value in another statement.
    /// Such a literal has one value while a statement runs, so it is not a
    /// constant of the database, but two uses of it in one statement agree.
    /// The value of a keyword comes from the dialect, so a keyword is such a
    /// literal.
    pub const fn varies_between_statements(&self) -> bool {
        match self {
            Self::CurrentDate | Self::CurrentTime | Self::CurrentTimestamp | Self::Keyword(_) => {
                true
            }
            Self::Numeric(_)
            | Self::String(_)
            | Self::Blob(_)
            | Self::Null
            | Self::True(_)
            | Self::False(_) => false,
        }
    }
}

/// The spelling of a `TRUE` or `FALSE` literal: which of its letters are
/// lowercase. SQLite keeps the text of such a literal, and two of them are the
/// same expression only when their texts are the same (sqlite3ExprCompare).
/// So `TRUE` is not `true`, and the `false` that SQLite's parser builds for
/// `x IN ()` is not `FALSE`. Turso compares the spelling only where a
/// compound ORDER BY term finds its result column (see [Self::same_spelling]).
///
/// It also marks a literal that the parser built for `x IN ()` or `x NOT IN
/// ()` (see [Self::is_of_empty_in_list]), and such a literal whose `x`
/// SQLite keeps (see [Self::sqlite_keeps_operand]).
///
/// Equality and the hash ignore the spelling and the mark of `x IN ()`. So `==`
/// of two expressions takes `TRUE` and `true` as the same literal, as on main,
/// also where a query looks up an aggregate, a GROUP BY term or a window. They
/// compare the mark of an `x` that SQLite keeps: such a literal is SQLite's
/// `false AND x` or `true OR x`, which an IS compares as a value and not as the
/// keyword (see [Self::sqlite_keeps_operand]). So `b IS (FALSE)` and `b IS
/// (abs(a) IN ())` are not the same expression, and two windows that differ
/// only in them stay apart.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct BoolSpelling(u8);

impl PartialEq for BoolSpelling {
    fn eq(&self, other: &Self) -> bool {
        self.sqlite_keeps_operand() == other.sqlite_keeps_operand()
    }
}

impl Eq for BoolSpelling {}

impl std::hash::Hash for BoolSpelling {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.sqlite_keeps_operand().hash(state);
    }
}

impl BoolSpelling {
    /// Each letter in uppercase, as in `TRUE` and `FALSE`.
    pub const UPPERCASE: Self = Self(0);

    /// The number of the bits of the letters, which are the bits below the
    /// marks: `false` has five letters.
    const LETTERS: usize = 5;

    /// The bit that marks a literal of `x IN ()` or `x NOT IN ()` whose `x`
    /// SQLite keeps, see [Self::sqlite_keeps_operand].
    const KEPT_OPERAND: u8 = 1 << 6;

    /// The bit that marks a literal of `x IN ()` or `x NOT IN ()`.
    const EMPTY_IN_LIST: u8 = 1 << 7;

    /// The spelling of `word`, which is `true` or `false` in any case. Bit `i`
    /// is set when letter `i` is lowercase.
    pub fn of(word: &[u8]) -> Self {
        Self(
            word.iter()
                .take(Self::LETTERS)
                .enumerate()
                .fold(0, |lowercase, (index, &byte)| {
                    if byte.is_ascii_lowercase() {
                        lowercase | 1 << index
                    } else {
                        lowercase
                    }
                }),
        )
    }

    /// The spelling that SQLite's parser gives to the FALSE of `x IN ()` and
    /// the TRUE of `x NOT IN ()`, which is `word` in lowercase, with the mark
    /// of such a literal. `keeps_operand` says whether SQLite keeps `x`, see
    /// [Self::sqlite_keeps_operand].
    pub fn of_empty_in_list(word: &[u8], keeps_operand: bool) -> Self {
        let kept = if keeps_operand { Self::KEPT_OPERAND } else { 0 };
        Self(Self::of(word).0 | Self::EMPTY_IN_LIST | kept)
    }

    /// Whether the parser built the literal for `x IN ()` or `x NOT IN ()`.
    /// Main built the number 0 or 1 for these, and wrote that number in the
    /// schema, so a comparison that ignores the spelling takes such a literal
    /// as that number. A literal written as `true` or `false` is not a
    /// number, as on main and in SQLite.
    pub fn is_of_empty_in_list(self) -> bool {
        self.0 & Self::EMPTY_IN_LIST != 0
    }

    /// Whether SQLite's parser keeps the operand `x` of the `x IN ()` or `x
    /// NOT IN ()` of this literal: it keeps an `x` that calls a function
    /// (EP_HasFunc, see [Expr::calls_function_for_sqlite_parser]), because
    /// the call can be an aggregate, and builds `false AND x` or `true OR x`.
    /// Turso's parser drops `x`, as main did, but keeps this mark, so that
    /// the literal calls a function for the rules of SQLite's parser.
    pub fn sqlite_keeps_operand(self) -> bool {
        self.0 & Self::KEPT_OPERAND != 0
    }

    /// Whether SQLite compares the two literals as the same expression: they
    /// have the same letters in lowercase, as SQLite compares their texts,
    /// and SQLite keeps the operand of the `x IN ()` of both or of neither,
    /// because `false AND x` is not `false`. The mark of `x IN ()` alone is
    /// no part of the text.
    pub fn same_spelling(self, other: Self) -> bool {
        self.text() == other.text()
    }

    fn text(self) -> u8 {
        self.0 & !Self::EMPTY_IN_LIST
    }

    /// `word`, which is `TRUE` or `FALSE`, in this spelling.
    fn spell(self, word: &str) -> String {
        word.bytes()
            .enumerate()
            .map(|(index, byte)| {
                if index < Self::LETTERS && self.0 & 1 << index != 0 {
                    byte.to_ascii_lowercase() as char
                } else {
                    byte.to_ascii_uppercase() as char
                }
            })
            .collect()
    }
}

pub fn blob_literal_hex(blob: &str) -> &str {
    debug_assert!(blob.len() >= 3);
    debug_assert!(matches!(blob.as_bytes()[0], b'x' | b'X'));
    debug_assert_eq!(blob.as_bytes()[1], b'\'');
    debug_assert_eq!(blob.as_bytes()[blob.len() - 1], b'\'');
    &blob[2..blob.len() - 1]
}

/// Decodes the hex digits of a blob literal such as `X'0102'` into the bytes
/// they stand for. The parser has already checked that the literal is valid hex.
pub fn blob_literal_bytes(blob: &str) -> impl Iterator<Item = u8> + '_ {
    blob_literal_hex(blob)
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let hex_byte = std::str::from_utf8(pair).expect("parser validated hex string");
            u8::from_str_radix(hex_byte, 16).expect("parser validated hex digit")
        })
}

/// Textual comparison operator in an expression
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum LikeOperator {
    /// `GLOB`
    Glob,
    /// `LIKE`
    Like,
    /// `MATCH`
    Match,
    /// `REGEXP`
    Regexp,
}

/// SQL operators
#[derive(Copy, Clone, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Operator {
    /// `+`
    Add,
    /// `AND`
    And,
    /// `->`
    ArrowRight,
    /// `->>`
    ArrowRightShift,
    /// `&`
    BitwiseAnd,
    /// `|`
    BitwiseOr,
    /// `~`
    BitwiseNot,
    /// String concatenation (`||`)
    Concat,
    /// `=` or `==`
    Equals,
    /// `/`
    Divide,
    /// `>`
    Greater,
    /// `>=`
    GreaterEquals,
    /// `IS`
    Is,
    /// `IS NOT`
    IsNot,
    /// `<<`
    LeftShift,
    /// `<`
    Less,
    /// `<=`
    LessEquals,
    /// `%`
    Modulus,
    /// `*`
    Multiply,
    /// `!=` or `<>`
    NotEquals,
    /// `OR`
    Or,
    /// `>>`
    RightShift,
    /// `-`
    Subtract,
}

impl Operator {
    /// returns whether order of operations can be ignored
    pub const fn is_commutative(&self) -> bool {
        matches!(
            self,
            Operator::Add
                | Operator::Multiply
                | Operator::BitwiseAnd
                | Operator::BitwiseOr
                | Operator::Equals
                | Operator::NotEquals
        )
    }

    /// Returns true if this operator is a comparison operator that may need affinity conversion
    pub const fn is_comparison(&self) -> bool {
        matches!(
            self,
            Self::Equals
                | Self::NotEquals
                | Self::Less
                | Self::LessEquals
                | Self::Greater
                | Self::GreaterEquals
                | Self::Is
                | Self::IsNot
        )
    }
}

/// Unary operators
#[derive(Copy, Clone, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum UnaryOperator {
    /// bitwise negation (`~`)
    BitwiseNot,
    /// negative-sign
    Negative,
    /// `NOT`
    Not,
    /// positive-sign
    Positive,
}

/// `SELECT` statement
// https://sqlite.org/lang_select.html
// https://sqlite.org/syntax/factored-select-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Select {
    /// CTE
    pub with: Option<With>,
    /// body
    pub body: SelectBody,
    /// `ORDER BY`
    pub order_by: Vec<SortedColumn>, // ORDER BY term does not match any column in the result set
    /// `LIMIT`
    pub limit: Option<Limit>,
}

/// `SELECT` body
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SelectBody {
    /// first select
    pub select: OneSelect,
    /// compounds
    pub compounds: Vec<CompoundSelect>,
}

/// Compound select
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CompoundSelect {
    /// operator
    pub operator: CompoundOperator,
    /// select
    pub select: OneSelect,
}

/// Compound operators
// https://sqlite.org/syntax/compound-operator.html
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CompoundOperator {
    /// `UNION`
    Union,
    /// `UNION ALL`
    UnionAll,
    /// `EXCEPT`
    Except,
    /// `INTERSECT`
    Intersect,
}

/// `SELECT` core
// https://sqlite.org/syntax/select-core.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum OneSelect {
    /// `SELECT`
    Select {
        /// `DISTINCT`
        distinctness: Option<SelectDistinctness>,
        /// columns
        columns: Vec<ResultColumn>,
        /// `FROM` clause
        from: Option<FromClause>,
        /// `WHERE` clause
        where_clause: Option<Box<Expr>>,
        /// `GROUP BY`
        group_by: Option<GroupBy>,
        /// `WINDOW` definition
        window_clause: Vec<WindowDef>,
    },
    /// `VALUES`
    Values(Vec<Vec<Box<Expr>>>),
}

/// `SELECT` ... `FROM` clause
// https://sqlite.org/syntax/join-clause.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FromClause {
    /// table
    pub select: Box<SelectTable>, // FIXME mandatory
    /// `JOIN`ed tabled
    pub joins: Vec<JoinedSelectTable>,
}

/// Distinctness of the arguments of a function call
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Distinctness {
    /// `DISTINCT`
    Distinct,
    /// `ALL`
    All,
}

/// `SELECT` distinctness
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SelectDistinctness {
    /// `DISTINCT`
    Distinct,
    /// `ALL`
    All,
    /// `DISTINCT ON (exprs)`: the first row of each group of rows where the expressions are equal
    DistinctOn(Vec<Box<Expr>>),
}

impl SelectDistinctness {
    /// The expressions of `DISTINCT ON`; none for `DISTINCT` and `ALL`.
    pub fn exprs(&self) -> &[Box<Expr>] {
        match self {
            Self::DistinctOn(exprs) => exprs,
            Self::Distinct | Self::All => &[],
        }
    }

    /// The expressions of `DISTINCT ON`; none for `DISTINCT` and `ALL`.
    pub fn exprs_mut(&mut self) -> &mut [Box<Expr>] {
        match self {
            Self::DistinctOn(exprs) => exprs,
            Self::Distinct | Self::All => &mut [],
        }
    }
}

/// `SELECT` or `RETURNING` result column
// https://sqlite.org/syntax/result-column.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ResultColumn {
    /// expression
    Expr(Box<Expr>, Option<As>),
    /// `*`
    Star,
    /// table name.`*`
    TableStar(Name),
}

/// Alias
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum As {
    /// `AS`
    As(Name),
    /// no `AS`
    Elided(Name), // FIXME Ids
    /// Implicit column name from original SQL text (not serialized to SQL).
    /// Used to preserve the original expression text as the column name
    /// for unaliased expressions, matching SQLite behavior.
    ImplicitColumnName(Name),
    /// The name, as written, of a column reference that a rewrite replaced
    /// before planning, such as a trigger's `NEW.x` or `OLD.x` (not
    /// serialized to SQL). A FROM subquery or a CTE names its column by it,
    /// as it names a column reference by its name as written. It is not an
    /// alias: ORDER BY terms do not match it.
    ReplacedColumnName(Name),
}

impl As {
    /// Returns the inner `Name` regardless of variant.
    pub fn name(&self) -> &Name {
        match self {
            As::As(name)
            | As::Elided(name)
            | As::ImplicitColumnName(name)
            | As::ReplacedColumnName(name) => name,
        }
    }

    /// Returns `true` if this is a user-provided alias (`AS foo` or elided `foo`),
    /// not a system-generated implicit column name.
    pub fn is_explicit(&self) -> bool {
        matches!(self, As::As(_) | As::Elided(_))
    }
}

/// `JOIN` clause
// https://sqlite.org/syntax/join-clause.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JoinedSelectTable {
    /// operator
    pub operator: JoinOperator,
    /// table
    pub table: Box<SelectTable>,
    /// constraint
    pub constraint: Option<JoinConstraint>,
}

/// Table or subquery
// https://sqlite.org/syntax/table-or-subquery.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SelectTable {
    /// table
    Table(QualifiedName, Option<As>, Option<Indexed>),
    /// table function call. The last field has what PostgreSQL writes
    /// after the call besides the alias. The SQLite parser writes None.
    TableCall(
        QualifiedName,
        Vec<Box<Expr>>,
        Option<As>,
        Option<Box<TableCallColumns>>,
    ),
    /// `SELECT` subquery
    Select {
        select: Select,
        alias: Option<As>,
        lateral: bool,
        /// The subquery is an input of a set operation, written as a subquery because it has
        /// its own ORDER BY, LIMIT, OFFSET or WITH. The SQLite parser writes false.
        set_operation_input: bool,
    },
    /// subquery
    Sub(FromClause, Option<As>),
}

/// The clauses of a function in FROM that name or add its columns
/// (PostgreSQL's RangeFunction).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TableCallColumns {
    /// `WITH ORDINALITY`: one more column, the number of the row.
    pub ordinality: bool,
    /// The column alias list `AS t(a, b)`.
    pub aliases: Vec<Name>,
    /// The column definition list `AS t(a int, b text)`, for a function that
    /// returns `record`.
    pub definitions: Vec<ColumnDefinition>,
}

/// Join operators
// https://sqlite.org/syntax/join-operator.html
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JoinOperator {
    /// `,`
    Comma,
    /// `JOIN`
    TypedJoin(Option<JoinType>),
}

// https://github.com/sqlite/sqlite/blob/80511f32f7e71062026edd471913ef0455563964/src/select.c#L197-L257
bitflags::bitflags! {
    /// `JOIN` types
    #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
    #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
    pub struct JoinType: u8 {
        /// `INNER`
        const INNER   = 0x01;
        /// `CROSS` => INNER|CROSS
        const CROSS   = 0x02;
        /// `NATURAL`
        const NATURAL = 0x04;
        /// `LEFT` => LEFT|OUTER
        const LEFT    = 0x08;
        /// `RIGHT` => RIGHT|OUTER
        const RIGHT   = 0x10;
        /// `OUTER`
        const OUTER   = 0x20;
    }
}

/// `JOIN` constraint
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JoinConstraint {
    /// `ON`
    On(Box<Expr>),
    /// `USING`: col names
    Using(Vec<Name>),
}

/// `GROUP BY`
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GroupBy {
    /// expressions
    pub exprs: Vec<Box<Expr>>,
    /// `HAVING`
    pub having: Option<Box<Expr>>, // HAVING clause on a non-aggregate query
}

/// The text of a [Name]. Most names are short, thus the text of a name of up
/// to 24 bytes stays inline, and the parse of the name makes no allocation. A
/// `CompactString` takes 24 bytes, as a `String` does.
type NameText = compact_str::CompactString;

/// identifier or string or `CROSS` or `FULL` or `INNER` or `LEFT` or `NATURAL` or `OUTER` or `RIGHT`.
///
/// Two Names are equal if they refer to the same identifier, regardless of
/// quoting style (e.g. `ABORT` and `"ABORT"` are the same identifier).
#[derive(Clone, Eq)]
pub struct Name {
    quote: Option<char>,
    value: NameText,
}

impl std::fmt::Debug for Name {
    /// The output of a derived `Debug` with a `String` value.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Name")
            .field("quote", &self.quote)
            .field("value", &self.as_str())
            .finish()
    }
}

impl PartialEq for Name {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl std::hash::Hash for Name {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for Name {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Name {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct NameVisitor;
        impl<'de> serde::de::Visitor<'de> for NameVisitor {
            type Value = Name;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(Name::from_bytes(v.as_bytes()))
            }
        }
        deserializer.deserialize_str(NameVisitor)
    }
}

impl Name {
    /// Create name which will have exactly the value of given string
    /// (e.g. if s = "\"str\"" - the name value will contain quotes and translation to SQL will give us """str""")
    pub fn exact(s: String) -> Self {
        Self {
            value: NameText::from(s),
            quote: None,
        }
    }
    /// As [Name::exact], from a copy of `s`. The copy of a name of up to 24
    /// bytes stays inline, thus it makes no allocation. [Name::exact] takes
    /// the buffer of a long String, and copies a short one and frees it.
    pub fn exact_str(s: &str) -> Self {
        Self {
            value: NameText::new(s),
            quote: None,
        }
    }
    /// Parse name from the bytes (e.g. handle quoting and handle escaped quotes)
    pub fn from_bytes(s: &[u8]) -> Self {
        Self::from_string(unsafe { std::str::from_utf8_unchecked(s) })
    }
    pub const fn empty() -> Self {
        Self {
            value: NameText::const_new(""),
            quote: None,
        }
    }
    /// Parse name from the string (e.g. handle quoting and handle escaped quotes)
    pub fn from_string(s: impl AsRef<str>) -> Self {
        let s = s.as_ref();
        let bytes = s.as_bytes();

        if s.is_empty() {
            return Name::empty();
        }

        if matches!(bytes[0], b'"' | b'\'' | b'`') {
            assert!(s.len() >= 2);
            assert!(bytes[bytes.len() - 1] == bytes[0]);
            let quote = bytes[0] as char;
            let inner = &s[1..s.len() - 1];
            // A doubled quote stands for one quote. A name without one is
            // copied as it is, without a String for the replace.
            let doubled = [bytes[0]; 2];
            let doubled = std::str::from_utf8(&doubled).expect("a quote is ASCII");
            let value = if inner.contains(doubled) {
                NameText::from(inner.replace(doubled, &doubled[..1]))
            } else {
                NameText::new(inner)
            };
            Name {
                value,
                quote: Some(quote),
            }
        } else if bytes[0] == b'[' {
            assert!(s.len() >= 2);
            assert!(bytes[bytes.len() - 1] == b']');
            Name {
                value: NameText::new(&s[1..s.len() - 1]),
                quote: Some('['),
            }
        } else {
            Name {
                value: NameText::new(s),
                quote: None,
            }
        }
    }

    /// Return string value of the name
    pub fn as_str(&self) -> &str {
        self.value.as_str()
    }

    /// Return the string value of the name. A name of more than 24 bytes
    /// gives its buffer without a copy.
    pub fn into_string(self) -> String {
        self.value.into_string()
    }

    /// Return the string value of the name without a copy. A name of up to
    /// 24 bytes stays inline.
    pub fn into_compact_string(self) -> compact_str::CompactString {
        self.value
    }

    /// Convert value to the string literal (e.g. single-quoted string with escaped single quotes)
    pub fn as_literal(&self) -> String {
        format!("'{}'", self.as_str().replace("'", "''"))
    }

    /// Convert value to the name string (e.g. double-quoted string with escaped double quotes)
    pub fn as_ident(&self) -> String {
        // let's keep original quotes if they were set
        // (parser.rs tests validates that behaviour)
        let text = self.as_str();
        if self.quote == Some('[') {
            // A `]` cannot be escaped inside a bracket-quoted identifier, so
            // fall back to double quotes when the name contains one.
            if !text.contains(']') {
                return format!("[{text}]");
            }
            return format!("\"{}\"", text.replace('"', "\"\""));
        }
        if let Some(quote) = self.quote {
            let single = quote.to_string();
            let double = single.clone() + &single;
            return quote.to_string()
                + text.replace(&single, &double).as_str()
                + quote.to_string().as_str();
        }
        let value = text.as_bytes();
        let safe_char = |&c: &u8| c.is_ascii_alphanumeric() || c == b'_';
        let starts_with_digit = value.first().is_some_and(|c| c.is_ascii_digit());
        if !value.is_empty()
            && !starts_with_digit
            && value.iter().all(safe_char)
            && !is_quotable_keyword(value)
        {
            text.to_string()
        } else {
            format!("\"{}\"", text.replace("\"", "\"\""))
        }
    }

    /// Checks if a name represents a quoted string that should get fallback behavior
    /// Need to detect legacy conversion of double quoted keywords to string literals
    /// (see <https://sqlite.org/lang_keywords.html>)
    ///
    /// Also, used to detect string literals in PRAGMA cases
    pub fn quoted_with(&self, quote: char) -> bool {
        self.quote == Some(quote)
    }

    pub const fn quoted(&self) -> bool {
        self.quote.is_some()
    }
}

/// The declared types of a function that `CREATE FUNCTION` makes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FunctionTypes {
    /// The type of each parameter, in order.
    pub parameters: Vec<DialectType>,
    /// The type of the result.
    pub result: DialectType,
}

/// A function that `DROP FUNCTION` names.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FunctionSignature {
    /// The function's name, with the schema that the statement names.
    pub name: QualifiedName,
    /// The types of the parameters, as the statement names them, or None
    /// when the statement lists none, as in `DROP FUNCTION f`.
    pub argument_types: Option<Vec<String>>,
}

/// Qualified name
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct QualifiedName {
    /// namespace of the object: in SQLite, the name of a database (`main`,
    /// `temp` or an attached database)
    pub namespace: Option<Name>,
    /// object name
    pub name: Name,
    /// alias
    pub alias: Option<Name>, // FIXME restrict alias usage (fullname vs xfullname)
}

impl QualifiedName {
    /// Constructor
    pub const fn single(name: Name) -> Self {
        Self {
            namespace: None,
            name,
            alias: None,
        }
    }
    /// Constructor
    pub const fn fullname(namespace: Name, name: Name) -> Self {
        Self {
            namespace: Some(namespace),
            name,
            alias: None,
        }
    }
    /// Constructor
    pub const fn xfullname(namespace: Name, name: Name, alias: Name) -> Self {
        Self {
            namespace: Some(namespace),
            name,
            alias: Some(alias),
        }
    }
    /// Constructor
    pub const fn alias(name: Name, alias: Name) -> Self {
        Self {
            namespace: None,
            name,
            alias: Some(alias),
        }
    }

    /// The alias, or the name when there is no alias. A text of up to 24
    /// bytes stays inline.
    pub fn identifier(&self) -> compact_str::CompactString {
        self.alias.as_ref().unwrap_or(&self.name).as_str().into()
    }
}

/// `ALTER TABLE` body
// https://sqlite.org/lang_altertable.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AlterTableBody {
    /// `RENAME TO`: new table name
    RenameTo(Name),
    /// `ADD COLUMN`
    AddColumn(ColumnDefinition), // TODO distinction between ADD and ADD COLUMN
    /// `ALTER COLUMN`
    AlterColumn { old: Name, new: ColumnDefinition },
    /// `ALTER COLUMN ... SET/DROP DEFAULT` or `SET/DROP NOT NULL`: the column keeps the rest
    /// of its definition. Not SQLite syntax; a frontend translates its own ALTER COLUMN into
    /// this, and refuses a default that no column can have.
    ChangeColumn { column: Name, change: ColumnChange },
    /// `RENAME COLUMN`
    RenameColumn {
        /// old name
        old: Name,
        /// new name
        new: Name,
    },
    /// `DROP COLUMN`
    DropColumn(Name), // TODO distinction between DROP and DROP COLUMN
    /// `ADD [CONSTRAINT name] constraint`: a new table constraint. A frontend
    /// translates its own ADD CONSTRAINT into this.
    AddConstraint(NamedTableConstraint),
    /// `OWNER TO`: the relation's new owning role. Not SQLite syntax; a
    /// frontend with roles translates its own OWNER TO into this.
    OwnerTo {
        /// The relation kind the statement names: `ALTER TABLE`,
        /// `ALTER VIEW` and so on.
        kind: RelationKind,
        role: RoleSpec,
        /// `IF EXISTS`: a missing relation is not an error.
        if_exists: bool,
    },
    /// `ENABLE ROW LEVEL SECURITY`
    EnableRowSecurity,
    /// `DISABLE ROW LEVEL SECURITY`
    DisableRowSecurity,
}

/// The change of [`AlterTableBody::ChangeColumn`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ColumnChange {
    SetDefault(Box<Expr>),
    DropDefault,
    SetNotNull,
    DropNotNull,
}

/// What kind of relation a schema object is. `ALTER ... OWNER TO` names
/// one, and the engine's schema lists its relations by it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RelationKind {
    Table,
    View,
    MaterializedView,
    Sequence,
    Index,
}

impl RelationKind {
    /// The kind in words, such as `table` or `materialized view`.
    pub fn name(self) -> &'static str {
        match self {
            RelationKind::Table => "table",
            RelationKind::View => "view",
            RelationKind::MaterializedView => "materialized view",
            RelationKind::Sequence => "sequence",
            RelationKind::Index => "index",
        }
    }

    /// The kind as an error message names it, such as `a table` or `an index`.
    pub fn with_article(self) -> &'static str {
        match self {
            RelationKind::Table => "a table",
            RelationKind::View => "a view",
            RelationKind::MaterializedView => "a materialized view",
            RelationKind::Sequence => "a sequence",
            RelationKind::Index => "an index",
        }
    }
}

/// A role named in DDL, like PostgreSQL's RoleSpec.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RoleSpec {
    /// A role by name.
    Name(String),
    /// `CURRENT_ROLE` and `CURRENT_USER`: the role the session runs as now.
    CurrentRole,
    /// `SESSION_USER`: the role the session logged in as.
    SessionUser,
}

/// The options of `CREATE ROLE`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RoleOptions {
    /// `INHERIT`: the role uses the privileges of the roles it is a member
    /// of without `SET ROLE`
    pub inherit: bool,
    /// `BYPASSRLS`: row-level security does not limit the role
    pub bypassrls: bool,
}

impl Default for RoleOptions {
    /// The options of a `CREATE ROLE` that gives none.
    fn default() -> Self {
        Self {
            inherit: true,
            bypassrls: false,
        }
    }
}

/// `GRANT objects TO grantees`, or `REVOKE objects FROM grantees` when
/// `revoke` is set.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Grant {
    pub revoke: bool,
    pub objects: GrantObjects,
    pub grantees: Vec<Grantee>,
}

/// What a `GRANT` gives or a `REVOKE` takes away.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum GrantObjects {
    /// `privileges ON relations`. The relations are named one by one: a
    /// frontend expands a form like `ALL TABLES IN SCHEMA` before it builds
    /// this.
    Relations {
        privileges: Vec<AccessPrivilege>,
        /// Whether the statement grants on `SEQUENCE`s rather than on
        /// tables, which names any relation.
        on_sequences: bool,
        relations: Vec<QualifiedName>,
    },
    /// `privileges ON SCHEMA schemas`.
    Schemas {
        privileges: Vec<Privilege>,
        schemas: Vec<Name>,
    },
    /// `roles`: each grantee becomes a member of each of the roles, which
    /// are named.
    Roles(Vec<String>),
}

/// A privilege of a `GRANT` or `REVOKE` on relations, with the columns that
/// it is on, such as `SELECT (a, b)`: PostgreSQL's `AccessPriv`. Without
/// columns, as in `SELECT`, it is on the whole of each relation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AccessPrivilege {
    pub privilege: Privilege,
    pub columns: Vec<Name>,
}

impl From<Privilege> for AccessPrivilege {
    /// `privilege` on the whole of each relation.
    fn from(privilege: Privilege) -> Self {
        Self {
            privilege,
            columns: Vec::new(),
        }
    }
}

/// A privilege on a relation or a schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Privilege {
    Select,
    Insert,
    Update,
    Delete,
    Truncate,
    References,
    Trigger,
    Maintain,
    Usage,
    /// `CREATE`, which a schema has.
    Create,
    /// `ALL [PRIVILEGES]`: every privilege that the kind of object has.
    All,
}

/// Whom a `GRANT` gives privileges to, whom a `REVOKE` takes them from, or
/// whom a policy applies to.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Grantee {
    /// `PUBLIC`: every role.
    Public,
    Role(RoleSpec),
}

/// `CREATE POLICY`: which rows of a table the roles it applies to may access.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CreatePolicy {
    /// policy name
    pub policy_name: Name,
    /// table the policy belongs to
    pub tbl_name: QualifiedName,
    /// `AS PERMISSIVE` (true) or `AS RESTRICTIVE` (false)
    pub permissive: bool,
    /// `FOR` command
    pub command: PolicyCommand,
    /// `TO` roles
    pub roles: Vec<Grantee>,
    /// `USING`: which existing rows the policy lets the roles access
    pub using_expr: Option<Box<Expr>>,
    /// `WITH CHECK`: which new rows the policy lets the roles write
    pub check_expr: Option<Box<Expr>>,
    /// `using_expr` as the statement wrote it, in the SQL of the frontend
    /// that parsed it, for catalogs that show the condition in that SQL
    pub using_sql: Option<String>,
    /// `check_expr` as the statement wrote it, like `using_sql`
    pub check_sql: Option<String>,
}

/// The command a policy applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PolicyCommand {
    /// `FOR ALL`
    All,
    /// `FOR SELECT`
    Select,
    /// `FOR INSERT`
    Insert,
    /// `FOR UPDATE`
    Update,
    /// `FOR DELETE`
    Delete,
}

/// `CREATE TABLE` body
// https://sqlite.org/lang_createtable.html
// https://sqlite.org/syntax/create-table-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CreateTableBody {
    /// columns and constraints
    ColumnsAndConstraints {
        /// table column definitions
        columns: Vec<ColumnDefinition>,
        /// table constraints
        constraints: Vec<NamedTableConstraint>,
        /// table options
        options: TableOptions,
    },
    /// `AS` select
    AsSelect(Select),
}

/// Table column definition
// https://sqlite.org/syntax/column-def.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ColumnDefinition {
    /// column name
    pub col_name: Name,
    /// column type
    pub col_type: Option<Type>,
    /// column constraints
    pub constraints: Vec<NamedColumnConstraint>,
}

impl ColumnDefinition {
    /// The kind of the column's `GENERATED ... AS IDENTITY` constraint, if it has one.
    pub fn identity_kind(&self) -> Option<IdentityKind> {
        self.constraints.iter().find_map(|c| match c.constraint {
            ColumnConstraint::Identity(kind) => Some(kind),
            _ => None,
        })
    }
}

/// Named column constraint
// https://sqlite.org/syntax/column-constraint.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NamedColumnConstraint {
    /// constraint name
    pub name: Option<Name>,
    /// constraint
    pub constraint: ColumnConstraint,
}

/// Column constraint
// https://sqlite.org/syntax/column-constraint.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "simulator", derive(strum::EnumDiscriminants))]
#[cfg_attr(
    feature = "simulator",
    strum_discriminants(derive(strum::VariantArray))
)]
pub enum ColumnConstraint {
    /// `PRIMARY KEY`
    PrimaryKey {
        /// `ASC` / `DESC`
        order: Option<SortOrder>,
        /// `ON CONFLICT` clause
        conflict_clause: Option<ResolveType>,
        /// `AUTOINCREMENT`
        auto_increment: bool,
    },
    /// `NULL`
    NotNull {
        /// `NOT`
        nullable: bool,
        /// `ON CONFLICT` clause
        conflict_clause: Option<ResolveType>,
    },
    /// `UNIQUE`
    Unique(Option<ResolveType>),
    /// `CHECK`
    Check {
        /// constraint expression
        expr: Box<Expr>,
        /// The text between the CHECK parens exactly as the user wrote it,
        /// whitespace-trimmed. SQLite reports an unnamed failed constraint
        /// with this text. `None` when the constraint did not come from this
        /// parser — the PostgreSQL frontend's translator builds these nodes
        /// from its own AST — or after an ALTER TABLE rewrite changed the
        /// expression out from under the captured text.
        source: Option<String>,
    },
    /// `DEFAULT`
    Default(Box<Expr>),
    /// `COLLATE`
    Collate {
        /// collation name
        collation_name: Name, // FIXME Ids
    },
    /// `REFERENCES` foreign-key clause
    ForeignKey {
        /// clause
        clause: ForeignKeyClause,
        /// `DEFERRABLE`
        defer_clause: Option<DeferSubclause>,
    },
    /// `GENERATED`
    Generated {
        /// Whether the constraint includes `GENERATED ALWAYS`.
        generated_always: bool,
        /// expression
        expr: Box<Expr>,
        /// `STORED` / `VIRTUAL`
        typ: Option<GeneratedColumnType>,
    },
    /// `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY` — emitted by the PostgreSQL
    /// translator alongside `Default(nextval(...))` and `NotNull` constraints.
    /// Not printed in SQL; stored table SQL lists these columns in a comment.
    Identity(IdentityKind),
}

/// Whether an identity column accepts values other than DEFAULT.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IdentityKind {
    /// `GENERATED ALWAYS AS IDENTITY`: only DEFAULT is accepted.
    Always,
    /// `GENERATED BY DEFAULT AS IDENTITY`: any value is accepted.
    ByDefault,
}

/// Generated column type
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum GeneratedColumnType {
    /// `STORED`
    Stored,
    /// `VIRTUAL`
    Virtual,
}

/// Named table constraint
// https://sqlite.org/syntax/table-constraint.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NamedTableConstraint {
    /// constraint name
    pub name: Option<Name>,
    /// constraint
    pub constraint: TableConstraint,
}

/// Table constraint
// https://sqlite.org/syntax/table-constraint.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TableConstraint {
    /// `PRIMARY KEY`
    PrimaryKey {
        /// columns
        columns: Vec<SortedColumn>,
        /// `AUTOINCREMENT`
        auto_increment: bool,
        /// `ON CONFLICT` clause
        conflict_clause: Option<ResolveType>,
    },
    /// `UNIQUE`
    Unique {
        /// columns
        columns: Vec<SortedColumn>,
        /// `ON CONFLICT` clause
        conflict_clause: Option<ResolveType>,
    },
    /// `CHECK`
    Check {
        /// constraint expression
        expr: Box<Expr>,
        /// The text between the CHECK parens exactly as the user wrote it,
        /// whitespace-trimmed. SQLite reports an unnamed failed constraint
        /// with this text. `None` when the constraint did not come from this
        /// parser — the PostgreSQL frontend's translator builds these nodes
        /// from its own AST — or after an ALTER TABLE rewrite changed the
        /// expression out from under the captured text.
        source: Option<String>,
    },
    /// `FOREIGN KEY`
    ForeignKey {
        /// columns
        columns: Vec<IndexedColumn>,
        /// `REFERENCES`
        clause: ForeignKeyClause,
        /// `DEFERRABLE`
        defer_clause: Option<DeferSubclause>,
    },
}

/// `CREATE TABLE` options with preserved original text
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TableOptions {
    /// Original text for WITHOUT ROWID option (e.g., "WITHOUT ROWID", "without rowid", "WiThOuT rOwId")
    pub without_rowid_text: Option<String>,
    /// Original text for STRICT option (e.g., "STRICT", "strict", "StRiCt")
    pub strict_text: Option<String>,
}

impl TableOptions {
    /// Create empty table options
    pub fn empty() -> Self {
        Self {
            without_rowid_text: None,
            strict_text: None,
        }
    }

    /// Check if table has WITHOUT ROWID option
    pub fn contains_without_rowid(&self) -> bool {
        self.without_rowid_text.is_some()
    }

    /// Check if table has STRICT option
    pub fn contains_strict(&self) -> bool {
        self.strict_text.is_some()
    }

    /// For backward compatibility with bitflags interface
    pub fn contains(&self, flag: TableOptionsFlag) -> bool {
        match flag {
            TableOptionsFlag::WithoutRowid => self.contains_without_rowid(),
            TableOptionsFlag::Strict => self.contains_strict(),
        }
    }
}

/// Flags for table options (used for backward compatibility)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableOptionsFlag {
    WithoutRowid,
    Strict,
}

/// Sort orders
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SortOrder {
    /// `ASC`
    Asc,
    /// `DESC`
    Desc,
}

/// `NULLS FIRST` or `NULLS LAST`
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NullsOrder {
    /// `NULLS FIRST`
    First,
    /// `NULLS LAST`
    Last,
}

impl NullsOrder {
    pub fn reverse(&self) -> Self {
        match self {
            NullsOrder::First => NullsOrder::Last,
            NullsOrder::Last => NullsOrder::First,
        }
    }

    pub fn default_for(order: SortOrder) -> Self {
        match order {
            SortOrder::Asc => NullsOrder::First,
            SortOrder::Desc => NullsOrder::Last,
        }
    }
}

/// `REFERENCES` clause
// https://sqlite.org/syntax/foreign-key-clause.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ForeignKeyClause {
    /// foreign table name
    pub tbl_name: Name,
    /// foreign table columns
    pub columns: Vec<IndexedColumn>,
    /// referential action(s) / deferrable option(s)
    pub args: Vec<RefArg>,
}

/// foreign-key reference args
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RefArg {
    /// `ON DELETE`
    OnDelete(RefAct),
    /// `ON INSERT`
    OnInsert(RefAct),
    /// `ON UPDATE`
    OnUpdate(RefAct),
    /// `MATCH`
    Match(Name),
}

/// foreign-key reference actions
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RefAct {
    /// `SET NULL`
    SetNull,
    /// `SET DEFAULT`
    SetDefault,
    /// `CASCADE`
    Cascade,
    /// `RESTRICT`
    Restrict,
    /// `NO ACTION`
    NoAction,
}

/// foreign-key defer clause
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeferSubclause {
    /// `DEFERRABLE`
    pub deferrable: bool,
    /// `INITIALLY` `DEFERRED` / `IMMEDIATE`
    pub init_deferred: Option<InitDeferredPred>,
}

/// `INITIALLY` `DEFERRED` / `IMMEDIATE`
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum InitDeferredPred {
    /// `INITIALLY DEFERRED`
    InitiallyDeferred,
    /// `INITIALLY IMMEDIATE`
    InitiallyImmediate, // default
}

/// Indexed column
// https://sqlite.org/syntax/indexed-column.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct IndexedColumn {
    /// column name
    pub col_name: Name,
    /// `COLLATE`
    pub collation_name: Option<Name>, // FIXME Ids
    /// `ORDER BY`
    pub order: Option<SortOrder>,
}

/// `INDEXED BY` / `NOT INDEXED`
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Indexed {
    /// `INDEXED BY`: idx name
    IndexedBy(Name),
    /// `NOT INDEXED`
    NotIndexed,
}

/// Sorted column
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SortedColumn {
    /// expression
    pub expr: Box<Expr>,
    /// `ASC` / `DESC`
    pub order: Option<SortOrder>,
    /// `NULLS FIRST` / `NULLS LAST`
    pub nulls: Option<NullsOrder>,
}

/// `LIMIT`
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Limit {
    /// count
    pub expr: Box<Expr>,
    /// `OFFSET`
    pub offset: Option<Box<Expr>>, // TODO distinction between LIMIT offset, count and LIMIT count OFFSET offset
}

/// `INSERT` body
// https://sqlite.org/lang_insert.html
// https://sqlite.org/syntax/insert-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[allow(clippy::large_enum_variant)]
pub enum InsertBody {
    /// `SELECT` or `VALUES`
    Select(Select, Option<Box<Upsert>>),
    /// `DEFAULT VALUES`
    DefaultValues,
}

/// `UPDATE ... SET`
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Set {
    /// column name(s)
    pub col_names: Vec<Name>,
    /// expression
    pub expr: Box<Expr>,
}

/// `PRAGMA` body
// https://sqlite.org/syntax/pragma-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PragmaBody {
    /// `=`
    Equals(PragmaValue),
    /// function call
    Call(PragmaValue),
}

/// `PRAGMA` value
// https://sqlite.org/syntax/pragma-value.html
pub type PragmaValue = Box<Expr>; // TODO

/// `PRAGMA` value
// https://sqlite.org/pragma.html
#[derive(Clone, Debug, PartialEq, Eq, EnumIter, EnumString, strum::Display)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PragmaName {
    /// Returns the application ID of the database file.
    ApplicationId,
    /// set the autovacuum mode
    AutoVacuum,
    /// turn automatic indexes on or off
    AutomaticIndex,
    /// set the busy_timeout (see <https://www.sqlite.org/pragma.html#pragma_busy_timeout>)
    BusyTimeout,
    /// `cache_size` pragma
    CacheSize,
    /// set the cache spill behavior
    CacheSpill,
    /// List the collating sequences defined for the connection
    CollationList,
    /// When ON, each INSERT, UPDATE and DELETE returns one row with the
    /// number of rows it changed.
    CountChanges,
    /// encryption cipher algorithm name for encrypted databases
    #[strum(serialize = "cipher")]
    #[cfg_attr(feature = "serde", serde(rename = "cipher"))]
    EncryptionCipher,
    /// Control fsync error retry behavior (0 = off/panic, 1 = on/retry)
    DataSyncRetry,
    /// List databases
    DatabaseList,
    /// Defer all foreign key checks until the transaction commits
    DeferForeignKeys,
    /// Encoding - only support utf8
    Encoding,
    /// Current free page count.
    FreelistCount,
    /// Enable or disable foreign key constraint enforcement
    ForeignKeys,
    /// Reports rows whose foreign key points at a missing parent row
    ForeignKeyCheck,
    /// Returns information about foreign keys declared by a table
    ForeignKeyList,
    /// Deprecated: control whether column names include table name prefix
    FullColumnNames,
    /// List all SQL functions known to the database connection
    FunctionList,
    /// Use F_FULLFSYNC instead of fsync on macOS (only supported on macOS)
    #[cfg(target_vendor = "apple")]
    Fullfsync,
    /// Enable or disable CHECK constraint enforcement
    IgnoreCheckConstraints,
    /// Run integrity check on the database file
    IntegrityCheck,
    /// `journal_mode` pragma
    JournalMode,
    /// `locking_mode` pragma
    LockingMode,
    /// Run a quick integrity check (skips expensive index consistency validation)
    QuickCheck,
    /// encryption key for encrypted databases, specified as hexadecimal string.
    #[strum(serialize = "hexkey")]
    #[cfg_attr(feature = "serde", serde(rename = "hexkey"))]
    EncryptionKey,
    /// Noop as per SQLite docs
    LegacyFileFormat,
    /// Set or get the maximum number of pages in the database file.
    MaxPageCount,
    /// `module_list` pragma
    /// `module_list` lists modules used by virtual tables.
    ModuleList,
    /// Return the total number of pages in the database file.
    PageCount,
    /// Return the page size of the database in bytes.
    PageSize,
    /// make connection query only
    QueryOnly,
    /// Returns schema version of the database file.
    SchemaVersion,
    /// Deprecated: control whether unaliased column names omit the table name prefix
    ShortColumnNames,
    /// Alias for `require_where` pragma, as an homage to MySQL (<https://dev.mysql.com/doc/refman/9.6/en/mysql-tips.html#safe-updates>)
    IAmADummy,
    /// Reject DELETE/UPDATE without WHERE clause
    RequireWhere,
    /// Control database synchronization mode (OFF | FULL | NORMAL | EXTRA)
    Synchronous,
    /// Control where temporary tables and indices are stored (DEFAULT=0, FILE=1, MEMORY=2)
    TempStore,
    /// returns information about the columns of an index
    IndexInfo,
    /// returns extended information about the columns of an index
    IndexXinfo,
    /// returns the list of indexes for a table
    IndexList,
    /// returns information about all tables and views
    TableList,
    /// returns information about the columns of a table
    TableInfo,
    /// returns extended information about the columns of a table
    ///
    /// The only differece from TableInfo is additional "hidden" column whose value signifies
    /// - a normal column (0)
    /// - a dynamic or stored generated column (2 or 3)
    /// - or a hidden column in a virtual table (1)
    TableXinfo,
    /// enable capture-changes logic for the connection (stable name)
    CaptureDataChangesConn,
    /// enable capture-changes logic for the connection (deprecated alias)
    UnstableCaptureDataChangesConn,
    /// Returns the user version of the database file.
    UserVersion,
    /// Sets or queries the number of WAL frames after which a commit runs an automatic checkpoint.
    WalAutocheckpoint,
    /// trigger a checkpoint to run on database(s) if WAL is enabled
    WalCheckpoint,
    /// Sets or queries the threshold (in bytes) at which MVCC triggers an automatic checkpoint.
    MvccCheckpointThreshold,
    /// Sets or queries the threshold (in newly inserted row versions since the
    /// last GC pass) at which MVCC runs an inline, non-blocking garbage
    /// collection pass on the commit path. -1 disables inline GC.
    MvccGcThreshold,
    /// Sets or queries whether concurrent MVCC commits batch their logical-log
    /// appends behind a single fsync.
    MvccGroupCommit,
    /// Sets or queries the number of visible FTS index segments a statement
    /// flush may leave behind before the write path merges them. 0 disables
    /// write-path merging.
    FtsMergeThreshold,
    /// List all available types (built-in and custom)
    ListTypes,
    /// Deprecated no-op: control whether callback is invoked for empty result sets
    EmptyResultCallbacks,
    /// VDBE opcode trace output
    VdbeTrace,
}

/// `CREATE TRIGGER` time
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TriggerTime {
    /// `BEFORE`
    Before, // default
    /// `AFTER`
    After,
    /// `INSTEAD OF`
    InsteadOf,
}

/// `CREATE TRIGGER` event
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TriggerEvent {
    /// `DELETE`
    Delete,
    /// `INSERT`
    Insert,
    /// `UPDATE`
    Update,
    /// `UPDATE OF`: col names
    UpdateOf(Vec<Name>),
}

/// `CREATE TRIGGER` command
// https://sqlite.org/lang_createtrigger.html
// https://sqlite.org/syntax/create-trigger-stmt.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TriggerCmd {
    /// `UPDATE`
    Update {
        /// `OR`
        or_conflict: Option<ResolveType>,
        /// table name
        tbl_name: Name,
        /// `SET` assignments
        sets: Vec<Set>,
        /// `FROM`
        from: Option<FromClause>,
        /// `WHERE` clause
        where_clause: Option<Box<Expr>>,
    },
    /// `INSERT`
    Insert {
        /// `OR`
        or_conflict: Option<ResolveType>,
        /// table name
        tbl_name: Name,
        /// `COLUMNS`
        col_names: Vec<Name>,
        /// `SELECT` or `VALUES`
        select: Select,
        /// `ON CONFLICT` clause
        upsert: Option<Box<Upsert>>,
        /// `RETURNING`
        returning: Vec<ResultColumn>,
    },
    /// `DELETE`
    Delete {
        /// table name
        tbl_name: Name,
        /// `WHERE` clause
        where_clause: Option<Box<Expr>>,
    },
    /// `SELECT`
    Select(Select),
}

/// Conflict resolution types
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ResolveType {
    /// `ROLLBACK`
    Rollback,
    /// `ABORT`
    Abort, // default
    /// `FAIL`
    Fail,
    /// `IGNORE`
    Ignore,
    /// `REPLACE`
    Replace,
}

impl ResolveType {
    /// Get the OE_XXX bit value
    pub fn bit_value(&self) -> usize {
        match self {
            ResolveType::Rollback => 1,
            ResolveType::Abort => 2,
            ResolveType::Fail => 3,
            ResolveType::Ignore => 4,
            ResolveType::Replace => 5,
        }
    }
}

/// `WITH` clause
// https://sqlite.org/lang_with.html
// https://sqlite.org/syntax/with-clause.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct With {
    /// `RECURSIVE`
    pub recursive: bool,
    /// CTEs
    pub ctes: Vec<CommonTableExpr>,
}

/// CTE materialization
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Materialized {
    /// No hint
    Any,
    /// `MATERIALIZED`
    Yes,
    /// `NOT MATERIALIZED`
    No,
}

/// CTE
// https://sqlite.org/syntax/common-table-expression.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CommonTableExpr {
    /// table name
    pub tbl_name: Name,
    /// table columns
    pub columns: Vec<IndexedColumn>, // check no duplicate
    /// `MATERIALIZED`
    pub materialized: Materialized,
    /// query
    pub select: Select,
}

/// The most dimensions an array type can have. A column stores its number of
/// dimensions in three bits.
pub const MAX_ARRAY_DIMENSIONS: u32 = 7;

/// Column type
// https://sqlite.org/syntax/type-name.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Type {
    /// The schema in a type name such as `s.mood`. Core does not read it.
    pub namespace: Option<String>,
    /// type name
    pub name: String, // TODO Validate: Ids+
    /// type size
    pub size: Option<TypeSize>,
    /// Number of array dimensions: 0 = scalar, 1 = `type[]`, 2 = `type[][]`, etc.
    pub array_dimensions: u32,
}

impl Type {
    /// Returns true when this type has at least one array dimension.
    pub fn is_array(&self) -> bool {
        self.array_dimensions > 0
    }
}

/// Column type size limit(s)
// https://sqlite.org/syntax/type-name.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TypeSize {
    /// maximum size
    MaxSize(Box<Expr>),
    /// precision
    TypeSize(Box<Expr>, Box<Expr>),
    /// Three or more modifiers, as in `numeric(1, 2, 3)`. Only the PostgreSQL parser writes
    /// them, because there a type's typmodin function decides how many modifiers it takes.
    Modifiers(Vec<Box<Expr>>),
}

/// Transaction types
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TransactionType {
    /// `DEFERRED`
    Deferred, // default
    /// `IMMEDIATE`
    Immediate,
    /// `EXCLUSIVE`
    Exclusive,
    /// `CONCURRENT`,
    Concurrent,
}

/// Transaction access mode (orthogonal to locking type).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AccessMode {
    ReadOnly,
    ReadWrite,
}

/// Upsert clause
// https://sqlite.org/lang_upsert.html
// https://sqlite.org/syntax/upsert-clause.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Upsert {
    /// conflict targets
    pub index: Option<UpsertIndex>,
    /// `DO` clause
    pub do_clause: UpsertDo,
    /// next upsert
    pub next: Option<Box<Upsert>>,
}

/// Upsert conflict targets
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UpsertIndex {
    /// columns
    pub targets: Vec<SortedColumn>,
    /// `WHERE` clause
    pub where_clause: Option<Box<Expr>>,
}

/// Upsert `DO` action
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum UpsertDo {
    /// `SET`
    Set {
        /// assignments
        sets: Vec<Set>,
        /// `WHERE` clause
        where_clause: Option<Box<Expr>>,
    },
    /// `NOTHING`
    Nothing,
}

/// The kind of schema expression that holds a function call: a CHECK
/// constraint, an index, a generated column or a column default. Name binding
/// records the first four, as SQLite's resolveExprStep records the
/// NC_SelfRef flags in `op2` of a TK_FUNCTION node. A date and time function
/// in such a call then fails when it reads the clock or the local time zone,
/// as SQLite's OP_PureFunc does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SchemaExprKind {
    Check,
    PartialIndexWhere,
    IndexExpression,
    GeneratedColumn,
    /// The DEFAULT of a column, which an INSERT writes into a row for the
    /// keyword DEFAULT. The definition was checked when it was created, so
    /// the call needs no check of the names it uses. It may read the clock.
    ColumnDefault,
}

/// The [SchemaExprKind] of a function call, or None for a call that is not in
/// a schema expression. Two calls that differ only here are equal, as
/// SQLite's sqlite3ExprCompare does not compare `op2` of a function, so an
/// index expression still matches the same call in a query.
#[derive(Clone, Copy, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SchemaExprCall(pub Option<SchemaExprKind>);

impl PartialEq for SchemaExprCall {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for SchemaExprCall {}

/// Function call tail
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FunctionTail {
    /// `FILTER` clause
    pub filter_clause: Option<Box<Expr>>,
    /// `OVER` clause. Boxed because it is large and rare: stored inline, it
    /// would make every [Expr] as large as a window definition.
    pub over_clause: Option<Box<Over>>,
}

/// Function call `OVER` clause
// https://sqlite.org/syntax/over-clause.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Over {
    /// Window definition
    Window(Window),
    /// Window name
    Name(Name),
}

/// `OVER` window definition
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WindowDef {
    /// window name
    pub name: Name,
    /// window definition
    pub window: Window,
}

/// Window definition
// https://sqlite.org/syntax/window-defn.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Window {
    /// base window name
    pub base: Option<Name>,
    /// `PARTITION BY`
    pub partition_by: Vec<Box<Expr>>,
    /// `ORDER BY`
    pub order_by: Vec<SortedColumn>,
    /// frame spec
    pub frame_clause: Option<FrameClause>,
}

/// Frame specification
// https://sqlite.org/syntax/frame-spec.html
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FrameClause {
    /// unit
    pub mode: FrameMode,
    /// start bound
    pub start: FrameBound,
    /// end bound
    pub end: Option<FrameBound>,
    /// `EXCLUDE`
    pub exclude: Option<FrameExclude>,
}

impl FrameClause {
    /// The frame's offsets. `ROWS 2 PRECEDING` has one, `ROWS CURRENT ROW` has none.
    pub fn offsets(&self) -> impl Iterator<Item = &Expr> {
        std::iter::once(&self.start)
            .chain(&self.end)
            .filter_map(FrameBound::offset)
    }

    /// Same as [Self::offsets], but you can change them.
    pub fn offsets_mut(&mut self) -> impl Iterator<Item = &mut Expr> {
        std::iter::once(&mut self.start)
            .chain(&mut self.end)
            .filter_map(FrameBound::offset_mut)
    }
}

/// Frame modes
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FrameMode {
    /// `GROUPS`
    Groups,
    /// `RANGE`
    Range,
    /// `ROWS`
    Rows,
}

/// Frame bounds
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FrameBound {
    /// `CURRENT ROW`
    CurrentRow,
    /// `FOLLOWING`
    Following(Box<Expr>),
    /// `PRECEDING`
    Preceding(Box<Expr>),
    /// `UNBOUNDED FOLLOWING`
    UnboundedFollowing,
    /// `UNBOUNDED PRECEDING`
    UnboundedPreceding,
}

impl FrameBound {
    /// The 1 in `1 PRECEDING`. None for `CURRENT ROW` and `UNBOUNDED`.
    pub fn offset(&self) -> Option<&Expr> {
        match self {
            Self::Preceding(offset) | Self::Following(offset) => Some(offset),
            Self::CurrentRow | Self::UnboundedFollowing | Self::UnboundedPreceding => None,
        }
    }

    /// Same as [Self::offset], but you can change it.
    pub fn offset_mut(&mut self) -> Option<&mut Expr> {
        match self {
            Self::Preceding(offset) | Self::Following(offset) => Some(offset),
            Self::CurrentRow | Self::UnboundedFollowing | Self::UnboundedPreceding => None,
        }
    }
}

/// Frame exclusions
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FrameExclude {
    /// `NO OTHERS`
    NoOthers,
    /// `CURRENT ROW`
    CurrentRow,
    /// `GROUP`
    Group,
    /// `TIES`
    Ties,
}
