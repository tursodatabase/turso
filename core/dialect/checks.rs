//! The decisions of a dialect to accept or refuse a statement.

use super::Dependent;
use crate::namespace::NamespaceId;
use crate::schema::{BTreeTable, ForeignKeyTargetProblem, Index, Schema, Table};
use crate::translate::expr::SelfReference;
use crate::{ast, Connection, Result};

/// Decisions of a dialect to accept or refuse a statement that the engine
/// can execute.
///
/// No method has a default implementation. A default would accept the
/// statement for each dialect that did not consider it, so each dialect
/// decides each of these. `scripts/lint/run.sh` refuses a default here.
///
/// A dialect returns its implementation from [super::Dialect::checks].
#[turso_macros::delegatable(module = crate::dialect::checks)]
pub trait DialectChecks {
    /// Checks whether this dialect permits ATTACH and DETACH.
    fn validate_attach(&self) -> Result<()>;

    /// Checks a statement that the engine prepared again after a change of
    /// the schema. `old` and `new` are the types that the typer of the
    /// dialect gave the parameters of the statement before and after (None
    /// in a dialect that does not type). The values that the client bound
    /// before stay bound, in the form of the old types.
    fn check_reprepared_parameters(
        &self,
        old: Option<&[ast::DialectType]>,
        new: Option<&[ast::DialectType]>,
    ) -> Result<()>;

    /// Checks whether `PRAGMA capture_data_changes_conn` may create its change
    /// tables in a database of this dialect.
    ///
    /// The PostgreSQL frontend refuses it: CDC tables are created at run
    /// time, outside the DDL that maintains the dialect's schema state, so
    /// the PostgreSQL frontend would have relations missing from its
    /// relation catalog.
    fn check_capture_data_changes(&self) -> Result<()>;

    /// Checks `ty`, the type that the statement declares for parameter
    /// `parameter` (as `PREPARE p (int) AS ...` does). Each dialect checks
    /// the name of the type where it later finds the type.
    fn check_declared_parameter_type(
        &self,
        schema: &Schema,
        parameter: &ast::Parameter,
        ty: &ast::Type,
    ) -> Result<()>;

    /// Refuses `name` for a new table, index, view, trigger or sequence, or
    /// as the new name of a table. The engine calls it only for a name that starts
    /// with a prefix that it keeps for its own objects (see
    /// [crate::namespace::is_reserved_object_name]), and every dialect
    /// refuses such a name. `name` is the name as the statement wrote it.
    fn check_reserved_object_name(&self, name: &str) -> Result<()>;

    /// Refuses a foreign key of a new table whose target cannot be its
    /// parent key. `problem` finds what is wrong with the table or columns
    /// that the foreign key references, or None when nothing is. It looks
    /// the target up in the schema, so a dialect that accepts every target
    /// does not call it.
    ///
    /// PostgreSQL refuses such a foreign key. SQLite accepts it and reports
    /// "foreign key mismatch" when a statement that writes the table runs
    /// with foreign keys on.
    fn check_foreign_key_target<'a>(
        &self,
        problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()>;

    /// Checks a query that groups its rows. `first_ungrouped` finds the
    /// first column that the result columns, HAVING, ORDER BY and the
    /// windows of the query read outside of an aggregate and of the GROUP BY
    /// expressions, or None when they read no such column. It walks these
    /// clauses, so a dialect that accepts such a column does not call it.
    ///
    /// SQLite accepts such a column and reads it from one row of the group.
    /// PostgreSQL refuses it (check_ungrouped_columns in parse_agg.c).
    fn check_ungrouped_columns<'a>(
        &self,
        first_ungrouped: &dyn Fn() -> Result<Option<UngroupedColumn<'a>>>,
    ) -> Result<()>;

    /// Checks the column `column` of a JOIN USING, or a common column of a
    /// NATURAL JOIN, before the join binds it. `side_with_name_twice` finds
    /// the side of the join that gives the name to more than one column: the
    /// left side is checked first, and a name that the left side does not
    /// have gives None. A dialect that accepts such a join does not call it.
    ///
    /// SQLite joins on the first column with the name. PostgreSQL refuses
    /// the join (42702, transformFromClauseItem in parse_clause.c).
    fn check_join_using_column(
        &self,
        column: &str,
        side_with_name_twice: &dyn Fn() -> Option<JoinSide>,
    ) -> Result<()>;

    /// Checks a statement that names the table `table`, with the namespace
    /// `namespace` when the statement wrote one. `is_stored_root_table`
    /// finds whether the table is the schema table of a database, or a
    /// stored table of the root namespace of the main database that has no
    /// overlay. It looks the table up in the schema, so a dialect that
    /// accepts every table does not call it.
    ///
    /// SQLite keeps the tables of the user in the root namespace, and lets a
    /// statement read the schema table. PostgreSQL has no such relation:
    /// tursopg keeps the tables of the user in the namespaces of their
    /// schemas, and the root namespace has only the tables that the engine
    /// and the frontend keep for themselves.
    fn check_names_stored_root_table(
        &self,
        namespace: Option<&str>,
        table: &str,
        is_stored_root_table: &dyn Fn() -> bool,
    ) -> Result<()>;

    /// Called for an index expression or the expression of a generated
    /// column that has a qualified column name such as `t.a`. `place` names
    /// the kind of expression in the error. Name binding calls it after it
    /// bound the names of the expression, so that an error of a name comes
    /// first.
    ///
    /// SQLite refuses the expression (resolveExprStep in resolve.c).
    /// PostgreSQL accepts it.
    fn check_qualified_name_in_schema_expression(&self, place: &str) -> Result<()>;

    /// Refuses `TRUNCATE` of `table` in `namespace` because of `dependents`,
    /// the objects that depend on the table (see
    /// [super::Dialect::relation_dependents]) and that the statement does
    /// not truncate too.
    ///
    /// PostgreSQL refuses with 0A000 when one of them is a foreign key, and
    /// views do not count. SQLite has no `TRUNCATE`.
    fn check_truncate(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &str,
        dependents: &[Dependent],
    ) -> Result<()>;

    /// Refuses `DROP INDEX` of `index` in `namespace` when a foreign key
    /// needs the index.
    ///
    /// PostgreSQL refuses with 2BP01 to drop the index that a foreign key
    /// depends on (`pg_constraint.conindid`). The PostgreSQL frontend also
    /// refuses with 0A000 to drop the last index with which Turso can check a
    /// foreign key. SQLite drops the index, and each later statement that
    /// checks the foreign key fails with "foreign key mismatch".
    fn check_index_removal(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        index: &Index,
    ) -> Result<()>;

    /// Refuses `ALTER TABLE ... DROP COLUMN` of the column at position
    /// `column_index` of `table` in `namespace` when the parent key of a
    /// foreign key includes the column.
    ///
    /// PostgreSQL refuses it with 2BP01. SQLite does not look at the foreign
    /// keys that reference the table.
    fn check_column_removal(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        table: &BTreeTable,
        column_index: usize,
    ) -> Result<()>;

    /// Checks an INSERT into `table` whose rows have `values` values for
    /// `columns` target columns, when the two counts differ. `targets` says
    /// whether the statement has a column list. When this accepts the
    /// statement, the first `values` columns get the values, and the other
    /// columns get their defaults.
    ///
    /// SQLite refuses each such INSERT. PostgreSQL accepts fewer values
    /// than columns when the statement has no column list
    /// (transformInsertRow in analyze.c).
    fn check_insert_value_count(
        &self,
        table: &Table,
        targets: InsertTargets,
        columns: usize,
        values: usize,
    ) -> Result<()>;

    /// Checks a LIMIT or OFFSET expression whose names did not bind with no
    /// tables. `clause` is "LIMIT" or "OFFSET". `column` binds a copy of the
    /// expression with the tables of the query and of its enclosing queries,
    /// and says whose column the expression names, or gives the error of
    /// that bind. Core returns the error of the first bind when this check
    /// accepts.
    ///
    /// SQLite binds LIMIT and OFFSET with no tables, so a name in them is
    /// an error of the name. PostgreSQL binds them in the scope of the query
    /// (transformLimitClause in parse_clause.c), and refuses a column of the
    /// query itself (checkExprIsVarFree).
    fn check_row_count_column(
        &self,
        clause: &str,
        column: &mut dyn FnMut() -> Result<RowCountColumn>,
    ) -> Result<()>;

    /// Checks the list of `names` column names of the CTE `cte`, whose
    /// query gives `columns` columns. `recursive` is true for a recursive
    /// CTE, whose initial query gives the columns.
    ///
    /// SQLite refuses another count of names. PostgreSQL refuses more names
    /// than columns, and names the first columns when there are fewer
    /// (analyzeCTETargetList in parse_cte.c).
    fn check_cte_column_names(
        &self,
        cte: &str,
        columns: usize,
        names: usize,
        recursive: bool,
    ) -> Result<()>;

    /// Checks an ON CONFLICT target that matched no unique index, when a
    /// partial unique index has the keys of the target and a WHERE that
    /// is not the WHERE of the target as written. Core then reports that
    /// no index matches.
    ///
    /// SQLite matches a partial index only when the WHERE of the target is
    /// the WHERE of the index (sqlite3UpsertAnalyzeTarget). PostgreSQL
    /// matches it when the WHERE of the target implies the WHERE of the
    /// index (infer_arbiter_indexes with predicate_implied_by).
    fn check_conflict_target_predicate(&self) -> Result<()>;

    /// Checks a COLLATE clause at `place`. The engine reads the name of the
    /// clause as the name of one of its own collations, and sorts the key or
    /// the term with that collation.
    ///
    /// SQLite accepts the clause: its collations are the collations of the
    /// engine. A dialect with collations of its own refuses it.
    fn check_collate_clause(&self, place: CollatePlace) -> Result<()>;

    /// Checks CREATE TABLE of a WITHOUT ROWID table. The tree of such a
    /// table keeps its rows in the order in which the engine compares the
    /// stored values of the primary key.
    ///
    /// SQLite accepts the table: that order is the order of its keys. A
    /// dialect whose types have their own order refuses it.
    fn check_without_rowid_table(&self) -> Result<()>;

    /// Checks a FROM clause that names a sequence. The engine then reads the
    /// state of the sequence as a relation with one row, whose values have
    /// the types of the engine.
    ///
    /// SQLite accepts it. A dialect that types refuses it until its typer
    /// can give the three values their types.
    fn check_reads_sequence_as_relation(&self) -> Result<()>;

    /// Checks a column of CREATE TABLE whose declared type is an array
    /// (`INTEGER[]`).
    ///
    /// SQLite refuses the column: its CREATE TABLE makes no array column.
    /// A dialect whose typer gives the column its type accepts it.
    fn check_array_column_type(&self) -> Result<()>;

    /// Checks the declared type of `column`, a column that CREATE TABLE,
    /// ALTER TABLE ADD COLUMN or ALTER COLUMN gives the table `table_name`.
    /// `is_strict` says whether the table is STRICT.
    ///
    /// SQLite accepts any type name in a table that is not STRICT, and the
    /// type names of a STRICT table in a STRICT table
    /// ([crate::dialect::sqlite_column_type_check]). A dialect whose typer
    /// gives the column its type accepts the column here: the typer refuses
    /// a type that the dialect does not have when the column is built
    /// ([crate::dialect::DialectTyper::type_of_declaration]).
    fn check_column_type(
        &self,
        column: &crate::ast::ColumnDefinition,
        table_name: &str,
        is_strict: bool,
    ) -> Result<()>;

    /// Checks that a bound expression of the schema of kind `kind` gives the
    /// same value each time it runs with the same row. `calls_not_immutable`
    /// finds whether the expression calls a function that is not immutable.
    /// It walks the expression, so a dialect that accepts every expression
    /// here does not call it.
    ///
    /// SQLite has no check of the whole expression: the engine refuses a
    /// function that is not deterministic where it binds the call.
    /// PostgreSQL refuses a generated column, an index expression and an
    /// index predicate that are not immutable (42P17), and accepts a CHECK
    /// and a policy.
    fn check_schema_expression_is_immutable(
        &self,
        kind: SelfReference,
        calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()>;

    /// Checks the recursive term of a recursive CTE. The engine runs the
    /// term one time for each row of the queue.
    ///
    /// SQLite refuses an aggregate, GROUP BY and a window function in the
    /// term. PostgreSQL refuses an aggregate (parseCheckAggregates in
    /// parse_agg.c), and runs the term one time for all rows of a step, so
    /// DISTINCT, GROUP BY and a window function see all these rows.
    fn check_recursive_term(&self, term: RecursiveTerm) -> Result<()>;

    /// Checks a subquery of RETURNING that reads `table`, the table that
    /// the statement writes.
    ///
    /// SQLite runs the subquery after each write, so it reads the rows that
    /// the statement wrote before. PostgreSQL runs it on the snapshot of the
    /// statement, so it reads the rows as they were before the statement.
    fn check_returning_subquery_reads_target(&self, table: &str) -> Result<()>;

    /// Checks the RETURNING list of an UPDATE with a FROM clause, when the
    /// list did not bind with the target table alone. `binds_with_from`
    /// binds a copy of the list with the tables of FROM too, and gives the
    /// error of that bind. Core returns the error of the first bind when
    /// this check accepts.
    ///
    /// SQLite's RETURNING sees the target table only. PostgreSQL's sees the
    /// tables of FROM as well.
    fn check_returning_names_from_table(
        &self,
        binds_with_from: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()>;
}

/// SQLite's check of the recursive term of a recursive CTE.
pub fn sqlite_recursive_term_check(term: RecursiveTerm) -> Result<()> {
    if term.aggregates || term.group_by {
        crate::bail_parse_error!("recursive aggregate queries not supported");
    }
    if term.window {
        crate::bail_parse_error!("cannot use window functions in recursive queries");
    }
    Ok(())
}

/// SQLite's check of the count of column names of a CTE.
pub fn sqlite_cte_column_names_check(
    cte: &str,
    columns: usize,
    names: usize,
    recursive: bool,
) -> Result<()> {
    if names == columns {
        return Ok(());
    }
    Err(crate::LimboError::ParseError(if recursive {
        format!("table {cte} has {columns} values for {names} columns")
    } else {
        format!("table {cte} has {columns} columns but {names} column names were provided")
    }))
}

/// What the recursive term of a recursive CTE has. The term is a SELECT or
/// a set operation of several SELECTs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecursiveTerm {
    /// The term is a set operation.
    pub set_operation: bool,
    /// A SELECT of the term calls an aggregate function of its own.
    pub aggregates: bool,
    /// A SELECT of the term has GROUP BY.
    pub group_by: bool,
    /// A SELECT of the term calls a window function.
    pub window: bool,
    /// A SELECT of the term has DISTINCT.
    pub distinct: bool,
}

/// A column that a query that groups its rows reads outside of an aggregate
/// and of the GROUP BY expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UngroupedColumn<'a> {
    /// The name that the query gives the table of the column.
    pub table: &'a str,
    /// The name of the column.
    pub column: &'a str,
    /// True when a subquery reads the column of its outer query, which is
    /// the query that groups.
    pub from_outer_query: bool,
    /// True when the table has a primary key and the query groups by each
    /// column of it, so each group has one row of the table.
    pub primary_key_is_grouped: bool,
}

/// A place of a COLLATE clause whose name the engine reads as the name of
/// one of its own collations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollatePlace {
    /// A key of CREATE INDEX: `CREATE INDEX i ON t (a COLLATE x)`.
    IndexKey,
    /// A key of a PRIMARY KEY or UNIQUE constraint of a table:
    /// `UNIQUE (a COLLATE x)`.
    ConstraintKey,
    /// A term of the ORDER BY of a set operation, in a dialect whose term
    /// can have one ([super::CompoundOrderByTerms::AnyArm]).
    CompoundOrderBy,
}

/// The query whose column a LIMIT or OFFSET expression names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCountColumn {
    /// A column of the query that has the LIMIT or the OFFSET.
    OfQuery,
    /// A column of an enclosing query only.
    OfEnclosingQuery,
}

/// The target columns of an INSERT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertTargets {
    /// The statement has a list of columns.
    ColumnList,
    /// The statement has no list of columns, so it writes each column that
    /// it can write, in the order of the table.
    AllColumns,
}

/// SQLite's error for an INSERT whose rows have another count of values than
/// of target columns.
pub fn sqlite_insert_value_count_error(
    table: &Table,
    columns: usize,
    values: usize,
) -> crate::LimboError {
    crate::LimboError::ParseError(format!(
        "table {} has {columns} columns but {values} values were supplied",
        table.legacy_name()
    ))
}

/// A side of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinSide {
    Left,
    Right,
}
