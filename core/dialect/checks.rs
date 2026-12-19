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

    /// Checks a statement that was prepared again after a schema change. The values that
    /// the client bound before keep the `old` parameter types' stored form. Example: `$1`
    /// of `WHERE a = $1` was int, and `t` was created again with `a text`. PostgreSQL fails
    /// with 0A000 when a type changed.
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

    /// Checks the type that a statement declares for a parameter, such as the `int` of
    /// `PREPARE p (int) AS SELECT $1`. Only the PostgreSQL parser writes such types.
    fn check_declared_parameter_type(
        &self,
        schema: &Schema,
        parameter: &ast::Parameter,
        ty: &ast::Type,
    ) -> Result<()>;

    /// Refuses a new object name that uses the engine's reserved prefix
    /// ([crate::namespace::is_reserved_object_name]), such as `CREATE TABLE sqlite_x (a)`.
    /// Every dialect refuses it, each with its own error.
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

    /// Checks a grouped query that reads a column outside an aggregate and GROUP BY.
    /// Example: `SELECT a, b FROM t GROUP BY a` reads `b` from one row of the group in
    /// SQLite. PostgreSQL fails with 42803.
    /// - `first_ungrouped`: finds that column. It walks the query, so call it only if needed.
    fn check_ungrouped_columns<'a>(
        &self,
        first_ungrouped: &dyn Fn() -> Result<Option<UngroupedColumn<'a>>>,
    ) -> Result<()>;

    /// Checks a JOIN USING or NATURAL JOIN column whose name appears twice on one side.
    /// - `side_with_name_twice`: finds that side. Call it only if needed.
    ///
    /// Example: `(t CROSS JOIN (SELECT 1 AS a) x) JOIN u USING (a)` where `t` has `a`.
    /// SQLite joins on the first `a`. PostgreSQL fails with 42702.
    fn check_join_using_column(
        &self,
        column: &str,
        side_with_name_twice: &dyn Fn() -> Option<JoinSide>,
    ) -> Result<()>;

    /// Checks a statement that names `table`.
    /// - `is_stored_root_table`: whether it is a schema table or a root namespace table.
    ///   It looks up the schema, so call it only if needed.
    ///
    /// SQLite keeps user tables in the root namespace. In PostgreSQL it holds only
    /// internal tables. Example: `SELECT * FROM sqlite_schema` works in SQLite and fails
    /// with 42P01 in PostgreSQL.
    fn check_names_stored_root_table(
        &self,
        namespace: Option<&str>,
        table: &str,
        is_stored_root_table: &dyn Fn() -> bool,
    ) -> Result<()>;

    /// Checks a qualified column name in an index or generated column expression.
    /// Example: `CREATE INDEX ON t ((t.a + 1))` works in PostgreSQL. SQLite fails with
    /// "the "." operator prohibited in index expressions".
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

    /// Checks an INSERT whose value count differs from its target column count. If it
    /// accepts, the remaining columns get their defaults. Example: `INSERT INTO t VALUES (1)`
    /// into a table with 3 columns works in PostgreSQL and fails in SQLite.
    fn check_insert_value_count(
        &self,
        table: &Table,
        targets: InsertTargets,
        columns: usize,
        values: usize,
    ) -> Result<()>;

    /// Checks a LIMIT or OFFSET that names a column. Example: `SELECT (SELECT 1 LIMIT t.a)
    /// FROM t` works in PostgreSQL. SQLite refuses every column name there.
    /// - `column`: binds the expression in the query's scope and says whose column it names.
    fn check_row_count_column(
        &self,
        clause: &str,
        column: &mut dyn FnMut() -> Result<RowCountColumn>,
    ) -> Result<()>;

    /// Checks the column name list of a CTE. Example: `WITH c(x) AS (SELECT 1, 2)` works in
    /// PostgreSQL, where the second column keeps its name. SQLite needs one name per column.
    fn check_cte_column_names(
        &self,
        cte: &str,
        columns: usize,
        names: usize,
        recursive: bool,
    ) -> Result<()>;

    /// Checks an ON CONFLICT target that matches a partial unique index only by implication.
    /// Example: with `UNIQUE INDEX ON t (a) WHERE b > 0`, PostgreSQL accepts
    /// `ON CONFLICT (a) WHERE b > 0 AND b < 5`. SQLite needs the index's WHERE text.
    fn check_conflict_target_predicate(&self) -> Result<()>;

    /// Checks a COLLATE clause whose name core reads as one of its own collations, such as
    /// `CREATE INDEX i ON t (a COLLATE nocase)`. PostgreSQL refuses it, because its
    /// collations are pg_collation rows.
    fn check_collate_clause(&self, place: CollatePlace) -> Result<()>;

    /// Checks a WITHOUT ROWID table. Its rows are in SQLite's order of the stored keys,
    /// so PostgreSQL, whose types have their own sort order, refuses it.
    fn check_without_rowid_table(&self) -> Result<()>;

    /// Checks a FROM clause that reads a sequence as a table, such as `SELECT * FROM s`.
    /// The columns have no PostgreSQL types, so PostgreSQL fails with 0A000.
    fn check_reads_sequence_as_relation(&self) -> Result<()>;

    /// Checks an array column type such as `INTEGER[]`. SQLite refuses it.
    fn check_array_column_type(&self) -> Result<()>;

    /// Checks a column's declared type in CREATE TABLE or ALTER TABLE. SQLite checks STRICT
    /// tables ([crate::dialect::sqlite_column_type_check]). PostgreSQL accepts here,
    /// because its typer checks the type later.
    fn check_column_type(
        &self,
        column: &crate::ast::ColumnDefinition,
        table_name: &str,
        is_strict: bool,
    ) -> Result<()>;

    /// Checks that a stored expression returns the same value each time for the same row.
    /// Example: `b timestamptz GENERATED ALWAYS AS (now()) STORED` fails with 42P17 in
    /// PostgreSQL. SQLite refuses only non-deterministic functions, in core.
    /// - `calls_not_immutable`: walks the expression, so call it only if needed.
    fn check_schema_expression_is_immutable(
        &self,
        kind: SelfReference,
        calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()>;

    /// Checks the recursive term of a recursive CTE. Core runs it once per queued row.
    /// Example: a window function such as `SELECT row_number() OVER () FROM c` in the
    /// recursive term works in PostgreSQL. SQLite fails with "cannot use window functions
    /// in recursive queries".
    fn check_recursive_term(&self, term: RecursiveTerm) -> Result<()>;

    /// Checks a RETURNING subquery that reads the table being written. Example: for
    /// `INSERT INTO t VALUES (1), (2) RETURNING (SELECT count(*) FROM t)` on an empty `t`,
    /// SQLite returns 1 and 2. PostgreSQL returns 0 and 0, which core cannot compute, so
    /// the PostgreSQL frontend fails with 0A000.
    fn check_returning_subquery_reads_target(&self, table: &str) -> Result<()>;

    /// Checks an UPDATE ... FROM whose RETURNING names a FROM table. Example:
    /// `UPDATE t SET a = 2 FROM u WHERE t.a = u.a RETURNING u.a` works in PostgreSQL.
    /// SQLite fails with "no such column: u.a". Core keeps only the target row, so the
    /// PostgreSQL frontend fails with 0A000.
    /// - `binds_with_from`: binds RETURNING with the FROM tables too.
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

/// SQLite's check of the column name count of a CTE.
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

/// What the recursive term of a recursive CTE contains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecursiveTerm {
    pub set_operation: bool,
    /// A SELECT of the term calls its own aggregate.
    pub aggregates: bool,
    pub group_by: bool,
    pub window: bool,
    pub distinct: bool,
}

/// A column that a grouped query reads outside an aggregate and GROUP BY.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UngroupedColumn<'a> {
    /// The table's name in the query.
    pub table: &'a str,
    pub column: &'a str,
    /// A subquery reads the column from the grouped outer query.
    pub from_outer_query: bool,
    /// The query groups by the whole primary key, so each group has one row.
    pub primary_key_is_grouped: bool,
}

/// Where a COLLATE clause names an engine collation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollatePlace {
    /// `CREATE INDEX i ON t (a COLLATE x)`.
    IndexKey,
    /// `UNIQUE (a COLLATE x)` or a PRIMARY KEY.
    ConstraintKey,
    /// An ORDER BY term of a set operation ([super::CompoundOrderByTerms::AnyArm]).
    CompoundOrderBy,
}

/// Which query owns the column that a LIMIT or OFFSET names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCountColumn {
    /// The query that has the LIMIT or OFFSET.
    OfQuery,
    /// Only an enclosing query.
    OfEnclosingQuery,
}

/// The target columns of an INSERT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertTargets {
    ColumnList,
    /// No column list. Every writable column, in table order.
    AllColumns,
}

/// SQLite's error for an INSERT whose value count differs from its column count.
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
