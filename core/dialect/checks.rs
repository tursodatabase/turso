//! The decisions of a dialect to accept or refuse a statement.

use super::Refusal;
use crate::namespace::NamespaceRef;
use crate::schema::{BTreeTable, ForeignKey, Index, Schema, UniqueSet};
use crate::translate::expr::SelfReference;
use crate::{Connection, Result};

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

    /// Checks whether `PRAGMA capture_data_changes_conn` may create its change
    /// tables in a database of this dialect.
    ///
    /// The PostgreSQL frontend refuses it: CDC tables are created at run
    /// time, outside the DDL that maintains the dialect's schema state, so
    /// the PostgreSQL frontend would have relations missing from its
    /// relation catalog.
    fn check_capture_data_changes(&self) -> Result<()>;

    /// Checks a column's declared type in CREATE TABLE or ALTER TABLE. SQLite checks STRICT
    /// tables ([crate::dialect::sqlite_column_type_check]). PostgreSQL accepts here,
    /// because its typer checks the type later.
    fn check_column_type(
        &self,
        column: &crate::ast::ColumnDefinition,
        table_name: &str,
        is_strict: bool,
    ) -> Result<()>;

    /// Checks that a stored expression of kind `kind` is immutable. SQLite accepts everything
    /// here. PostgreSQL refuses a generated column, an index expression and an index predicate
    /// that are not immutable (42P17).
    fn check_schema_expression_is_immutable(
        &self,
        kind: SelfReference,
        calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()>;

    /// Checks the new foreign key `key` of `table`: the table and the columns that it references,
    /// the privilege on them, and the types.
    /// - `references_new_table`: whether CREATE TABLE makes `table` and `key` references it.
    ///   `schema` does not have the table yet.
    /// - `check_privilege`: fails when the role may not reference these columns of the parent
    ///   table, which `schema` has.
    ///
    /// PostgreSQL checks all of them. SQLite accepts the key and reports
    /// "foreign key mismatch" when a statement that writes the table runs
    /// with foreign keys on.
    fn check_new_foreign_key(
        &self,
        schema: &Schema,
        key: &ForeignKey,
        table: &BTreeTable,
        references_new_table: bool,
        check_privilege: &dyn Fn(&[&str]) -> Result<()>,
    ) -> Result<()>;

    /// Checks a table in a FROM clause whose name a table before it in the clause has too. In
    /// UPDATE ... FROM, the target table is before the tables of FROM. It runs when the table is
    /// added, before its join condition is bound.
    /// - `are_different_stored_tables`: neither has an alias, and they are in different schemas.
    ///
    /// Examples: PostgreSQL fails with 42712 for `SELECT 1 FROM b s, b s`, and accepts
    /// `FROM s1.t, s2.t`. SQLite accepts both, and fails only when it looks up a column that both
    /// have.
    fn check_repeated_table_name(
        &self,
        name: &str,
        are_different_stored_tables: bool,
    ) -> Result<()>;

    /// Checks the FROM clause of an UPDATE ... FROM for a column name that is ambiguous although no
    /// expression reads it. SQLite fails for such a name only in UPDATE ... FROM. Example: `id` in
    /// `UPDATE t SET s = 1 FROM a JOIN b USING (id) JOIN c ON c.z = a.u`, where `c` has an `id`
    /// too. In PostgreSQL only an expression that reads the name fails.
    /// - `ambiguous_name`: finds the first such name. Call it only if needed.
    fn check_unread_names_of_update_from(
        &self,
        ambiguous_name: &dyn Fn() -> Option<String>,
    ) -> Result<()>;

    /// Checks a column name in the USING list of a join. A NATURAL JOIN has a USING list too: the
    /// names that both sides have.
    /// - `problem`: finds the first problem of the name. Call it only if needed.
    ///
    /// Example: `(t CROSS JOIN (SELECT 1 AS a) x) JOIN u USING (a)`, where `t` has a column `a`.
    /// SQLite joins on `t.a`. PostgreSQL fails with 42702.
    fn check_join_using_column(
        &self,
        column: &str,
        problem: &dyn Fn() -> Option<UsingColumnProblem>,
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

    /// Called when a statement gives a relation the name `name`, and another relation of the
    /// schema (table, index, view or sequence) already has it.
    ///
    /// PostgreSQL fails with [crate::LimboError::DuplicateTable]. Example: `CREATE SEQUENCE s`,
    /// then `CREATE TABLE s (a int)`. SQLite accepts it here, and has its own checks for tables,
    /// views and indexes in core.
    fn check_taken_relation_name(&self, name: &str) -> Result<()>;

    /// Checks the columns that `key`, a PRIMARY KEY or UNIQUE constraint, names. Core calls it
    /// for each constraint in the order of the statement. Core refuses a missing column after the
    /// dialect accepts all the constraints.
    /// - `new_table`: the table that CREATE TABLE makes. None when ALTER TABLE adds `key`.
    ///
    /// PostgreSQL refuses `CREATE TABLE t (a int, UNIQUE (a, a))`. SQLite accepts it, and makes
    /// an index with the column twice.
    fn check_key_columns(&self, new_table: Option<&BTreeTable>, key: &UniqueSet) -> Result<()>;

    /// Checks the LIMIT and OFFSET of a query when they name a column. Example:
    /// `SELECT (SELECT 1 LIMIT t.a) FROM t` works in PostgreSQL. SQLite refuses every column
    /// name there.
    /// - `clauses`: the names of the clauses that name an unknown column, in the order of
    ///   the query.
    /// - `column`: binds the expression of `clauses[i]` in the query's scope and says whose
    ///   column it names. It returns the error of the bind when the expression names no
    ///   column. It counts the row id of a table as a column of that table.
    fn check_row_count_column(
        &self,
        clauses: &[&str],
        column: &mut dyn FnMut(usize) -> Result<RowCountColumn>,
    ) -> Result<()>;

    /// Checks a qualified column name in an index or generated column expression.
    /// Example: `CREATE INDEX ON t ((t.a + 1))` works in PostgreSQL. SQLite fails with
    /// "the "." operator prohibited in index expressions".
    fn check_qualified_name_in_schema_expression(&self, place: &str) -> Result<()>;

    /// Checks the RETURNING list of an UPDATE ... FROM. Example:
    /// `UPDATE t SET a = 2 FROM u WHERE t.a = u.a RETURNING u.a` works in PostgreSQL.
    /// SQLite fails with "no such column: u.a". Core keeps only the target row, so the
    /// PostgreSQL frontend fails with 0A000. PostgreSQL also reads a name in the list
    /// with the FROM tables, so `RETURNING a` fails with 42702 when `u` has a column `a`
    /// too. SQLite reads only the target table there.
    /// - `binds_with_target`: the list binds with the target table alone.
    /// - `binds_with_from`: binds RETURNING with the FROM tables too.
    fn check_update_from_returning(
        &self,
        binds_with_target: bool,
        binds_with_from: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()>;

    /// Refuses a DROP or a TRUNCATE that makes `removal` in `namespace`, while an object needs what
    /// it removes. An object that the statement removes too does not count
    /// ([Connection::removal_scope]).
    ///
    /// SQLite refuses only the DROP of a sequence that an expression of the schema calls.
    /// PostgreSQL refuses each DROP of an object that another object depends on, and the TRUNCATE
    /// of a table that a foreign key of another table references.
    fn check_removal(
        &self,
        connection: &Connection,
        namespace: NamespaceRef,
        removal: Removal<'_>,
    ) -> Result<()>;

    /// Checks that `ALTER COLUMN ... SET/DROP DEFAULT` or `SET/DROP NOT NULL` may make
    /// `change` to the column `column` of `table`, which can be missing. PostgreSQL refuses,
    /// for example, `DROP NOT NULL` of a primary key column. SQLite has no such statement.
    fn check_column_change(
        &self,
        table: &BTreeTable,
        column: &str,
        change: &crate::ast::ColumnChange,
    ) -> Result<()>;

    /// Called when `ALTER TABLE table DROP COLUMN column` drops a column that a
    /// `FOREIGN KEY (...)` table constraint of the same table names.
    ///
    /// SQLite fails. PostgreSQL accepts it, and core drops the constraint with the column.
    fn check_drop_of_foreign_key_column(&self, table: &str, column: &str) -> Result<()>;

    /// Checks the ORDER BY of a SELECT DISTINCT.
    /// - `terms_are_result_columns`: whether each ORDER BY term is a result column.
    ///
    /// PostgreSQL refuses a term that is not a result column with SQLSTATE 42P10
    /// (parse_clause.c, transformDistinctClause). SQLite sorts by any expression.
    fn check_distinct_order_by(
        &self,
        terms_are_result_columns: &dyn Fn() -> Result<bool>,
    ) -> Result<()>;

    /// Checks an INSERT without a column list that has fewer values than the table has
    /// columns, such as `INSERT INTO t VALUES (1)` into a table of 3 columns. PostgreSQL
    /// gives the other columns their defaults. SQLite refuses with `refusal`.
    fn check_insert_fewer_values(&self, refusal: super::Refusal<'_>) -> Result<()>;

    /// Checks a FROM clause that reads a sequence as a table, such as `SELECT * FROM s`.
    /// The columns have no PostgreSQL types, so PostgreSQL fails with 0A000.
    fn check_reads_sequence_as_relation(&self) -> Result<()>;

    /// Checks `SET (a, b) = (SELECT ...)`.
    /// - `reads_changed_rows`: whether the subquery can read rows that the same statement has
    ///   already changed. Example: `UPDATE t SET (a, b) = (SELECT u.a, u.b FROM t u WHERE
    ///   u.id = t.id - 1)`.
    ///
    /// In PostgreSQL such a subquery reads the rows as they were before the statement. Turso
    /// cannot do that, so PostgreSQL fails with 0A000. In SQLite it reads the changed rows.
    fn check_set_row_subquery(&self, reads_changed_rows: &dyn Fn() -> Result<bool>) -> Result<()>;

    /// Checks a second row of a subquery used as an expression, such as
    /// `x = (SELECT a FROM t)`. PostgreSQL fails with 21000. SQLite uses the first row.
    ///
    /// Core calls it when it compiles the query. The query fails with the error when it reads
    /// the value of a subquery that returned a second row.
    fn check_second_row_of_scalar_subquery(&self) -> Result<()>;

    /// Checks a `DO UPDATE` of a row that the same `INSERT ... ON CONFLICT` already inserted or
    /// updated. Example: `INSERT INTO t VALUES (1, 5), (1, 6) ON CONFLICT (a) DO UPDATE SET
    /// b = excluded.b` fails with 21000 in PostgreSQL. SQLite updates the row again.
    ///
    /// Core calls it when it compiles the INSERT. The INSERT fails with the error when it gets to
    /// such a row.
    fn check_do_update_of_written_row(&self) -> Result<()>;

    /// Checks a name that is no column and names a table of the query: `t` or `t.*` in
    /// `SELECT to_json(t) FROM t`. `missing_column` is the refusal of the name as a column.
    ///
    /// PostgreSQL reads the name as the row of the table, one value. Name binding then writes an
    /// [crate::ast::Unresolved::WholeRow], which the typer of the dialect types. In SQLite the name is a
    /// column that does not exist.
    fn check_whole_row_reference(&self, missing_column: Refusal<'_>) -> Result<()>;
}

/// What a DROP or a TRUNCATE removes ([DialectChecks::check_removal]).
#[derive(Clone, Copy)]
pub enum Removal<'a> {
    Sequence {
        name: &'a str,
        /// Looks in the stored expressions for a call of a sequence function on the sequence, and
        /// fails with the error of the DROP when it finds one. It reads the whole schema.
        check_calls: &'a dyn Fn() -> Result<()>,
    },
    /// A table, with the sequences that its columns own.
    Table(&'a str),
    /// A view or a materialized view.
    View(&'a str),
    Index(&'a Index),
    /// A column, with the sequences that it owns.
    Column {
        table: &'a str,
        column: &'a str,
    },
    /// All the rows of a table, for `TRUNCATE`.
    AllRows(&'a str),
}

/// Which query owns the column that a LIMIT or OFFSET names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCountColumn {
    /// The query that has the LIMIT or OFFSET.
    OfQuery,
    /// Only an enclosing query.
    OfEnclosingQuery,
}

/// A problem of a column name in the USING list of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsingColumnProblem {
    /// The USING list has the name earlier too. Example: `USING (a, a)`.
    RepeatedInList,
    /// The tables on the left of the join give two columns with the name.
    TwiceOnLeft,
    /// The table on the right of the join gives two columns with the name.
    TwiceOnRight,
}
