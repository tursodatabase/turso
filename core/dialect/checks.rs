//! The decisions of a dialect to accept or refuse a statement.

use super::{Dependent, Refusal};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{BTreeTable, ForeignKeyTargetProblem, Index, Schema};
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

    /// Called when a PRIMARY KEY or UNIQUE constraint of CREATE TABLE names `column`, and the
    /// new table has no column with that name. A dialect that accepts here leaves the error
    /// to core, which fails with [crate::LimboError::UndefinedColumn] after it made
    /// [Self::check_repeated_key_column] for all the keys.
    ///
    /// PostgreSQL fails with [crate::LimboError::UndefinedColumn], except for a system
    /// column such as `ctid`, which each table has. Example:
    /// `CREATE TABLE t (a int, UNIQUE (ctid, ctid))` fails for the repeated column.
    /// SQLite accepts here.
    fn check_missing_key_column(&self, column: &str) -> Result<()>;

    /// Called when a PRIMARY KEY or UNIQUE constraint of CREATE TABLE or ALTER TABLE names
    /// `column` a second time. `is_primary_key` says which of the two the constraint is.
    ///
    /// PostgreSQL fails with [crate::LimboError::DuplicateColumn]. Example:
    /// `CREATE TABLE t (a int, UNIQUE (a, a))`. SQLite accepts it, and makes an index with the
    /// column twice.
    fn check_repeated_key_column(&self, column: &str, is_primary_key: bool) -> Result<()>;

    /// Checks the LIMIT and OFFSET of a query when they name a column. Example:
    /// `SELECT (SELECT 1 LIMIT t.a) FROM t` works in PostgreSQL. SQLite refuses every column
    /// name there.
    /// - `clauses`: the names of the clauses that name an unknown column, in the order in which
    ///   core binds them ([crate::dialect::QueryFacts::binds_offset_before_limit]).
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

    /// Refuses the DROP of `dropped`, of `namespace`, while an object that
    /// the statement does not remove uses it. `sequence_uses` looks in the text of the stored
    /// expressions for an object that calls a sequence function on a
    /// sequence that the DROP removes, and fails with the error of the DROP
    /// when it finds one.
    ///
    /// SQLite runs `sequence_uses`. PostgreSQL reads its pg_depend rows,
    /// which also hold the other uses, such as a default `'u'::regclass`.
    fn check_drop_of_used_relation(
        &self,
        connection: &Connection,
        namespace: NamespaceRef,
        dropped: DroppedRelation<'_>,
        sequence_uses: &dyn Fn() -> Result<()>,
    ) -> Result<()>;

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

    /// Checks that `ALTER COLUMN ... SET/DROP DEFAULT` or `SET/DROP NOT NULL` may make
    /// `change` to the column `column` of `table`, which can be missing. PostgreSQL refuses,
    /// for example, `DROP NOT NULL` of a primary key column. SQLite has no such statement.
    fn check_column_change(
        &self,
        table: &BTreeTable,
        column: &str,
        change: &crate::ast::ColumnChange,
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

    /// Checks a name that is no column and names a table of the query: `t` or `t.*` in
    /// `SELECT to_json(t) FROM t`. `missing_column` is the refusal of the name as a column.
    ///
    /// PostgreSQL reads the name as the row of the table, one value. Name binding then writes an
    /// [crate::ast::Unresolved::WholeRow], which the typer of the dialect types. In SQLite the name is a
    /// column that does not exist.
    fn check_whole_row_reference(&self, missing_column: Refusal<'_>) -> Result<()>;
}

/// What a DROP removes ([DialectChecks::check_drop_of_used_relation]).
#[derive(Debug, Clone, Copy)]
pub enum DroppedRelation<'a> {
    Sequence(&'a str),
    /// A table, with the sequences that its columns own.
    Table(&'a str),
    /// A column, with the sequences that it owns.
    Column {
        table: &'a str,
        column: &'a str,
    },
}

/// Which query owns the column that a LIMIT or OFFSET names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCountColumn {
    /// The query that has the LIMIT or OFFSET.
    OfQuery,
    /// Only an enclosing query.
    OfEnclosingQuery,
}
