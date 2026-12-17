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

    /// Checks a column of CREATE TABLE whose declared type is an array
    /// (`INTEGER[]`).
    ///
    /// SQLite refuses the column: its CREATE TABLE makes no array column.
    /// A dialect whose typer gives the column its type accepts it.
    fn check_array_column_type(&self) -> Result<()>;
}
