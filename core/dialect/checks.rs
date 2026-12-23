//! The decisions of a dialect to accept or refuse a statement.

use super::{CastSource, Dependent, TypeRef};
use crate::namespace::NamespaceId;
use crate::schema::{BTreeTable, ForeignKey, ForeignKeyTargetProblem, Index, Schema, TypeDef};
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

    /// Refuses the registered type `type_def`, with `array_dimensions` array
    /// dimensions, as the declared type of the column `column` of a table. It
    /// runs after the statement is known to create the column.
    ///
    /// PostgreSQL refuses a pseudo-type such as void or anyelement, which
    /// types an expression and never a column. SQLite registers no such type.
    fn check_column_type(
        &self,
        column: &str,
        type_def: &TypeDef,
        array_dimensions: u32,
    ) -> Result<()>;

    /// Checks that a stored expression of kind `kind` is immutable. SQLite accepts everything
    /// here. PostgreSQL refuses a generated column, an index expression and an index predicate
    /// that are not immutable (42P17).
    fn check_schema_expression_is_immutable(
        &self,
        kind: SelfReference,
        calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()>;

    /// Refuses the registered type `type_def` as the base type of a domain.
    fn check_domain_base_type(&self, type_def: &TypeDef) -> Result<()>;

    /// Checks the type of a result column of CREATE TABLE AS or SELECT INTO
    /// before the table is created. `type_name` is the custom type of the
    /// column, or `None` when its type is not known at that point.
    ///
    /// The new table types its columns with SQLite declared types, so a column
    /// of a custom type would become a plain column that compares and accepts
    /// values differently. SQLite has no custom types and accepts every
    /// column. PostgreSQL refuses the statement, which PostgreSQL itself
    /// executes with the type kept.
    fn check_ctas_column_type(&self, column: &str, type_name: Option<&str>) -> Result<()>;

    /// Called when a string literal that nothing read is compared with a value
    /// of a registered type that is stored as a blob and converts no operand.
    /// The engine compares the literal as written, which is text, and a blob
    /// is never equal to text, so the comparison is false for every row. A
    /// dialect may refuse it. A string literal in a statement is read by
    /// [super::Dialect::choose_operator] before this, so this is reached only
    /// for an expression that is compiled without that step.
    fn check_string_literal_comparison(&self, type_name: &str) -> Result<()>;

    /// Fails when the DEFAULT of the column `column_name` cannot be written to
    /// a column of the type `column_type`. `cast_target` is the type that the
    /// DEFAULT is cast to: `column_type`, or the type it is based on when it
    /// is a domain. An error names `column_type`. `source` gives the type of
    /// the DEFAULT.
    fn check_column_default(
        &self,
        column_name: &str,
        source: &dyn Fn() -> CastSource,
        column_type: &TypeRef,
        cast_target: &TypeRef,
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

    /// Refuses the foreign key `fk` of the table `child` when a column of the
    /// key has a type that cannot be compared with the type of the column of
    /// `parent` that it references. PostgreSQL refuses such a foreign key.
    /// SQLite accepts a foreign key whatever the types of its columns are.
    ///
    /// Core calls this in CREATE TABLE and in ALTER TABLE ADD FOREIGN KEY,
    /// after this dialect's [Self::check_foreign_key_target] accepted the
    /// target of the key and after the check of the REFERENCES privilege, as
    /// PostgreSQL does. Each column of the key is a column of `child`.
    /// `parent` is the same table as `child` when the key references its own
    /// table. The primary key of a new table can name a column that the table
    /// does not have: a later check reports that.
    fn check_foreign_key_column_types(
        &self,
        schema: &Schema,
        fk: &ForeignKey,
        child: &BTreeTable,
        parent: &BTreeTable,
    ) -> Result<()>;

    /// Fails when `condition` cannot be the condition of `construct`, such as
    /// CHECK, because of its type. `condition` can also be an argument of
    /// `construct`, such as NOT, AND or OR. `source` gives the type of
    /// `condition` without its domains. `domain` gives the name of the domain
    /// that is the type of `condition`, or None when its type is not a domain.
    /// `condition_type` is the type of conditions of the schema (see
    /// `Schema::type_of_conditions`).
    ///
    /// SQLite takes a value of any type as a condition.
    fn check_condition_type(
        &self,
        construct: &str,
        condition: &ast::Expr,
        source: &dyn Fn() -> CastSource,
        domain: &dyn Fn() -> Option<String>,
        condition_type: &TypeRef,
    ) -> Result<()>;

    /// Checks the LIMIT and OFFSET of a query when they name a column. Example:
    /// `SELECT (SELECT 1 LIMIT t.a) FROM t` works in PostgreSQL. SQLite refuses every column
    /// name there.
    /// - `clauses`: the names of the clauses that name an unknown column, in the order of
    ///   the query.
    /// - `column`: binds the expression of `clauses[i]` in the query's scope and says whose
    ///   column it names. It returns the error of the bind when the expression names a
    ///   hidden rowid or no declared column.
    fn check_row_count_column(
        &self,
        clauses: &[&str],
        column: &mut dyn FnMut(usize) -> Result<RowCountColumn>,
    ) -> Result<()>;

    /// Fails when an index key cannot have a column of the type `column_type`.
    /// `base_type` is the type of the values of the column: `column_type`
    /// without its domains. CREATE INDEX makes an index. The UNIQUE and PRIMARY
    /// KEY constraints of CREATE TABLE and ALTER TABLE also make an index.
    ///
    /// SQLite indexes values of any type.
    fn check_index_key_type(&self, column_type: &TypeRef, base_type: &TypeRef) -> Result<()>;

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

    /// Checks a CREATE TABLE column with an array type (`INTEGER[]`). SQLite refuses it.
    fn check_array_column_type(&self) -> Result<()>;
}

/// Which query owns the column that a LIMIT or OFFSET names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCountColumn {
    /// The query that has the LIMIT or OFFSET.
    OfQuery,
    /// Only an enclosing query.
    OfEnclosingQuery,
}
