//! The decisions of a dialect to accept or refuse a statement.

use super::{CastSource, TypeRef};
use crate::schema::{ForeignKeyTargetProblem, TypeDef};
use crate::{ast, Result};

/// Decisions of a dialect to accept or refuse a statement that the engine
/// can execute.
///
/// No method has a default implementation. A default would accept the
/// statement for each dialect that did not consider it, so each dialect
/// decides each of these. `scripts/lint/run.sh` refuses a default here.
///
/// A dialect returns its implementation from [super::Dialect::checks].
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
    /// a column of the type `column_type`. `source` gives the type of the
    /// DEFAULT.
    fn check_column_default(
        &self,
        column_name: &str,
        source: &dyn Fn() -> CastSource,
        column_type: &TypeRef,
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

    /// Fails when an index key cannot have a column of the type `column_type`.
    /// `base_type` is the type of the values of the column: `column_type`
    /// without its domains. CREATE INDEX makes an index. The UNIQUE and PRIMARY
    /// KEY constraints of CREATE TABLE and ALTER TABLE also make an index.
    ///
    /// SQLite indexes values of any type.
    fn check_index_key_type(&self, column_type: &TypeRef, base_type: &TypeRef) -> Result<()>;

    /// Checks the PRIMARY KEY and UNIQUE constraints of the new table `table`
    /// before the engine builds it from `columns` and `constraints`, the body
    /// of the CREATE TABLE as written. The engine calls it only for a table
    /// that is really created: not when IF NOT EXISTS finds the table, and not
    /// for the nested statements of VACUUM, which recreate tables that an
    /// older version accepted.
    ///
    /// SQLite accepts a key that names a column twice, and the engine gives
    /// SQLite's errors for a column the table does not have and for a second
    /// PRIMARY KEY. PostgreSQL refuses each of these with its own SQLSTATE
    /// and message.
    fn check_table_keys(
        &self,
        table: &str,
        columns: &[ast::ColumnDefinition],
        constraints: &[ast::NamedTableConstraint],
    ) -> Result<()>;
}
