//! The SQL text that a dialect stores for the tables and the indexes of a database.

use crate::ast::{self, Cmd, CreateTableBody, QualifiedName, Stmt};
use crate::dialect::{CreateIndex, StoredRewrite, TableChange};
use crate::schema::{BTreeTable, Schema};
use crate::Result;

/// How a dialect writes, reads and changes the SQL text of the tables and the indexes
/// in the rows of `sqlite_schema`. The catalog of SQLite (`crate::dialect::SqliteCatalog`)
/// keeps this text, and each catalog that forwards to it. Only the code of that catalog
/// calls these methods. A dialect whose catalog stores no text needs none of them.
#[turso_macros::delegatable(module = crate::dialect::stored_sql)]
pub trait StoredSql: Send + Sync {
    /// Parse a `sqlite_schema` `type='table'` row's SQL into a table
    /// definition, with the types of `schema`. Text without
    /// [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`] is SQLite text.
    // FIXME(pg-stored-text): the SQLite fallback goes with [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`].
    fn parse_table_sql(&self, schema: &Schema, sql: &str, root_page: i64) -> Result<BTreeTable>;

    /// Decode a storage-backed table's persisted SQL into its `CREATE TABLE`
    /// AST.
    ///
    /// Unlike [`crate::dialect::Dialect::parse`], this method receives SQL read from
    /// `sqlite_schema` and must recognize the representation produced by
    /// [`StoredSql::format_table_sql`] and
    /// [`StoredSql::format_rewritten_table_sql`].
    /// Text without [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`] is SQLite text.
    // FIXME(pg-stored-text): the SQLite fallback goes with [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`].
    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt>;

    /// Recover SQL that can be prepared to recreate a persisted table.
    ///
    /// The returned statement must create the table in the connection's main
    /// schema, even when the persisted statement originally qualified the
    /// source database. Text without [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`] is SQLite text.
    // FIXME(pg-stored-text): the SQLite fallback goes with [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`].
    fn table_sql_for_replay(&self, sql: &str) -> Result<String>;

    /// Produce the SQL text to store in `sqlite_schema` for a
    /// `CREATE TABLE`.
    ///
    /// `input` is the original statement text as the user wrote it, in the
    /// frontend's dialect; `tbl_name` and `body` are the translated AST.
    /// SQLite formats the AST. PostgreSQL stores `input` with
    /// [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`] before it.
    // FIXME(pg-stored-text): the prefix goes with [`crate::dialect::POSTGRES_TABLE_SQL_PREFIX`].
    fn format_table_sql(
        &self,
        input: &str,
        tbl_name: &QualifiedName,
        body: &CreateTableBody,
    ) -> Result<String>;

    /// The text to store for a `CREATE TABLE` whose AST the engine changed.
    ///
    /// SQLite prints the AST with [`crate::dialect::format_rewritten_table_sql`]. PostgreSQL stores a user
    /// table as the user's text, so it fails with 0A000 for a user table.
    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String>;

    /// Applies an `ALTER TABLE` change to the stored text of a table.
    /// Returns [`StoredRewrite::ByEngine`] for SQLite text, which core changes itself.
    /// In PostgreSQL, a user table with SQLite text is [`crate::LimboError::Corrupt`].
    fn rewrite_stored_table_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite>;

    /// Returns the text to store for a new index. SQLite stores `engine_sql`. PostgreSQL
    /// stores the user's text for an index with expressions, such as `ON t (lower(a))`,
    /// because the PostgreSQL parser cannot read the engine's printed expressions.
    fn format_index_sql(
        &self,
        index: &CreateIndex<'_>,
        engine_sql: String,
        idx_name: &ast::Name,
        tbl_name: &ast::Name,
    ) -> Result<String>;

    /// Parses the stored text of an index into its `CREATE INDEX` statement.
    fn parse_index_sql(&self, sql: &str) -> Result<Option<Cmd>>;

    /// Applies a table or column rename to the stored text of an index.
    /// Returns [`StoredRewrite::ByEngine`] for SQLite text, which core renames itself.
    fn rewrite_stored_index_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite>;
}
