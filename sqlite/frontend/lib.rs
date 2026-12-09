//! The SQLite frontend.
//!
//! [`SqliteDialect`] is the [`Dialect`] for SQLite: statements are SQLite
//! SQL and `sqlite_schema` rows are canonical SQLite text, parsed with the
//! SQLite parser.

mod typing;

use std::{ops::Range, sync::Arc};
use turso_core::dialect::{CastSource, TypeRef};
use turso_core::schema::{ForeignKeyTargetProblem, TypeDef};
use turso_core::{ast, Dialect, DialectChecks, DialectTyping, Result};
use turso_parser::{lexer::Lexer, parser::Parser, token::TokenType};

pub use turso_core::dialect::{SQLITE_VERSION, SQLITE_VERSION_NUMBER};
pub use typing::type_of as sqlite_type_of;

/// The SQLite dialect.
pub struct SqliteDialect;

impl Dialect for SqliteDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        // CURRENT_DATE, CURRENT_TIME and CURRENT_TIMESTAMP are literals of
        // their own in the syntax tree. SQLite has no other such keyword.
        false
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        // The engine knows the date and time functions, which are the only
        // functions of SQLite that are stable in a statement.
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        typing::type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn parse(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        self.parse_internal(sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        let mut parser = Parser::new(sql.as_bytes());
        let cmd = parser.next_cmd()?;
        Ok((cmd, parser.offset()))
    }

    fn parse_internal_column_definition(&self, sql: &str) -> Result<ast::ColumnDefinition> {
        Ok(Parser::new(sql.as_bytes()).parse_column_definition(true)?)
    }

    fn parameter_marker_ranges(&self, sql: &str) -> Result<Vec<Range<usize>>> {
        let mut markers = Vec::new();
        for token in Lexer::new(sql.as_bytes()) {
            let token = token?;
            if token.token_type == TokenType::TK_VARIABLE {
                let start = token.value.as_ptr() as usize - sql.as_ptr() as usize;
                markers.push(start..start + token.value.len());
            }
        }
        Ok(markers)
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn format_view_sql(
        &self,
        _input: &str,
        stmt: &turso_core::ast::Stmt,
    ) -> turso_core::Result<String> {
        turso_core::dialect::format_view_sql(stmt)
    }

    fn parse_view_sql(&self, sql: &str) -> turso_core::Result<turso_core::ast::Stmt> {
        turso_core::dialect::reject_postgres_schema_sql(sql)?;
        turso_core::dialect::parse_view_sql(self, sql)
    }

    fn format_index_sql(
        &self,
        _input: &str,
        stmt: &turso_core::ast::Stmt,
    ) -> turso_core::Result<String> {
        Ok(stmt.to_string())
    }

    fn parse_index_sql(&self, sql: &str) -> turso_core::Result<turso_core::ast::Stmt> {
        turso_core::dialect::reject_postgres_schema_sql(sql)?;
        turso_core::dialect::parse_index_sql(self, sql)
    }

    fn altered_table_sql(
        &self,
        _stored_sql: &str,
        _statement: &str,
        rebuilt_sql: &str,
    ) -> turso_core::Result<String> {
        Ok(rebuilt_sql.to_string())
    }

    fn checks(&self) -> &dyn DialectChecks {
        self
    }

    fn typing(&self) -> &dyn DialectTyping {
        self
    }
}
/// SQLite types expressions during code generation, with no dialect types.
impl DialectTyping for SqliteDialect {
    fn type_expr(&self, _expr: &mut ast::Expr, _context: &dyn ast::TypingContext) -> Result<()> {
        Ok(())
    }

    fn expr_type(
        &self,
        _expr: &ast::Expr,
        _context: &dyn ast::TypingContext,
    ) -> Option<ast::DialectType> {
        None
    }

    fn function(&self, _function: ast::FunctionId) -> turso_core::dialect::FunctionInfo {
        unreachable!("SqliteDialect writes no typed calls")
    }

    // SQLite has no dialect types, so the engine's rules type every part.
    fn untyped(&self, _part: turso_core::dialect::Untyped) -> Result<()> {
        Ok(())
    }

    fn declared_type(&self, _name: &str) -> Option<ast::DialectType> {
        None
    }

    fn common_type(&self, _inputs: &[ast::DialectType]) -> Option<ast::DialectType> {
        unreachable!("SqliteDialect assigns no dialect types")
    }

    fn coerce(
        &self,
        _expr: &ast::Expr,
        _from: ast::DialectType,
        _to: ast::DialectType,
        _context: turso_core::dialect::CastContext,
        _engine: &dyn ast::TypingContext,
    ) -> Option<ast::Expr> {
        unreachable!("SqliteDialect assigns no dialect types")
    }
}

/// SQLite accepts each of these statements.
impl DialectChecks for SqliteDialect {
    fn validate_attach(&self) -> Result<()> {
        Ok(())
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Ok(())
    }

    fn check_column_type(
        &self,
        _column: &str,
        _type_def: &TypeDef,
        _array_dimensions: u32,
    ) -> Result<()> {
        Ok(())
    }

    fn check_domain_base_type(&self, _type_def: &TypeDef) -> Result<()> {
        Ok(())
    }

    fn check_ctas_column_type(&self, _column: &str, _type_name: Option<&str>) -> Result<()> {
        Ok(())
    }

    fn check_string_literal_comparison(&self, _type_name: &str) -> Result<()> {
        Ok(())
    }

    fn check_column_default(
        &self,
        _column_name: &str,
        _source: &dyn Fn() -> CastSource,
        _column_type: &TypeRef,
    ) -> Result<()> {
        Ok(())
    }

    /// SQLite accepts every foreign key target, without looking it up. A
    /// write with foreign keys on then fails with "foreign key mismatch".
    fn check_foreign_key_target<'a>(
        &self,
        _problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_condition_type(
        &self,
        _construct: &str,
        _condition: &ast::Expr,
        _source: &dyn Fn() -> CastSource,
        _domain: &dyn Fn() -> Option<String>,
        _condition_type: &TypeRef,
    ) -> Result<()> {
        Ok(())
    }

    fn check_index_key_type(&self, _column_type: &TypeRef, _base_type: &TypeRef) -> Result<()> {
        Ok(())
    }
}
