//! A dialect for unit tests that cannot parse SQL.
//!
//! Core has no SQL parser of its own; the frontends supply it. Unit tests
//! that need a dialect but no SQL use this one, so a test that parses by
//! accident fails with the SQL it was asked to parse.

use crate::ast;
use crate::dialect::{CastSource, Dialect, DialectChecks, TypeRef};
use crate::schema::{ForeignKeyTargetProblem, TypeDef};
use crate::sync::Arc;
use crate::{LimboError, Result};
use std::ops::Range;

pub(crate) struct DialectThatCannotParse;

impl Dialect for DialectThatCannotParse {
    fn ident_rules(&self) -> &'static dyn crate::schema::ident::IdentRules {
        crate::schema::ident::SqliteIdentRules::get()
    }

    fn type_of(
        &self,
        expr: &crate::ast::Expr,
        typer: &crate::dialect::ExprTyper,
    ) -> crate::dialect::ExprType {
        crate::translate::expr::expr_type::type_of_for_tests(expr, typer)
    }

    fn name(&self) -> &'static str {
        "cannot-parse"
    }

    fn parse(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        self.parse_internal(sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        Err(asked_to_parse(sql))
    }

    fn parse_internal_column_definition(&self, sql: &str) -> Result<ast::ColumnDefinition> {
        Err(asked_to_parse(sql))
    }

    fn parameter_marker_ranges(&self, sql: &str) -> Result<Vec<Range<usize>>> {
        Err(asked_to_parse(sql))
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(DialectThatCannotParse)
    }

    fn checks(&self) -> &dyn DialectChecks {
        self
    }

    fn drop_column_in_constraint(&self) -> crate::dialect::DropColumnInConstraint {
        crate::dialect::DropColumnInConstraint::Refuse
    }

    fn column_dependents(
        &self,
        _schema: &crate::schema::Schema,
        _namespace: crate::namespace::NamespaceId,
        _table: &crate::schema::BTreeTable,
        _column_index: usize,
    ) -> crate::Result<Vec<crate::ColumnDependent>> {
        Ok(Vec::new())
    }
}

/// Unit tests attach databases through the API, so ATTACH is permitted. This
/// dialect parses no statement that reaches the other checks, so they accept,
/// as in SQLite.
impl DialectChecks for DialectThatCannotParse {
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

    fn check_drop_only_column(&self, column_name: &str) -> Result<()> {
        Err(LimboError::ParseError(format!(
            "cannot drop column \"{column_name}\": no other columns exist"
        )))
    }
}

fn asked_to_parse(sql: &str) -> LimboError {
    LimboError::ParseError(format!("asked to parse: {sql}"))
}
