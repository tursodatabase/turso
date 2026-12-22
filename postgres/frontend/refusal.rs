//! PostgreSQL's errors for the statements that every dialect refuses.

use crate::error::sqlstate_error;
use turso_core::dialect::{Refusal, SelfReference};
use turso_core::LimboError;
use turso_pg_catalog::errcodes::{
    ERRCODE_AMBIGUOUS_COLUMN, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_GROUPING_ERROR,
    ERRCODE_INVALID_COLUMN_REFERENCE, ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WINDOWING_ERROR,
};

/// PostgreSQL's error for `refusal`.
pub(crate) fn refusal_error(refusal: Refusal<'_>) -> LimboError {
    match refusal {
        // PostgreSQL names the relation without its schema.
        Refusal::MissingInsertColumn { table, column }
        | Refusal::MissingUpdateColumn { table, column, .. }
        | Refusal::MissingUpsertColumn { table, column } => sqlstate_error(
            ERRCODE_UNDEFINED_COLUMN,
            format!(
                "column \"{column}\" of relation \"{}\" does not exist",
                table.name()
            ),
            None,
        ),
        // PostgreSQL names the operator without ALL.
        Refusal::CompoundColumnCount { operator } => {
            let operator = operator.split_whitespace().next().unwrap_or(operator);
            sqlstate_error(
                ERRCODE_SYNTAX_ERROR,
                format!("each {operator} query must have the same number of columns"),
                None,
            )
        }
        Refusal::PositionNotInSelectList {
            clause, position, ..
        } => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("{clause} position {position} is not in select list"),
            None,
        ),
        Refusal::AggregateNotAllowed { clause, .. } => {
            let message = match clause {
                Some("JOIN/USING") => {
                    "aggregate functions are not allowed in JOIN conditions".to_string()
                }
                Some(clause) => format!("aggregate functions are not allowed in {clause}"),
                // FIXME(pg-typer-hooks): for `INSERT INTO t VALUES (count(*))` PostgreSQL says
                // "not allowed in VALUES". Core does not name that clause. Each clause that binds
                // an expression must name itself.
                None => "aggregate functions are not allowed here".to_string(),
            };
            sqlstate_error(ERRCODE_GROUPING_ERROR, message, None)
        }
        Refusal::AggregateOrWindowInSchemaExpr { window, kind, .. } => {
            let place = match kind {
                SelfReference::Check => "check constraints",
                SelfReference::PartialIndexWhere => "index predicates",
                SelfReference::IndexExpression => "index expressions",
                SelfReference::GeneratedColumn => "column generation expressions",
                SelfReference::RowSecurityPolicy => "policy expressions",
            };
            if window {
                sqlstate_error(
                    ERRCODE_WINDOWING_ERROR,
                    format!("window functions are not allowed in {place}"),
                    None,
                )
            } else {
                sqlstate_error(
                    ERRCODE_GROUPING_ERROR,
                    format!("aggregate functions are not allowed in {place}"),
                    None,
                )
            }
        }
        // FIXME(pg-composite): PostgreSQL reads `t` in `SELECT t FROM t` as the whole row, and
        // `t.*` too. Core has no row value for typed dialects.
        Refusal::MissingColumn {
            row_of_table: Some(table),
            ..
        } => LimboError::NotSupported(format!(
            "a reference to the row of table {table} is not supported"
        )),
        // PostgreSQL quotes only an unqualified name.
        Refusal::MissingColumn {
            table: Some(table),
            column,
            row_of_table: None,
        } => sqlstate_error(
            ERRCODE_UNDEFINED_COLUMN,
            format!("column {table}.{column} does not exist"),
            None,
        ),
        Refusal::MissingColumn {
            table: None,
            column,
            row_of_table: None,
        } => sqlstate_error(
            ERRCODE_UNDEFINED_COLUMN,
            format!("column \"{column}\" does not exist"),
            None,
        ),
        Refusal::UnknownQualifier { table, .. } => sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("missing FROM-clause entry for table \"{table}\""),
            None,
        ),
        // PostgreSQL names the column without its table.
        Refusal::AmbiguousColumn { column, .. } => sqlstate_error(
            ERRCODE_AMBIGUOUS_COLUMN,
            format!("column reference \"{column}\" is ambiguous"),
            None,
        ),
        Refusal::MissingRelation { name } => sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{name}\" does not exist"),
            None,
        ),
        Refusal::NoConflictTarget => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            "there is no unique or exclusion constraint matching the ON CONFLICT specification",
            None,
        ),
        Refusal::ScalarSubqueryColumnCount { .. } => sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            "subquery must return only one column",
            None,
        ),
        // FIXME(pg-storage-names): core reserves the prefixes sqlite_ and __turso_.
        // PostgreSQL accepts `CREATE TABLE sqlite_x (a int)`.
        Refusal::ReservedObjectName { name } => sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "the name \"{name}\" is not supported: tursopg keeps the name prefixes \
                 sqlite_ and __turso_ for its own objects"
            ),
            None,
        ),
        Refusal::MissingForeignKeyColumn { column } => missing_foreign_key_column(column),
        // validateFkOnDeleteSetColumns (tablecmds.c).
        Refusal::DeleteSetColumnNotInKey { column } => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("column \"{column}\" referenced in ON DELETE SET action must be part of foreign key"),
            None,
        ),
    }
}

/// PostgreSQL's error for `column`, a foreign key column that its table does not have
/// (transformColumnNameList in tablecmds.c). Every table has the system columns, and a
/// foreign key cannot use one.
pub(crate) fn missing_foreign_key_column(column: &str) -> LimboError {
    if turso_pg_parser::translator::is_system_column(column) {
        return sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "system columns cannot be used in foreign keys",
            None,
        );
    }
    sqlstate_error(
        ERRCODE_UNDEFINED_COLUMN,
        format!("column \"{column}\" referenced in foreign key constraint does not exist"),
        None,
    )
}
