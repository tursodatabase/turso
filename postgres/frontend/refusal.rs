//! PostgreSQL's errors for the statements that every dialect refuses.

use crate::error::sqlstate_error;
use turso_core::dialect::{InsertTargets, Refusal};
use turso_core::LimboError;
use turso_pg_catalog::errcodes::{
    ERRCODE_AMBIGUOUS_COLUMN, ERRCODE_GROUPING_ERROR, ERRCODE_INVALID_COLUMN_REFERENCE,
    ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_TABLE,
};

/// PostgreSQL's error for `refusal`.
pub(crate) fn refusal_error(refusal: Refusal<'_>) -> LimboError {
    match refusal {
        // checkInsertTargets (parse_target.c) and transformUpdateTargetList
        // (analyze.c) name the relation without its schema.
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
        // transformSetOperationTree (analyze.c) names the operator without
        // ALL.
        Refusal::CompoundColumnCount { operator } => {
            let operator = operator.split_whitespace().next().unwrap_or(operator);
            sqlstate_error(
                ERRCODE_SYNTAX_ERROR,
                format!("each {operator} query must have the same number of columns"),
                None,
            )
        }
        // findTargetlistEntrySQL92 (parse_clause.c).
        Refusal::PositionNotInSelectList {
            clause, position, ..
        } => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("{clause} position {position} is not in select list"),
            None,
        ),
        // check_agglevels_and_constraints (parse_agg.c) names the clause by
        // ParseExprKindName.
        Refusal::AggregateNotAllowed { clause, .. } => {
            let message = match clause {
                Some("JOIN/USING") => {
                    "aggregate functions are not allowed in JOIN conditions".to_string()
                }
                Some(clause) => format!("aggregate functions are not allowed in {clause}"),
                // FIXME(pg-typer-hooks): core does not name the clause of
                // the VALUES of an INSERT, for which PostgreSQL says
                // "VALUES". Each clause that binds an expression must name
                // itself to replace this text.
                None => "aggregate functions are not allowed here".to_string(),
            };
            sqlstate_error(ERRCODE_GROUPING_ERROR, message, None)
        }
        Refusal::NestedAggregate => sqlstate_error(
            ERRCODE_GROUPING_ERROR,
            "aggregate function calls cannot be nested",
            None,
        ),
        // FIXME(pg-composite): PostgreSQL reads the name of a table of the
        // query as the row of the table (a whole-row Var, makeWholeRowVar),
        // and as the value itself for a function in FROM that returns one
        // value. `t.*` in an expression is the same row. The engine has no
        // row value of a dialect that types.
        Refusal::MissingColumn {
            row_of_table: Some(table),
            ..
        } => LimboError::NotSupported(format!(
            "a reference to the row of table {table} is not supported"
        )),
        // errorMissingColumn (parse_relation.c) quotes an unqualified name
        // only.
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
        // errorMissingRTE (parse_relation.c).
        Refusal::UnknownQualifier { table, .. } => sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("missing FROM-clause entry for table \"{table}\""),
            None,
        ),
        // scanNSItemForColumn and colNameToVar (parse_relation.c) name the
        // column without its table.
        Refusal::AmbiguousColumn { column, .. } => sqlstate_error(
            ERRCODE_AMBIGUOUS_COLUMN,
            format!("column reference \"{column}\" is ambiguous"),
            None,
        ),
        // parserOpenTable (parse_relation.c).
        Refusal::MissingRelation { name } => sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{name}\" does not exist"),
            None,
        ),
        // infer_arbiter_indexes (plancat.c).
        Refusal::NoConflictTarget => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            "there is no unique or exclusion constraint matching the ON CONFLICT specification",
            None,
        ),
        // transformSubLink (parse_expr.c), for an EXPR_SUBLINK.
        Refusal::ScalarSubqueryColumnCount { .. } => sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            "subquery must return only one column",
            None,
        ),
    }
}

/// PostgreSQL's check of the count of values of an INSERT (transformInsertRow
/// in analyze.c). Without a column list, the values go to the first
/// columns, and the other columns get their defaults.
pub(crate) fn check_insert_value_count(
    targets: InsertTargets,
    columns: usize,
    values: usize,
) -> turso_core::Result<()> {
    let message = if values > columns {
        "INSERT has more expressions than target columns"
    } else if targets == InsertTargets::ColumnList {
        "INSERT has more target columns than expressions"
    } else {
        return Ok(());
    };
    Err(sqlstate_error(ERRCODE_SYNTAX_ERROR, message, None))
}
