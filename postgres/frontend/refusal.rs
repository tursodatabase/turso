//! PostgreSQL's errors for the statements that every dialect refuses.

use crate::error::{dialect_error, sqlstate_error, sqlstate_error_with_hint};
use turso_core::dialect::{DropOfColumnReason, Refusal, SelfReference, WindowPart};
use turso_core::LimboError;
use turso_pg_parser::errcodes::{
    ERRCODE_AMBIGUOUS_ALIAS, ERRCODE_AMBIGUOUS_COLUMN, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_GENERATED_ALWAYS, ERRCODE_GROUPING_ERROR,
    ERRCODE_INVALID_COLUMN_REFERENCE, ERRCODE_INVALID_RECURSION, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_OBJECT, ERRCODE_UNDEFINED_TABLE,
    ERRCODE_WINDOWING_ERROR,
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
        // PostgreSQL checks this in parseCheckAggregates (parse_agg.c).
        Refusal::GroupedRecursiveTerm { aggregates: true } => sqlstate_error(
            ERRCODE_INVALID_RECURSION,
            "aggregate functions are not allowed in a recursive query's recursive term",
            None,
        ),
        // FIXME(pg-recursive-union): core runs the recursive term once for each row, so GROUP BY
        // would see one row. In PostgreSQL it groups all rows of an iteration.
        Refusal::GroupedRecursiveTerm { aggregates: false } => sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "GROUP BY in the recursive term of a recursive query is not supported",
            None,
        ),
        // FIXME(pg-recursive-union): the window would see one row, for the same reason.
        Refusal::WindowInRecursiveTerm => sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a window function in the recursive term of a recursive query is not supported",
            None,
        ),
        Refusal::PositionNotInSelectList {
            clause, position, ..
        } => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("{clause} position {position} is not in select list"),
            None,
        ),
        Refusal::SetOperationSortTerm => dialect_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "invalid UNION/INTERSECT/EXCEPT ORDER BY clause".to_string(),
            Some("Only result column names can be used, not expressions or functions.".to_string()),
            Some(
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause."
                    .to_string(),
            ),
        ),
        Refusal::AggregateNotAllowed { clause, .. }
        | Refusal::WindowCallNotAllowed { clause, .. } => {
            let (code, calls) = match refusal {
                Refusal::AggregateNotAllowed { .. } => (ERRCODE_GROUPING_ERROR, "aggregate"),
                _ => (ERRCODE_WINDOWING_ERROR, "window"),
            };
            let place = match clause {
                Some("JOIN/ON" | "JOIN/USING") => "in JOIN conditions".to_string(),
                Some("LATERAL") => "in FROM clause of their own query level".to_string(),
                Some("WHEN") => "in trigger WHEN conditions".to_string(),
                Some(clause) => format!("in {clause}"),
                // FIXME(pg-typer-hooks): for `INSERT INTO t VALUES (count(*))` PostgreSQL says
                // "not allowed in VALUES". Core does not name that clause. Each clause that binds
                // an expression must name itself.
                None => "here".to_string(),
            };
            sqlstate_error(
                code,
                format!("{calls} functions are not allowed {place}"),
                None,
            )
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
        Refusal::MissingWindow { name } => sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!("window \"{name}\" does not exist"),
            None,
        ),
        Refusal::DuplicateWindow { name } => sqlstate_error(
            ERRCODE_WINDOWING_ERROR,
            format!("window \"{name}\" is already defined"),
            None,
        ),
        Refusal::WindowOverride { window, part } => {
            let message = match part {
                WindowPart::PartitionBy => {
                    format!("cannot override PARTITION BY clause of window \"{window}\"")
                }
                WindowPart::OrderBy => {
                    format!("cannot override ORDER BY clause of window \"{window}\"")
                }
                WindowPart::Frame { .. } => {
                    format!("cannot copy window \"{window}\" because it has a frame clause")
                }
            };
            if let WindowPart::Frame {
                only_parentheses: true,
            } = part
            {
                return sqlstate_error_with_hint(
                    ERRCODE_WINDOWING_ERROR,
                    message,
                    "Omit the parentheses in this OVER clause.",
                );
            }
            sqlstate_error(ERRCODE_WINDOWING_ERROR, message, None)
        }
        // FIXME(pg-window): the aggregate and the window run in different queries, and the subquery
        // needs a value from both. A subquery that can run after the window would replace this.
        Refusal::OuterAggregateInWindowQuery { .. } => LimboError::NotSupported(
            "a subquery that reads an aggregate of the query around it is not supported in a \
             query with window functions"
                .to_string(),
        ),
        // PostgreSQL quotes only an unqualified name.
        Refusal::MissingColumn {
            table: Some(table),
            column,
        } => sqlstate_error(
            ERRCODE_UNDEFINED_COLUMN,
            format!("column {table}.{column} does not exist"),
            None,
        ),
        Refusal::MissingColumn {
            table: None,
            column,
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
        Refusal::AmbiguousTable { table } => sqlstate_error(
            ERRCODE_AMBIGUOUS_ALIAS,
            format!("table reference \"{table}\" is ambiguous"),
            None,
        ),
        // FIXME(pg-composite): PostgreSQL fails with 42809 when the name is of a composite type,
        // which is a relation in `pg_class` and not in the schema of the engine. DROP ... IF EXISTS
        // of such a name skips the error that PostgreSQL gives. The refusal has only the name, and
        // a name lookup that asks the dialect for the relations of its own kinds would replace this.
        Refusal::MissingRelation { name } => sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{name}\" does not exist"),
            None,
        ),
        // FIXME(pg-predtest): PostgreSQL uses a partial index when the target's WHERE implies
        // the index's WHERE (predicate_implied_by in predtest.c). Core only compares the two
        // as written. It also fails here with 0A000 when PostgreSQL finds no index: for the
        // index `(a) WHERE b > 0`, PostgreSQL fails `ON CONFLICT (a) WHERE b < 0` with 42P10.
        Refusal::NoConflictTarget {
            partial_index_has_other_where: true,
        } => sqlstate_error_with_hint(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "ON CONFLICT with a WHERE that is not written as the WHERE of the partial index is not supported",
            "Use the same WHERE as in CREATE UNIQUE INDEX.",
        ),
        Refusal::NoConflictTarget {
            partial_index_has_other_where: false,
        } => sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            "there is no unique or exclusion constraint matching the ON CONFLICT specification",
            None,
        ),
        Refusal::ScalarSubqueryColumnCount { .. } => sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            "subquery must return only one column",
            None,
        ),
        // PostgreSQL: `UPDATE t SET (a, b) = (SELECT 1)` fails with 42601.
        Refusal::SetValueCount { .. } => sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            "number of columns does not match number of values",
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
        Refusal::InsertValueCount {
            columns, values, ..
        } => sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            if values > columns {
                "INSERT has more expressions than target columns"
            } else {
                "INSERT has more target columns than expressions"
            },
            None,
        ),
        Refusal::InsertIntoGeneratedColumn { column } => sqlstate_error(
            ERRCODE_GENERATED_ALWAYS,
            format!("cannot insert a non-DEFAULT value into column \"{column}\""),
            Some(format!("Column \"{column}\" is a generated column.")),
        ),
        Refusal::UpdateOfGeneratedColumn { column } => sqlstate_error(
            ERRCODE_GENERATED_ALWAYS,
            format!("column \"{column}\" can only be updated to DEFAULT"),
            Some(format!("Column \"{column}\" is a generated column.")),
        ),
        Refusal::DropOfConstraintIndex {
            index,
            table,
            constraint,
        } => {
            // In PostgreSQL the index has the name of its constraint.
            let constraint = constraint.unwrap_or(index);
            sqlstate_error_with_hint(
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
                format!(
                    "cannot drop index {index} because constraint {constraint} on table {table} requires it"
                ),
                format!("You can drop constraint {constraint} on table {table} instead."),
            )
        }
        // FIXME(pg-drop-column-constraints): PostgreSQL drops each constraint and index of
        // the table that uses the column (ATExecDropColumn in tablecmds.c deletes the column
        // and what depends on it with DEPENDENCY_AUTO), and it accepts a table with no
        // columns or with only generated columns. Core keeps the constraint or index, and
        // needs one column that is not generated, so it refuses the drop.
        Refusal::DropOfColumn {
            table,
            column,
            reason,
        } => {
            let reason = match reason {
                DropOfColumnReason::OnlyColumn => "the table has no other column".to_string(),
                DropOfColumnReason::OnlyGeneratedColumnsLeft => {
                    "each other column of the table is a generated column".to_string()
                }
                DropOfColumnReason::PrimaryKey => {
                    "the primary key of the table uses the column".to_string()
                }
                DropOfColumnReason::Unique => {
                    "a UNIQUE constraint of the table uses the column".to_string()
                }
                DropOfColumnReason::IndexKey { index, .. }
                | DropOfColumnReason::IndexExpression { index }
                | DropOfColumnReason::PartialIndexWhere { index } => {
                    format!("the index \"{index}\" uses the column")
                }
                DropOfColumnReason::Check => {
                    "a CHECK constraint of the table uses the column".to_string()
                }
            };
            sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "DROP COLUMN of column \"{column}\" of table \"{table}\" is not supported: \
                     {reason}"
                ),
                None,
            )
        }
    }
}
