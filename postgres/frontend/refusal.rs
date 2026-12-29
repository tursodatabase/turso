//! PostgreSQL's errors for the statements that every dialect refuses.

use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use turso_core::ast::RelationKind;
use turso_core::dialect::{DropOfColumnReason, Refusal, SelfReference};
use turso_core::LimboError;
use turso_pg_parser::errcodes::{
    ERRCODE_AMBIGUOUS_ALIAS, ERRCODE_AMBIGUOUS_COLUMN, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_GROUPING_ERROR, ERRCODE_INVALID_COLUMN_REFERENCE, ERRCODE_INVALID_RECURSION,
    ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE, ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WINDOWING_ERROR, ERRCODE_WRONG_OBJECT_TYPE,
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
        Refusal::NotASequence { relation, kind } => sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            format!("cannot open relation \"{relation}\""),
            Some(format!(
                "This operation is not supported for {}.",
                relation_kinds(kind)
            )),
        ),
        Refusal::SequenceNotInSchemaOfTable => sqlstate_error(
            ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            "sequence must be in same schema as table it is linked to",
            None,
        ),
        Refusal::SequenceNotOwnedByOwnerOfTable => sqlstate_error(
            ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            "sequence must have same owner as table it is linked to",
            None,
        ),
        // PostgreSQL lets a view own a sequence. A table that gets here is not a table that
        // PostgreSQL has.
        Refusal::SequenceOwnedByRelation {
            relation,
            kind: RelationKind::View | RelationKind::Table,
        } => sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("a sequence that relation \"{relation}\" owns is not supported"),
            None,
        ),
        Refusal::SequenceOwnedByRelation { relation, kind } => sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            format!("sequence cannot be owned by relation \"{relation}\""),
            Some(format!(
                "This operation is not supported for {}.",
                relation_kinds(kind)
            )),
        ),
        Refusal::SequenceOwnerIsOneName => sqlstate_error_with_hint(
            ERRCODE_SYNTAX_ERROR,
            "invalid OWNED BY option",
            "Specify OWNED BY table.column or OWNED BY NONE.",
        ),
        Refusal::SequenceOwnerRepeated => sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            "conflicting or redundant options",
            None,
        ),
    }
}

/// The relations of `kind`, in the words of PostgreSQL's `errdetail_relkind_not_supported`.
fn relation_kinds(kind: RelationKind) -> &'static str {
    match kind {
        RelationKind::Table => "tables",
        RelationKind::View => "views",
        RelationKind::MaterializedView => "materialized views",
        RelationKind::Sequence => "sequences",
        RelationKind::Index => "indexes",
    }
}
