//! The errors of statements that every dialect refuses.

use crate::ast::RelationKind;
use crate::schema::Table;
use crate::LimboError;

/// A statement that every dialect refuses. Each dialect picks the message and code
/// ([super::Dialect::refusal_error]).
#[derive(Debug, Clone, Copy)]
pub enum Refusal<'a> {
    /// An INSERT column list names a column that `table` does not have.
    MissingInsertColumn { table: &'a Table, column: &'a str },
    /// An UPDATE SET names a column that `table` does not have.
    /// - `written_table`: the table name as written.
    MissingUpdateColumn {
        table: &'a Table,
        written_table: &'a str,
        column: &'a str,
    },
    /// An ON CONFLICT DO UPDATE SET names a column that `table` does not have.
    MissingUpsertColumn { table: &'a Table, column: &'a str },
    /// The arms of a set operation have different column counts.
    /// - `operator`: as written, such as `UNION ALL`.
    CompoundColumnCount { operator: &'a str },
    /// The recursive term of a recursive CTE has an aggregate or GROUP BY, such as
    /// `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT max(n) FROM r) SELECT * FROM r`.
    /// - `aggregates`: it has an aggregate. PostgreSQL refuses only that, and Turso refuses
    ///   both.
    GroupedRecursiveTerm { aggregates: bool },
    /// An ORDER BY or GROUP BY position is out of range.
    /// - `compound`: the ORDER BY of a set operation.
    PositionNotInSelectList {
        clause: &'a str,
        position: i64,
        columns: usize,
        compound: bool,
    },
    /// An aggregate in a clause that cannot compute it, such as `WHERE sum(a) > 1`.
    /// - `clause`: such as `WHERE` or `FILTER`, when the caller knows it.
    AggregateNotAllowed {
        function: &'a str,
        clause: Option<&'static str>,
    },
    /// An aggregate or window call in a schema expression, such as `CHECK (sum(a) > 0)`.
    AggregateOrWindowInSchemaExpr {
        window: bool,
        kind: super::SelfReference,
    },
    /// No table in scope has `column`. `table` is the written qualifier, if any.
    MissingColumn {
        table: Option<&'a str>,
        column: &'a str,
    },
    /// No table in scope has the qualifier `table`.
    UnknownQualifier { table: &'a str, column: &'a str },
    /// More than one table in scope has `column`. `table` is the qualifier, if any.
    AmbiguousColumn {
        table: Option<&'a str>,
        column: &'a str,
    },
    /// More than one table of one query has the name `table`, which stands for the row of a table.
    /// Example: `SELECT t FROM t, other.t`.
    AmbiguousTable { table: &'a str },
    /// No relation has the written name `name`.
    MissingRelation { name: &'a str },
    /// A scalar subquery has `columns` columns instead of one.
    /// - `in_result_list`: the subquery is a result column.
    ScalarSubqueryColumnCount {
        columns: usize,
        in_result_list: bool,
    },
    /// No unique index matches the ON CONFLICT target.
    /// - `partial_index_has_other_where`: a partial unique index has the target's columns, but
    ///   its WHERE is written differently. With the index `(a) WHERE b > 0`, PostgreSQL accepts
    ///   `ON CONFLICT (a) WHERE b > 5`. Turso fails with 0A000.
    NoConflictTarget { partial_index_has_other_where: bool },
    /// The number of values does not match the number of columns.
    /// Example: `UPDATE t SET (a, b) = (1, 2, 3)`.
    SetValueCount { columns: usize, values: usize },
    /// A new object name uses the engine's reserved prefix
    /// ([crate::namespace::is_reserved_object_name]), such as `CREATE TABLE sqlite_x (a)`.
    ReservedObjectName { name: &'a str },
    /// ALTER TABLE DROP COLUMN of a column that core cannot remove from the table, because
    /// of `reason`. PostgreSQL drops the column, and the constraints and indexes that use
    /// it. Turso fails with 0A000.
    /// - `table`: as written.
    DropOfColumn {
        table: &'a str,
        column: &'a str,
        reason: DropOfColumnReason<'a>,
    },
    /// ALTER SEQUENCE of `relation`, which is not a sequence, such as a table.
    NotASequence {
        relation: &'a str,
        kind: RelationKind,
    },
    /// ALTER SEQUENCE ... OWNED BY a column of a table in another schema than the sequence,
    /// such as `ALTER SEQUENCE a.s OWNED BY b.t.c`.
    SequenceNotInSchemaOfTable,
    /// ALTER SEQUENCE ... OWNED BY a column of a table whose owner is not the owner of the
    /// sequence.
    SequenceNotOwnedByOwnerOfTable,
    /// ALTER SEQUENCE ... OWNED BY a column of `relation`, which is not a table that can own
    /// a sequence, such as an index or another sequence.
    SequenceOwnedByRelation {
        relation: &'a str,
        kind: RelationKind,
    },
    /// ALTER SEQUENCE ... OWNED BY one name that is not the word NONE, such as
    /// `OWNED BY "NONE"`.
    SequenceOwnerIsOneName,
    /// ALTER SEQUENCE with OWNED BY more than once.
    SequenceOwnerRepeated,
}

/// Why core cannot remove a column from its table ([Refusal::DropOfColumn]).
#[derive(Debug, Clone, Copy)]
pub enum DropOfColumnReason<'a> {
    /// The table has no other column.
    OnlyColumn,
    /// Each other column of the table is a generated column.
    OnlyGeneratedColumnsLeft,
    /// The column is in the PRIMARY KEY.
    PrimaryKey,
    /// The column is in a UNIQUE constraint.
    Unique,
    /// The column is a key of `index`.
    /// - `position`: of the key in the index, from 0.
    /// - `table_position`: of the column in the table, from 0.
    IndexKey {
        index: &'a str,
        position: usize,
        table_position: usize,
    },
    /// An expression of `index` reads the column, such as `(a + 1)`.
    IndexExpression { index: &'a str },
    /// The WHERE clause of `index` reads the column.
    PartialIndexWhere { index: &'a str },
    /// A CHECK constraint of the table or of another column reads the column, such as
    /// `CHECK (a < b)`.
    Check,
}

impl Refusal<'_> {
    /// SQLite's error for the refusal.
    pub fn sqlite_error(&self) -> LimboError {
        let variant = match self {
            Self::MissingInsertColumn { .. }
            | Self::MissingUpdateColumn { .. }
            | Self::MissingUpsertColumn { .. }
            | Self::MissingColumn { .. }
            | Self::UnknownQualifier { .. } => LimboError::UndefinedColumn,
            Self::MissingRelation { .. } => LimboError::UndefinedTable,
            Self::AmbiguousColumn { .. } | Self::AmbiguousTable { .. } => {
                LimboError::AmbiguousColumn
            }
            Self::AggregateNotAllowed { .. }
            | Self::AggregateOrWindowInSchemaExpr { window: false, .. } => {
                LimboError::MisusedAggregate
            }
            Self::AggregateOrWindowInSchemaExpr { window: true, .. } => {
                LimboError::MisusedWindowFunction
            }
            Self::PositionNotInSelectList { .. } => LimboError::InvalidColumnReference,
            Self::CompoundColumnCount { .. }
            | Self::GroupedRecursiveTerm { .. }
            | Self::ScalarSubqueryColumnCount { .. }
            | Self::NoConflictTarget { .. }
            | Self::SetValueCount { .. }
            | Self::ReservedObjectName { .. } => LimboError::ParseError,
            Self::DropOfColumn {
                reason: DropOfColumnReason::IndexExpression { .. },
                ..
            } => LimboError::UndefinedColumn,
            Self::DropOfColumn { .. }
            | Self::NotASequence { .. }
            | Self::SequenceNotInSchemaOfTable
            | Self::SequenceNotOwnedByOwnerOfTable
            | Self::SequenceOwnedByRelation { .. }
            | Self::SequenceOwnerIsOneName
            | Self::SequenceOwnerRepeated => LimboError::ParseError,
        };
        variant(match self {
            Self::MissingInsertColumn { table, column } => {
                format!("table {} has no column named {column}", table.legacy_name())
            }
            Self::MissingUpdateColumn {
                written_table,
                column,
                ..
            } => format!("no such column: {written_table}.{column}"),
            Self::MissingUpsertColumn { column, .. } => format!("no such column: {column}"),
            Self::CompoundColumnCount { operator } => format!(
                "SELECTs to the left and right of {operator} do not have the same number of result columns"
            ),
            Self::GroupedRecursiveTerm { .. } => {
                "recursive aggregate queries not supported".to_string()
            }
            Self::PositionNotInSelectList {
                clause,
                columns,
                compound: false,
                ..
            } => format!("1st {clause} term out of range - should be between 1 and {columns}"),
            Self::PositionNotInSelectList {
                position,
                columns,
                compound: true,
                ..
            } => format!(
                "{position} ORDER BY term out of range - should be between 1 and {columns}"
            ),
            Self::AggregateNotAllowed {
                clause: Some("GROUP BY"),
                ..
            } => "aggregate functions are not allowed in the GROUP BY clause".to_string(),
            Self::AggregateNotAllowed { function, .. } => {
                format!("misuse of aggregate function {function}()")
            }
            Self::AggregateOrWindowInSchemaExpr { window, .. } => format!(
                "misuse of {} function",
                if *window { "window" } else { "aggregate" }
            ),
            Self::MissingColumn {
                table: Some(table),
                column,
            }
            | Self::UnknownQualifier { table, column } => {
                format!("no such column: {table}.{column}")
            }
            Self::MissingColumn {
                table: None,
                column,
            } => format!("no such column: {column}"),
            Self::AmbiguousColumn {
                table: Some(table),
                column,
            } => format!("ambiguous column name: {table}.{column}"),
            Self::AmbiguousColumn {
                table: None,
                column,
            } => format!("ambiguous column name: {column}"),
            Self::AmbiguousTable { table } => format!("ambiguous table name: {table}"),
            Self::MissingRelation { name } => format!("no such table: {name}"),
            Self::ScalarSubqueryColumnCount {
                in_result_list: true,
                ..
            } => "row value misused".to_string(),
            Self::ScalarSubqueryColumnCount {
                columns,
                in_result_list: false,
            } => format!("sub-select returns {columns} columns - expected 1"),
            Self::NoConflictTarget { .. } => {
                "ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint".to_string()
            }
            Self::SetValueCount { columns, values } => {
                format!("{columns} columns assigned {values} values")
            }
            Self::ReservedObjectName { name } => {
                format!("Object name reserved for internal use: {name}")
            }
            Self::DropOfColumn {
                table,
                column,
                reason,
            } => match reason {
                DropOfColumnReason::OnlyColumn => {
                    format!("cannot drop column \"{column}\": no other columns exist")
                }
                DropOfColumnReason::OnlyGeneratedColumnsLeft => format!(
                    "error in table {table} after drop column: must have at least one non-generated column"
                ),
                DropOfColumnReason::PrimaryKey => {
                    format!("cannot drop column \"{column}\": PRIMARY KEY")
                }
                DropOfColumnReason::Unique => {
                    format!("cannot drop column \"{column}\": UNIQUE")
                }
                DropOfColumnReason::IndexKey {
                    index,
                    position,
                    table_position,
                } => format!(
                    "cannot drop column \"{column}\": it is referenced in the index {index}; position in index is {position}, position in table is {table_position}"
                ),
                DropOfColumnReason::IndexExpression { index } => format!(
                    "error in index {index} after drop column: no such column: {column}"
                ),
                DropOfColumnReason::PartialIndexWhere { .. } => {
                    format!("cannot drop column \"{column}\": indexed")
                }
                DropOfColumnReason::Check => {
                    format!("error in table {table} after drop column: no such column: {column}")
                }
            },
            Self::NotASequence { relation, .. } => {
                format!("cannot open relation \"{relation}\"")
            }
            Self::SequenceNotInSchemaOfTable => {
                "sequence must be in same schema as table it is linked to".to_string()
            }
            Self::SequenceNotOwnedByOwnerOfTable => {
                "sequence must have same owner as table it is linked to".to_string()
            }
            Self::SequenceOwnedByRelation { relation, .. } => {
                format!("sequence cannot be owned by relation \"{relation}\"")
            }
            Self::SequenceOwnerIsOneName => "invalid OWNED BY option".to_string(),
            Self::SequenceOwnerRepeated => "conflicting or redundant options".to_string(),
        })
    }
}
