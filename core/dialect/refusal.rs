//! The errors of statements that every dialect refuses.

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
    /// The recursive term of a recursive CTE calls a window function or an aggregate with OVER.
    /// SQLite never allows it. PostgreSQL runs it.
    WindowInRecursiveTerm,
    /// An ORDER BY or GROUP BY position is out of range.
    /// - `compound`: the ORDER BY of a set operation.
    PositionNotInSelectList {
        clause: &'a str,
        position: i64,
        columns: usize,
        compound: bool,
    },
    /// A valid ORDER BY term of a set operation that is not one of its columns, in a dialect with
    /// [super::CompoundOrderByTerms::FirstArmName]. Example: `SELECT a FROM t UNION SELECT 9 ORDER
    /// BY a + 1`.
    SetOperationSortTerm,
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
    /// A call with OVER in a clause where it is not allowed, such as `WHERE rank() OVER () = 1`.
    /// - `alias`: the result column that has the call, when the clause names it by its alias.
    WindowCallNotAllowed {
        alias: Option<&'a str>,
        clause: Option<&'static str>,
    },
    /// `OVER w` or `(w ...)` names a window that the WINDOW clause does not have. In the WINDOW
    /// clause itself, only an earlier window counts.
    MissingWindow { name: &'a str },
    /// The WINDOW clause has two windows with this name. SQLite allows it.
    DuplicateWindow { name: &'a str },
    /// `(w ...)` writes a part that it cannot write, because it builds on the window `w`.
    WindowOverride { window: &'a str, part: WindowPart },
    /// A query with a window call has a subquery that reads an aggregate of the query. Example:
    /// `SELECT (SELECT max(t.a)), rank() OVER () FROM t`. PostgreSQL can do it, Turso cannot.
    OuterAggregateInWindowQuery { function: &'a str },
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
    /// An INSERT has `values` values for `columns` target columns. A dialect can accept
    /// fewer values without a column list ([super::DialectChecks::check_insert_fewer_values]).
    InsertValueCount {
        table: &'a Table,
        columns: usize,
        values: usize,
    },
    /// An INSERT gives the generated column `column` a value other than DEFAULT.
    InsertIntoGeneratedColumn { column: &'a str },
    /// An UPDATE or an ON CONFLICT DO UPDATE sets the generated column `column`, to a value
    /// other than DEFAULT when the dialect takes DEFAULT there
    /// ([super::WriteFacts::update_sets_generated_columns_to_default]).
    UpdateOfGeneratedColumn { column: &'a str },
    /// ALTER TABLE DROP COLUMN of a column that core cannot remove from the table, because
    /// of `reason`. PostgreSQL drops the column, and the constraints and indexes that use
    /// it. Turso fails with 0A000.
    /// - `table`: as written.
    DropOfColumn {
        table: &'a str,
        column: &'a str,
        reason: DropOfColumnReason<'a>,
    },
    /// DROP INDEX names the index of a PRIMARY KEY or UNIQUE constraint. PostgreSQL fails
    /// with 2BP01, and names the constraint.
    /// - `constraint`: the name of the constraint, if it has one.
    DropOfConstraintIndex {
        index: &'a str,
        table: &'a str,
        constraint: Option<&'a str>,
    },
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

/// Why a window cannot build on another window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowPart {
    /// It has its own PARTITION BY.
    PartitionBy,
    /// Both windows have an ORDER BY.
    OrderBy,
    /// The other window has a frame. `only_parentheses` is true for `OVER (w)`, which works
    /// without the parentheses.
    Frame { only_parentheses: bool },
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
            | Self::OuterAggregateInWindowQuery { .. }
            | Self::AggregateOrWindowInSchemaExpr { window: false, .. } => {
                LimboError::MisusedAggregate
            }
            Self::AggregateOrWindowInSchemaExpr { window: true, .. } => {
                LimboError::MisusedWindowFunction
            }
            Self::PositionNotInSelectList { .. } => LimboError::InvalidColumnReference,
            Self::MissingWindow { .. } => |name| LimboError::UndefinedObject {
                kind: "window",
                name,
            },
            Self::CompoundColumnCount { .. }
            | Self::GroupedRecursiveTerm { .. }
            | Self::WindowInRecursiveTerm
            | Self::ScalarSubqueryColumnCount { .. }
            | Self::NoConflictTarget { .. }
            | Self::SetValueCount { .. }
            | Self::ReservedObjectName { .. }
            | Self::InsertValueCount { .. }
            | Self::InsertIntoGeneratedColumn { .. }
            | Self::UpdateOfGeneratedColumn { .. }
            | Self::DuplicateWindow { .. }
            | Self::SetOperationSortTerm
            | Self::WindowOverride { .. }
            | Self::WindowCallNotAllowed { .. } => LimboError::ParseError,
            Self::DropOfColumn {
                reason: DropOfColumnReason::IndexExpression { .. },
                ..
            } => LimboError::UndefinedColumn,
            Self::DropOfColumn { .. } => LimboError::ParseError,
            Self::DropOfConstraintIndex { .. } => LimboError::InvalidArgument,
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
            Self::WindowInRecursiveTerm => {
                "cannot use window functions in recursive queries".to_string()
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
            Self::SetOperationSortTerm => {
                "ORDER BY term does not match any column in the result set".to_string()
            }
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
            Self::OuterAggregateInWindowQuery { function } => {
                format!("misuse of aggregate: {function}()")
            }
            Self::MissingWindow { name } => name.to_string(),
            Self::DuplicateWindow { name } => format!("duplicate window name: {name}"),
            Self::WindowOverride { window, part } => {
                let part = match part {
                    WindowPart::PartitionBy => "PARTITION clause",
                    WindowPart::OrderBy => "ORDER BY clause",
                    WindowPart::Frame { .. } => "frame specification",
                };
                format!("cannot override {part} of window: {window}")
            }
            Self::WindowCallNotAllowed {
                alias: Some(alias), ..
            } => format!("misuse of aliased window function {alias}"),
            Self::WindowCallNotAllowed { alias: None, .. } => {
                "misuse of a window function".to_string()
            }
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
            Self::InsertValueCount {
                table,
                columns,
                values,
            } => format!(
                "table {} has {columns} columns but {values} values were supplied",
                table.legacy_name()
            ),
            Self::InsertIntoGeneratedColumn { column } => {
                format!("cannot INSERT into generated column \"{column}\"")
            }
            Self::UpdateOfGeneratedColumn { column } => {
                format!("cannot UPDATE generated column \"{column}\"")
            }
            Self::DropOfConstraintIndex { .. } => {
                "index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped"
                    .to_string()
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
        })
    }
}
