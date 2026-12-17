//! The errors of statements that every dialect refuses.

use crate::schema::Table;
use crate::LimboError;

/// A reason for which every dialect refuses a statement. Each dialect gives
/// the error its own message and code, through
/// [super::Dialect::refusal_error].
#[derive(Debug, Clone, Copy)]
pub enum Refusal<'a> {
    /// The column list of an INSERT names the column `column`, which
    /// `table` does not have.
    MissingInsertColumn { table: &'a Table, column: &'a str },
    /// The SET clause of an UPDATE names the column `column`, which `table`
    /// does not have. `written_table` is the name of the table as the
    /// statement wrote it.
    MissingUpdateColumn {
        table: &'a Table,
        written_table: &'a str,
        column: &'a str,
    },
    /// The SET clause of an ON CONFLICT DO UPDATE names the column
    /// `column`, which `table` does not have.
    MissingUpsertColumn { table: &'a Table, column: &'a str },
    /// The arms of a set operation give different counts of columns.
    /// `operator` is the operator as the statement wrote it, such as
    /// `UNION ALL`.
    CompoundColumnCount { operator: &'a str },
    /// A term of ORDER BY or GROUP BY (`clause`) is the position
    /// `position`, and the result list has `columns` columns. `compound` is
    /// true for the ORDER BY of a set operation.
    PositionNotInSelectList {
        clause: &'a str,
        position: i64,
        columns: usize,
        compound: bool,
    },
    /// A call of the aggregate `function` where the clause cannot compute
    /// it. `clause` is the clause, when the caller knows it: `WHERE`,
    /// `JOIN/USING`, `FILTER`, `LIMIT`, `OFFSET`, `VALUES`, `UPDATE` or
    /// `RETURNING`.
    AggregateNotAllowed {
        function: &'a str,
        clause: Option<&'static str>,
    },
    /// An aggregate call in the arguments of an aggregate call of the same
    /// query.
    NestedAggregate,
    /// No table of the scope has the column `column`. `table` is the
    /// qualifier of the name, when it has one, as the statement wrote it.
    /// `row_of_table` is the name of a table of the scope, as the statement
    /// wrote it, when the name is that name alone or `table.*`. A dialect
    /// with row values reads such a name as the row of the table.
    MissingColumn {
        table: Option<&'a str>,
        column: &'a str,
        row_of_table: Option<&'a str>,
    },
    /// No table of the scope has the name `table`, which qualifies the
    /// column `column`.
    UnknownQualifier { table: &'a str, column: &'a str },
    /// More than one table of the scope has the column `column`. `table` is
    /// the qualifier of the name, when it has one.
    AmbiguousColumn {
        table: Option<&'a str>,
        column: &'a str,
    },
    /// No relation has the name `name`, as the statement wrote it.
    MissingRelation { name: &'a str },
    /// A subquery that gives one value gives `columns` columns. `in_result_list`
    /// is true when the subquery is a result column.
    ScalarSubqueryColumnCount {
        columns: usize,
        in_result_list: bool,
    },
    /// No unique index matches the conflict target of an ON CONFLICT.
    NoConflictTarget,
}

impl Refusal<'_> {
    /// SQLite's error for the refusal.
    pub fn sqlite_error(&self) -> LimboError {
        LimboError::ParseError(match self {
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
            Self::NestedAggregate => "aggregate function calls cannot be nested".to_string(),
            Self::MissingColumn {
                table: Some(table),
                column,
                ..
            }
            | Self::UnknownQualifier { table, column } => {
                format!("no such column: {table}.{column}")
            }
            Self::MissingColumn {
                table: None,
                column,
                ..
            } => format!("no such column: {column}"),
            Self::AmbiguousColumn {
                table: Some(table),
                column,
            } => format!("ambiguous column name: {table}.{column}"),
            Self::AmbiguousColumn {
                table: None,
                column,
            } => format!("ambiguous column name: {column}"),
            Self::MissingRelation { name } => format!("no such table: {name}"),
            Self::ScalarSubqueryColumnCount {
                in_result_list: true,
                ..
            } => "row value misused".to_string(),
            Self::ScalarSubqueryColumnCount {
                columns,
                in_result_list: false,
            } => format!("sub-select returns {columns} columns - expected 1"),
            Self::NoConflictTarget => {
                "ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint".to_string()
            }
        })
    }
}
