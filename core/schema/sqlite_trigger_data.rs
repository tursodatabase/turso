//! The data that `sqlite_schema` keeps for a trigger.

use crate::ast;
use crate::schema::Trigger;

/// The text of the row of a trigger in `sqlite_schema`, and its parsed WHEN
/// condition and body.
/// Each trigger of `sqlite_schema` keeps one as its catalog data.
#[derive(Debug)]
pub struct SqliteTriggerData {
    /// The text of the `sql` column of the row: a `CREATE TRIGGER` statement.
    pub(crate) sql: String,
    /// The WHEN condition of the statement.
    pub when_clause: Option<ast::Expr>,
    /// The commands of the body of the statement.
    pub commands: Vec<ast::TriggerCmd>,
}

impl SqliteTriggerData {
    /// The data of `trigger`. Panics if the trigger does not come from
    /// `sqlite_schema`.
    pub fn of(trigger: &Trigger) -> &Self {
        trigger
            .catalog_data
            .downcast_ref()
            .expect("a trigger of sqlite_schema keeps a SqliteTriggerData")
    }
}
