use std::fmt::{self, Display, Formatter};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTrigger {
    pub name: String,
    pub table_name: String,
    pub(crate) event: TriggerEvent,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}

impl Display for CreateTrigger {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let (event, row) = match self.event {
            TriggerEvent::Insert => ("INSERT", "NEW"),
            TriggerEvent::Update => ("UPDATE", "NEW"),
            TriggerEvent::Delete => ("DELETE", "OLD"),
        };
        let table = if let Some((schema, table)) = self.table_name.split_once('.') {
            write!(f, "CREATE TRIGGER IF NOT EXISTS {schema}.{} ", self.name)?;
            table
        } else {
            write!(f, "CREATE TRIGGER IF NOT EXISTS {} ", self.name)?;
            self.table_name.as_str()
        };
        // Reading the affected row exercises the trigger without changing shadow rows.
        write!(f, "AFTER {event} ON {table} BEGIN SELECT {row}.rowid; END")
    }
}
