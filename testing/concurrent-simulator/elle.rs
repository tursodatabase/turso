//! Elle integration for transactional consistency checking.
//!
//! Elle is a black-box transactional consistency checker from Jepsen that detects
//! anomalies (G0, G1, G2, G-Single from Adya's formalism) by analyzing transaction histories.
//!
//! This module provides types and utilities to record operations in Elle's expected format
//! and export them to EDN for analysis with elle-cli.

use std::fmt;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

use rand::{Rng, seq::IndexedRandom};
use rand_chacha::ChaCha8Rng;

/// Elle operation types for the list-append and rw-register models.
/// List-append: objects are lists of integers, transactions append values or read lists.
/// Rw-register: objects are single integers, transactions write or read single values.
#[derive(Debug, Clone)]
pub enum ElleOp {
    /// Append a value to a list identified by key (list-append model)
    Append { key: String, value: i64 },
    /// Read a list by key, result is None before execution and Some after (list-append model)
    Read {
        key: String,
        result: Option<Vec<i64>>,
    },
    /// Write a single value to a key (rw-register model)
    Write { key: String, value: i64 },
    /// Read a single value by key (rw-register model)
    RwRead { key: String, result: Option<i64> },
}

impl ElleOp {
    /// Convert to EDN format.
    /// Append: [:append "key" value]
    /// Read: [:r "key" nil] or [:r "key" [1 2 3]]
    pub fn to_edn(&self) -> String {
        match self {
            ElleOp::Append { key, value } => {
                format!("[:append \"{}\" {}]", escape_edn_string(key), value)
            }
            ElleOp::Read { key, result } => {
                let result_str = match result {
                    None => "nil".to_string(),
                    Some(vals) => {
                        if vals.is_empty() {
                            "[]".to_string()
                        } else {
                            let vals_str: Vec<String> =
                                vals.iter().map(|v| v.to_string()).collect();
                            format!("[{}]", vals_str.join(" "))
                        }
                    }
                };
                format!("[:r \"{}\" {}]", escape_edn_string(key), result_str)
            }
            ElleOp::Write { key, value } => {
                format!("[:w \"{}\" {}]", escape_edn_string(key), value)
            }
            ElleOp::RwRead { key, result } => {
                let result_str = match result {
                    None => "nil".to_string(),
                    Some(val) => val.to_string(),
                };
                format!("[:r \"{}\" {}]", escape_edn_string(key), result_str)
            }
        }
    }
}

/// Event types matching Jepsen's expected values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElleEventType {
    /// Operation invoked but not yet completed
    Invoke,
    /// Operation completed successfully
    Ok,
    /// Operation failed (e.g., transaction aborted)
    Fail,
    /// Informational event (crash, etc.)
    Info,
}

impl fmt::Display for ElleEventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ElleEventType::Invoke => write!(f, ":invoke"),
            ElleEventType::Ok => write!(f, ":ok"),
            ElleEventType::Fail => write!(f, ":fail"),
            ElleEventType::Info => write!(f, ":info"),
        }
    }
}

/// A single history event in Elle's format.
#[derive(Debug, Clone)]
pub struct ElleEvent {
    /// Event type (invoke, ok, fail, info)
    pub event_type: ElleEventType,
    /// Operations in this transaction
    pub value: Vec<ElleOp>,
    /// Process ID (fiber_id in our case)
    pub process: usize,
    /// Monotonically increasing event index
    pub index: u64,
}

impl ElleEvent {
    /// Convert to EDN format.
    /// Example: {:type :ok, :f :txn, :value [[:append "x" 1] [:r "y" [1 2]]], :process 0, :index 5}
    pub fn to_edn(&self) -> String {
        let ops_str: Vec<String> = self.value.iter().map(|op| op.to_edn()).collect();
        format!(
            "{{:type {}, :f :txn, :value [{}], :process {}, :index {}}}",
            self.event_type,
            ops_str.join(" "),
            self.process,
            self.index
        )
    }
}

/// History recorder that accumulates Elle events during simulation.
#[derive(Debug, Default)]
pub struct ElleHistory {
    events: Vec<ElleEvent>,
    index_counter: u64,
}

impl ElleHistory {
    pub fn new() -> Self {
        Self {
            events: Vec::new(),
            index_counter: 0,
        }
    }

    /// Record an invoke event (operation started).
    pub fn record_invoke(&mut self, process: usize, ops: Vec<ElleOp>) {
        let event = ElleEvent {
            event_type: ElleEventType::Invoke,
            value: ops,
            process,
            index: self.index_counter,
        };
        self.index_counter += 1;
        self.events.push(event);
    }

    /// Record an ok event (operation completed successfully).
    pub fn record_ok(&mut self, process: usize, ops: Vec<ElleOp>) {
        let event = ElleEvent {
            event_type: ElleEventType::Ok,
            value: ops,
            process,
            index: self.index_counter,
        };
        self.index_counter += 1;
        self.events.push(event);
    }

    /// Record a fail event (operation failed/aborted).
    pub fn record_fail(&mut self, process: usize, ops: Vec<ElleOp>) {
        let event = ElleEvent {
            event_type: ElleEventType::Fail,
            value: ops,
            process,
            index: self.index_counter,
        };
        self.index_counter += 1;
        self.events.push(event);
    }

    /// Record an info event (crash, etc.).
    #[allow(dead_code)]
    pub fn record_info(&mut self, process: usize, ops: Vec<ElleOp>) {
        let event = ElleEvent {
            event_type: ElleEventType::Info,
            value: ops,
            process,
            index: self.index_counter,
        };
        self.index_counter += 1;
        self.events.push(event);
    }

    /// Get the number of recorded events.
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// Check if history is empty.
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Export history to an EDN file.
    pub fn export_edn(&self, path: &Path) -> io::Result<()> {
        let mut file = File::create(path)?;
        for event in &self.events {
            writeln!(file, "{}", event.to_edn())?;
        }
        Ok(())
    }
}

/// Escape special characters in EDN strings.
fn escape_edn_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Number of Elle keys for list-append model (larger space is fine — appends always create version deps).
pub const ELLE_LIST_APPEND_KEY_COUNT: usize = 10;

/// Number of Elle keys for rw-register model (small space increases contention for wfr/wfw edges).
pub const ELLE_RW_REGISTER_KEY_COUNT: usize = 4;

/// Generate an Elle key name from an index.
pub fn elle_key_name(index: usize) -> String {
    format!("k{index}")
}

/// The table of the parent rows that the foreign keys of an Elle table reference.
pub const ELLE_PARENT_TABLE: &str = "elle_parents";

/// Number of parent rows. The parent ids are `0..ELLE_PARENT_COUNT`. With fewer parents,
/// more Elle rows reference each parent, and most parent deletes fail. With more parents,
/// a parent delete seldom overlaps a write that references the same parent.
pub const ELLE_PARENT_COUNT: i64 = 8;

/// SQL that creates an Elle table. `columns` are the Elle columns of the table, for example
/// `key TEXT PRIMARY KEY, val INTEGER`. With `foreign_keys`, the table also gets the columns
/// of [`ElleFkColumn::ALL`]. Then the SQL also creates the parent table with all its rows,
/// and an index on the `parent` column.
pub fn elle_table_sql(table_name: &str, columns: &str, foreign_keys: bool) -> String {
    if !foreign_keys {
        return format!("CREATE TABLE IF NOT EXISTS {table_name} ({columns})");
    }
    let fk_columns: Vec<String> = ElleFkColumn::ALL
        .iter()
        .map(|column| column.definition())
        .collect();
    let parents: Vec<String> = (0..ELLE_PARENT_COUNT)
        .map(|id| format!("({id}, '{}')", elle_parent_name(id)))
        .collect();
    format!(
        "CREATE TABLE IF NOT EXISTS {ELLE_PARENT_TABLE} \
           (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE); \
         INSERT INTO {ELLE_PARENT_TABLE} (id, name) VALUES {} ON CONFLICT DO NOTHING; \
         CREATE TABLE IF NOT EXISTS {table_name} ({columns}, {}); \
         CREATE INDEX IF NOT EXISTS {table_name}_{parent} ON {table_name} ({parent})",
        parents.join(", "),
        fk_columns.join(", "),
        parent = ElleFkColumn::Parent.name(),
    )
}

/// A query that returns the rows of `table_name` with a foreign key column that references
/// a parent that does not exist. It reads the tables directly and does not use the foreign
/// key code of the engine.
pub fn elle_orphan_rows_sql(table_name: &str) -> String {
    let names: Vec<&str> = ElleFkColumn::ALL
        .iter()
        .map(|column| column.name())
        .collect();
    let orphan: Vec<String> = ElleFkColumn::ALL
        .iter()
        .map(|column| {
            format!(
                "({name} IS NOT NULL AND NOT EXISTS \
                   (SELECT 1 FROM {ELLE_PARENT_TABLE} WHERE {key} = child.{name}))",
                name = column.name(),
                key = column.parent_key(),
            )
        })
        .collect();
    format!(
        "SELECT key, {} FROM {table_name} AS child WHERE {}",
        names.join(", "),
        orphan.join(" OR ")
    )
}

/// Picks the foreign key change of an Elle write. Without `foreign_keys`, it returns None
/// and does not use `rng`, so that the seeds of runs without foreign keys do not change.
/// Half of the writes change no foreign key. Each other write sets a random foreign key
/// column to NULL or, with the same probability, to a random parent. Without the NULL
/// values, each parent has references from many Elle rows, and most parent deletes fail.
pub fn random_elle_fk_write(foreign_keys: bool, rng: &mut ChaCha8Rng) -> Option<ElleFkWrite> {
    if !foreign_keys || rng.random_bool(0.5) {
        return None;
    }
    let column = *ElleFkColumn::ALL
        .choose(rng)
        .expect("ElleFkColumn::ALL is not empty");
    let parent = if rng.random_bool(0.5) {
        None
    } else {
        Some(random_elle_parent(rng))
    };
    Some(ElleFkWrite { column, parent })
}

/// Picks a parent id. Some ids can have no row, after a delete.
pub fn random_elle_parent(rng: &mut ChaCha8Rng) -> i64 {
    rng.random_range(0..ELLE_PARENT_COUNT)
}

/// A change of a foreign key column that an Elle write makes in the same statement as its
/// append or write. Thus the foreign key check decides whether the Elle operation succeeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElleFkWrite {
    pub column: ElleFkColumn,
    /// The parent that the column references after the write. None writes NULL.
    pub parent: Option<i64>,
}

impl ElleFkWrite {
    /// The value of the column after the write, as SQL.
    pub fn sql_value(&self) -> String {
        self.column.sql_value(self.parent)
    }
}

/// A foreign key column of an Elle table. Each column uses a different kind of foreign key.
/// All of them reference [`ELLE_PARENT_TABLE`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElleFkColumn {
    /// Checked at the end of each statement against the rowid key of the parent. It has
    /// an index, so a parent delete finds the Elle rows with an index probe.
    Parent,
    /// Checked at COMMIT (`DEFERRABLE INITIALLY DEFERRED`) against a UNIQUE key of the
    /// parent. It has no index, so a parent delete scans the Elle table.
    LazyParent,
    /// `ON DELETE SET NULL`: a parent delete writes the Elle rows that reference the parent.
    WeakParent,
}

impl ElleFkColumn {
    pub const ALL: [ElleFkColumn; 3] = [Self::Parent, Self::LazyParent, Self::WeakParent];

    pub fn name(self) -> &'static str {
        match self {
            Self::Parent => "parent",
            Self::LazyParent => "lazy_parent",
            Self::WeakParent => "weak_parent",
        }
    }

    /// The definition of the column in CREATE TABLE.
    fn definition(self) -> String {
        let (column_type, clause) = match self {
            Self::Parent => ("INTEGER", ""),
            Self::LazyParent => ("TEXT", " DEFERRABLE INITIALLY DEFERRED"),
            Self::WeakParent => ("INTEGER", " ON DELETE SET NULL"),
        };
        format!(
            "{} {column_type} REFERENCES {ELLE_PARENT_TABLE}({}){clause}",
            self.name(),
            self.parent_key()
        )
    }

    /// The column of the parent table that this column references.
    fn parent_key(self) -> &'static str {
        match self {
            Self::LazyParent => "name",
            Self::Parent | Self::WeakParent => "id",
        }
    }

    /// The SQL value that references parent `id`, or NULL.
    fn sql_value(self, id: Option<i64>) -> String {
        match (self, id) {
            (_, None) => "NULL".to_string(),
            (Self::LazyParent, Some(id)) => format!("'{}'", elle_parent_name(id)),
            (Self::Parent | Self::WeakParent, Some(id)) => id.to_string(),
        }
    }
}

/// The UNIQUE name of parent `id`. [`ElleFkColumn::LazyParent`] references it.
pub fn elle_parent_name(id: i64) -> String {
    format!("p{id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_elle_op_to_edn() {
        let append = ElleOp::Append {
            key: "x".to_string(),
            value: 42,
        };
        assert_eq!(append.to_edn(), "[:append \"x\" 42]");

        let read_nil = ElleOp::Read {
            key: "y".to_string(),
            result: None,
        };
        assert_eq!(read_nil.to_edn(), "[:r \"y\" nil]");

        let read_empty = ElleOp::Read {
            key: "z".to_string(),
            result: Some(vec![]),
        };
        assert_eq!(read_empty.to_edn(), "[:r \"z\" []]");

        let read_values = ElleOp::Read {
            key: "w".to_string(),
            result: Some(vec![1, 2, 3]),
        };
        assert_eq!(read_values.to_edn(), "[:r \"w\" [1 2 3]]");

        let write = ElleOp::Write {
            key: "x".to_string(),
            value: 99,
        };
        assert_eq!(write.to_edn(), "[:w \"x\" 99]");

        let rw_read_nil = ElleOp::RwRead {
            key: "y".to_string(),
            result: None,
        };
        assert_eq!(rw_read_nil.to_edn(), "[:r \"y\" nil]");

        let rw_read_val = ElleOp::RwRead {
            key: "z".to_string(),
            result: Some(42),
        };
        assert_eq!(rw_read_val.to_edn(), "[:r \"z\" 42]");
    }

    #[test]
    fn test_elle_event_to_edn() {
        let event = ElleEvent {
            event_type: ElleEventType::Ok,
            value: vec![
                ElleOp::Append {
                    key: "x".to_string(),
                    value: 1,
                },
                ElleOp::Read {
                    key: "y".to_string(),
                    result: Some(vec![1, 2]),
                },
            ],
            process: 0,
            index: 5,
        };
        assert_eq!(
            event.to_edn(),
            "{:type :ok, :f :txn, :value [[:append \"x\" 1] [:r \"y\" [1 2]]], :process 0, :index 5}"
        );
    }

    #[test]
    fn test_elle_history_recording() {
        let mut history = ElleHistory::new();

        history.record_invoke(
            0,
            vec![ElleOp::Append {
                key: "x".to_string(),
                value: 1,
            }],
        );
        history.record_ok(
            0,
            vec![ElleOp::Append {
                key: "x".to_string(),
                value: 1,
            }],
        );

        assert_eq!(history.len(), 2);
        assert_eq!(history.events[0].index, 0);
        assert_eq!(history.events[1].index, 1);
    }
}
