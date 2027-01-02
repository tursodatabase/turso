//! The tables of the workload: how the setup makes them.

use std::collections::HashSet;
use std::path::Path;

use rand::Rng;
use turso_core::schema::is_system_table;

use crate::protocol::{Column, Constraint, DataType, Table};
use crate::rng::CommandRng;

/// The name of the table that the setup makes for the write of the check
/// after the faults. The macro gives the name to the texts of the
/// statements, so that the name is in one place.
macro_rules! liveness_table {
    () => {
        "stress_liveness"
    };
}

pub(crate) const LIVENESS_TABLE: &str = liveness_table!();

/// The check after the faults writes to this table, so that the write does
/// not depend on the tables of the workload.
pub(crate) const CREATE_LIVENESS_TABLE: &str = concat!(
    "CREATE TABLE IF NOT EXISTS ",
    liveness_table!(),
    " (id INTEGER PRIMARY KEY, value INTEGER)"
);

pub(crate) const LIVENESS_WRITE: &str =
    concat!("INSERT INTO ", liveness_table!(), " (value) VALUES (1)");

// Word lists for generating readable identifiers
const ADJECTIVES: &[&str] = &[
    "red", "blue", "green", "fast", "slow", "big", "small", "old", "new", "hot", "cold", "dark",
    "light", "soft", "hard", "loud", "quiet", "sweet", "sour", "fresh", "dry", "wet", "clean",
    "dirty", "empty", "full", "happy", "sad", "angry", "calm", "brave", "shy", "smart", "wild",
];

const NOUNS: &[&str] = &[
    "cat", "dog", "bird", "fish", "tree", "rock", "lake", "river", "cloud", "star", "moon", "sun",
    "book", "desk", "chair", "door", "wall", "roof", "floor", "road", "path", "hill", "cave",
    "leaf", "root", "seed", "fruit", "flower", "grass", "stone", "sand", "wave", "wind", "rain",
];

/// Make tables with random names and random columns. Without `table_count`,
/// the number of tables is random too.
pub(crate) fn random_tables(rng: &mut CommandRng, table_count: Option<usize>) -> Vec<Table> {
    let table_count = table_count.unwrap_or_else(|| rng.random_range(1..11) as usize);
    let mut tables = Vec::with_capacity(table_count);
    let mut table_names = HashSet::new();

    for _ in 0..table_count {
        let mut table = generate_random_table(rng);

        // Ensure table names are unique
        while table_names.contains(&table.name) {
            table.name = random_identifier(rng);
        }

        table_names.insert(table.name.clone());
        tables.push(table);
    }

    tables
}

fn generate_random_table(rng: &mut CommandRng) -> Table {
    let name = random_identifier(rng);
    let column_count = rng.random_range(1..11) as usize;
    let mut columns = Vec::with_capacity(column_count);
    let mut column_names = HashSet::new();

    // First, generate all columns without primary keys
    for _ in 0..column_count {
        let mut column = generate_random_column(rng);

        // Ensure column names are unique within the table
        while column_names.contains(&column.name) {
            column.name = random_identifier(rng);
        }

        column_names.insert(column.name.clone());
        columns.push(column);
    }

    // Then, randomly select one column to be the primary key
    let pk_index = rng.random_range(0..column_count);
    columns[pk_index].constraints.push(Constraint::PrimaryKey);
    Table {
        name,
        columns,
        pk_values: vec![],
    }
}

fn generate_random_column(rng: &mut CommandRng) -> Column {
    let name = random_identifier(rng);
    let data_type = rng
        .choose(&[
            DataType::Integer,
            DataType::Real,
            DataType::Text,
            DataType::Blob,
            DataType::Numeric,
        ])
        .clone();

    let constraint_count = rng.random_range(0..2) as usize;
    let mut constraints = Vec::with_capacity(constraint_count);

    for _ in 0..constraint_count {
        constraints.push(
            rng.choose(&[Constraint::NotNull, Constraint::Unique])
                .clone(),
        );
    }

    Column {
        name,
        data_type,
        constraints,
    }
}

pub(crate) fn random_identifier(rng: &mut CommandRng) -> String {
    let adj = rng.choose(ADJECTIVES);
    let noun = rng.choose(NOUNS);
    let num = rng.random_range(0..1000);
    format!("{adj}_{noun}_{num}")
}

/// Give the statements that create the tables.
pub(crate) fn ddl(tables: &[Table]) -> Vec<String> {
    tables
        .iter()
        .map(|table| {
            let columns = table
                .columns
                .iter()
                .map(|col| {
                    let mut col_def =
                        format!("  {} {}", col.name, data_type_to_sql(&col.data_type));
                    for constraint in &col.constraints {
                        col_def.push(' ');
                        col_def.push_str(constraint_to_sql(constraint));
                    }
                    col_def
                })
                .collect::<Vec<_>>()
                .join(",");

            format!("CREATE TABLE IF NOT EXISTS {} ({});", table.name, columns)
        })
        .collect()
}

fn data_type_to_sql(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Integer => "INTEGER",
        DataType::Real => "REAL",
        DataType::Text => "TEXT",
        DataType::Blob => "BLOB",
        DataType::Numeric => "NUMERIC",
    }
}

fn constraint_to_sql(constraint: &Constraint) -> &'static str {
    match constraint {
        Constraint::PrimaryKey => "PRIMARY KEY",
        Constraint::NotNull => "NOT NULL",
        Constraint::Unique => "UNIQUE",
    }
}

/// Read the tables of a SQLite database, and the primary keys of their rows.
/// A database that has no table, or that has a table with no primary key, is
/// an error, because the workload cannot use it.
pub(crate) fn load_tables(
    db_path: &Path,
) -> Result<Vec<Table>, Box<dyn std::error::Error + Send + Sync>> {
    let conn = rusqlite::Connection::open(db_path)?;
    let own_name = "SELECT count(*) FROM sqlite_master WHERE lower(name) = ?1";
    if conn.query_row(own_name, [LIVENESS_TABLE], |row| row.get::<_, i64>(0))? > 0 {
        // The check after the faults writes a row to a table with this
        // name, and the columns of that table are the columns of the tool.
        return Err(format!(
            "the reference database has the name {LIVENESS_TABLE}, which the tool uses for a table of its own"
        )
        .into());
    }

    // The tables of SQLite and of Turso are not tables of the workload, and
    // some of them have no primary key. A database that was in MVCC mode
    // keeps the table of the MVCC metadata, also after a change to WAL mode.
    let mut stmt = conn.prepare_cached("SELECT name FROM sqlite_master WHERE type='table'")?;

    let table_names: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .filter(|name| !name.as_ref().is_ok_and(|name| is_system_table(name)))
        .collect::<Result<_, _>>()?;

    let mut tables = Vec::new();

    for table_name in table_names {
        let pragma = format!("PRAGMA table_info({table_name})");
        let mut pragma_stmt = conn.prepare(&pragma)?;

        let columns = pragma_stmt
            .query_map([], |row| {
                let name: String = row.get(1)?;
                let type_str: String = row.get(2)?;
                let not_null: bool = row.get::<_, i32>(3)? != 0;
                let is_pk: bool = row.get::<_, i32>(5)? != 0;

                let mut constraints = Vec::new();

                if is_pk {
                    constraints.push(Constraint::PrimaryKey);
                }
                if not_null {
                    constraints.push(Constraint::NotNull);
                }

                Ok(Column {
                    name,
                    data_type: map_sqlite_type(&type_str),
                    constraints,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let has_key = |column: &Column| column.constraints.contains(&Constraint::PrimaryKey);
        if !columns.iter().any(has_key) {
            // The workload selects the row of a statement by its primary
            // key.
            let cause =
                format!("the table {table_name} of the reference database has no primary key");
            return Err(cause.into());
        }
        let mut table = Table {
            name: table_name,
            columns,
            pk_values: Vec::new(),
        };
        let mut select_stmt = conn.prepare_cached(&format!(
            "SELECT {} FROM {}",
            table.primary_key().name,
            table.name
        ))?;
        let mut rows = select_stmt.query(())?;
        while let Some(row) = rows.next()? {
            let value = match row.get_ref(0)? {
                rusqlite::types::ValueRef::Null => "NULL".to_string(),
                rusqlite::types::ValueRef::Integer(x) => x.to_string(),
                rusqlite::types::ValueRef::Real(x) => x.to_string(),
                rusqlite::types::ValueRef::Text(text) => {
                    format!("'{}'", std::str::from_utf8(text)?)
                }
                rusqlite::types::ValueRef::Blob(blob) => format!("x'{}'", hex::encode(blob)),
            };
            table.pk_values.push(value);
        }
        tables.push(table);
    }
    if tables.is_empty() {
        // A statement of the workload needs a table.
        return Err("the reference database has no table".into());
    }

    Ok(tables)
}

/// Convert SQLite type string to DataType
fn map_sqlite_type(type_str: &str) -> DataType {
    let t = type_str.to_uppercase();

    if t.contains("INT") {
        DataType::Integer
    } else if t.contains("CHAR") || t.contains("CLOB") || t.contains("TEXT") {
        DataType::Text
    } else if t.contains("BLOB") {
        DataType::Blob
    } else if t.contains("REAL") || t.contains("FLOA") || t.contains("DOUB") {
        DataType::Real
    } else {
        DataType::Numeric
    }
}

impl Table {
    pub(crate) fn primary_key(&self) -> &Column {
        self.columns
            .iter()
            .find(|col| col.constraints.contains(&Constraint::PrimaryKey))
            .expect("Table should have a primary key")
    }
}

#[cfg(test)]
mod tests {
    use super::load_tables;

    #[test]
    fn the_tables_of_a_reference_database_are_not_the_tables_of_the_engine() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reference.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        // A database that was in MVCC mode keeps the table of the MVCC
        // metadata. `AUTOINCREMENT` makes the table `sqlite_sequence`. These
        // two tables have no primary key.
        conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT);
             INSERT INTO t VALUES (7, 'a');
             CREATE TABLE __turso_internal_mvcc_meta (k TEXT, v INTEGER NOT NULL);
             CREATE TABLE counted (id INTEGER PRIMARY KEY AUTOINCREMENT);
             INSERT INTO counted DEFAULT VALUES;",
        )
        .unwrap();
        drop(conn);

        let tables = load_tables(&path).unwrap();
        let names: Vec<&str> = tables.iter().map(|table| table.name.as_str()).collect();
        assert_eq!(names, ["t", "counted"]);
        assert_eq!(tables[0].pk_values, ["7"]);
    }

    #[test]
    fn a_reference_database_that_the_workload_cannot_use_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let cases = [
            // The workload selects a row of a table by its primary key.
            (
                "CREATE TABLE keyed (id INTEGER PRIMARY KEY); CREATE TABLE plain (a)",
                "the table plain of the reference database has no primary key",
            ),
            // Only a table of the engine.
            (
                "CREATE TABLE __turso_internal_mvcc_meta (k TEXT, v INTEGER NOT NULL)",
                "the reference database has no table",
            ),
            // No table. This statement makes SQLite write the file.
            ("VACUUM", "the reference database has no table"),
            (
                "CREATE TABLE t (a INTEGER PRIMARY KEY); CREATE TABLE Stress_Liveness (k TEXT PRIMARY KEY, z)",
                "the reference database has the name stress_liveness, which the tool uses for a table of its own",
            ),
        ];
        for (number, (sql, cause)) in cases.into_iter().enumerate() {
            let path = dir.path().join(format!("reference{number}.db"));
            rusqlite::Connection::open(&path)
                .unwrap()
                .execute_batch(sql)
                .unwrap();

            let error = load_tables(&path).unwrap_err();
            assert_eq!(error.to_string(), cause, "{sql}");
        }
    }
}
