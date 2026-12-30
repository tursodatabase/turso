//! The size that the built-in rows would have in a database file.
//!
//! The size is measured, not calculated: Turso stores the rows of each
//! catalog in a table with the `CREATE TABLE` and `CREATE INDEX` statements
//! of the catalog, and [`Connection::storage_stats`] gives the pages in use.
//!
//! A catalog without built-in rows adds nothing. Neither does a catalog that
//! all databases of a server share: PostgreSQL does not count it in the size
//! of a database.

use std::num::NonZero;
use std::sync::Arc;

use turso_core::{ConnectOpts, Connection, Database, IOResult, MemoryIO, SessionRole, Value, IO};
use turso_sqlite::SqliteDialect;

use crate::table::Table;
use crate::SqlValue;

/// The bytes that a database would grow by if it stored the rows of `tables`
/// and their indexes, without the shared catalogs.
pub(crate) fn measure_unshared_catalogs(tables: &[Table]) -> Result<u64, String> {
    let engine_error = |error| format!("the size of the built-in rows: {error}");
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let connection = Database::open_file(io.clone(), ":memory:", Arc::new(SqliteDialect))
        .and_then(|database| database.connect(ConnectOpts::new(SessionRole::Superuser)))
        .map_err(engine_error)?;
    // A build with the feature `checksum` reserves bytes in each page. The size
    // must not depend on the features of the build.
    connection.set_reserved_bytes(0).map_err(engine_error)?;

    for table in tables.iter().filter(|table| !table.catalog.shared) {
        let rows = table.sql_rows()?;

        // A table without rows would still use a page.
        if !rows.is_empty() {
            store(&connection, table, rows).map_err(engine_error)?;
        }
    }

    added_bytes(&connection, io.as_ref()).map_err(engine_error)
}

/// Creates `table` and its indexes with the rows `rows`.
fn store(
    connection: &Arc<Connection>,
    table: &Table,
    rows: Vec<Vec<SqlValue>>,
) -> turso_core::Result<()> {
    connection.execute("BEGIN")?;
    connection.execute(&table.sql.create_sql)?;
    let parameters = vec!["?"; table.catalog.columns.len()].join(", ");
    let mut insert = connection.prepare(format!(
        "INSERT INTO {} VALUES ({parameters})",
        table.catalog.name
    ))?;

    for row in rows {
        for (index, value) in (1..).zip(row) {
            let index = NonZero::new(index).expect("the first parameter is 1");
            insert.bind_at(index, Value::from(value))?;
        }

        insert.run_ignore_rows()?;
        insert.reset()?;
    }

    for index_sql in &table.sql.index_sql {
        connection.execute(index_sql)?;
    }

    connection.execute("COMMIT")
}

/// The bytes of the pages in use, without page 1, which each database has.
fn added_bytes(connection: &Arc<Connection>, io: &dyn IO) -> turso_core::Result<u64> {
    let mut read = connection.storage_stats();

    loop {
        match read.read()? {
            IOResult::Done(stats) => return Ok(stats.used_bytes() - u64::from(stats.page_size())),
            IOResult::IO(wait) => wait.wait(io)?,
        }
    }
}

impl From<SqlValue> for Value {
    fn from(value: SqlValue) -> Self {
        match value {
            SqlValue::Null => Value::Null,
            SqlValue::Integer(integer) => Value::from_i64(integer),
            SqlValue::Real(real) => Value::from_f64(real),
            SqlValue::Text(text) => Value::build_text(text),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bki::parse;

    #[test]
    fn a_shared_catalog_adds_nothing_to_the_size() {
        let size = |options: &str| {
            let bki = format!(
                "create pg_am 2601\n (\n oid = oid\n )\nopen pg_am\ninsert ( 2 )\nclose pg_am\n\
                 create pg_tablespace 1213{options}\n (\n oid = oid\n )\nopen pg_tablespace\n\
                 insert ( 1663 )\nclose pg_tablespace\n\
                 declare unique index pg_am_oid_index 2652 on pg_am using btree(oid oid_ops)\n\
                 declare unique index pg_tablespace_oid_index 2697 on pg_tablespace \
                 using btree(oid oid_ops)\n"
            );
            let catalogs = parse(&bki).unwrap();
            let tables: Vec<Table> = catalogs
                .iter()
                .map(|catalog| Table::of_catalog(catalog).unwrap())
                .collect();

            measure_unshared_catalogs(&tables).unwrap()
        };

        // One page for each table. An index on the oid alone is the primary key.
        assert_eq!(size(""), 2 * 4096);
        assert_eq!(size(" shared_relation"), 4096);
        assert_eq!(size(" shared_relation rowtype_oid 9"), 4096);
    }
}
