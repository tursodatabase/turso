//! Runs a case on a frontend of the engine.

use crate::Frontend;
use anyhow::Result;
use query_result_oracle::{ResultSet, Row, Value};
use std::sync::Arc;
use turso_core::{ConnectOpts, Database, Numeric, SessionRole};
use turso_pg::TextType;

/// A database in memory with a connection of one frontend.
pub(crate) enum Engine {
    Postgres {
        connection: turso_pg::Connection,
        /// Keeps the database open for the connection.
        _database: Arc<Database>,
    },
    Sqlite(Arc<turso_core::Connection>),
}

impl Engine {
    pub(crate) fn open(frontend: Frontend) -> Result<Self> {
        Ok(match frontend {
            Frontend::Postgres => {
                let (_io, database) = turso_pg::open_database(
                    ":memory:",
                    None,
                    turso_pg::OpenFlags::default(),
                    turso_pg::tursopg_database_opts(),
                )?;
                Self::Postgres {
                    connection: turso_pg::Connection::connect(&database)?,
                    _database: database,
                }
            }
            Frontend::Sqlite => {
                let database = Database::open_file(
                    Database::io_for_path(":memory:")?,
                    ":memory:",
                    Arc::new(turso_sqlite::SqliteDialect),
                )?;
                Self::Sqlite(database.connect(ConnectOpts::new(SessionRole::Superuser))?)
            }
        })
    }

    /// Runs `setup`, then `query`, then `teardown`, and returns the rows of
    /// `query`, or the error of `setup` or `query`. `teardown` runs after an
    /// error too, so that the next case starts with an empty database.
    pub(crate) fn run(
        &self,
        setup: &[String],
        query: &str,
        teardown: &[String],
    ) -> Result<Result<ResultSet>> {
        let rows = setup
            .iter()
            .try_for_each(|statement| self.execute(statement))
            .and_then(|()| self.query(query));
        for statement in teardown {
            self.execute(statement)?;
        }
        Ok(rows)
    }

    fn execute(&self, statement: &str) -> Result<()> {
        match self {
            Self::Postgres { connection, .. } => connection.execute(statement)?,
            Self::Sqlite(connection) => connection.execute(statement)?,
        }
        Ok(())
    }

    fn query(&self, query: &str) -> Result<ResultSet> {
        let mut rows = Vec::new();
        let column_count = match self {
            Self::Postgres { connection, .. } => {
                let mut statement = connection
                    .query(query)?
                    .expect("the query of a property is not empty");
                let text_types: Vec<TextType> = (0..statement.num_columns())
                    .map(|index| TextType::of_column(&statement, index))
                    .collect();
                let core_connection = statement.connection().clone();
                while let Some(row) = statement.run_one_step_blocking(|| Ok(()), || Ok(()))? {
                    let values = row
                        .get_values()
                        .zip(&text_types)
                        .map(|(value, text_type)| match value {
                            turso_core::Value::Numeric(Numeric::Integer(integer)) => {
                                Ok(Value::Integer(*integer))
                            }
                            // Each other value is the text that PostgreSQL
                            // prints for it.
                            other => turso_pg::value_text(other, text_type, &core_connection)
                                .map(|text| text.map_or(Value::Null, Value::Text)),
                        })
                        .collect::<Result<_, _>>()?;
                    rows.push(Row(values));
                }
                text_types.len()
            }
            Self::Sqlite(connection) => {
                let mut statement = connection.prepare(query)?;
                statement.run_with_row_callback(|row| {
                    let values = row
                        .get_values()
                        .map(|value| match value {
                            turso_core::Value::Null => Value::Null,
                            turso_core::Value::Numeric(Numeric::Integer(integer)) => {
                                Value::Integer(*integer)
                            }
                            turso_core::Value::Numeric(Numeric::Float(float)) => {
                                Value::Real(f64::from(*float))
                            }
                            turso_core::Value::Text(text) => Value::Text(text.as_str().to_string()),
                            turso_core::Value::Blob(blob) => Value::Blob(blob.to_vec()),
                        })
                        .collect();
                    rows.push(Row(values));
                    Ok(())
                })?;
                statement.num_columns()
            }
        };
        Ok(ResultSet::new(column_count, rows).expect("each row has one value for each column"))
    }
}
