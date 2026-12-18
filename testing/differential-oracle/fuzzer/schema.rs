//! Schema introspection from a live database.
//!
//! Uses PRAGMA commands to query the current database schema and converts it
//! to the `sql_gen::Schema` format for query generation.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use sql_gen::schema::Trigger;
use sql_gen::{
    ColumnDef, DataType, FkAction, ForeignKey, Index, Schema, SchemaBuilder, Table,
    TriggerDefinition, TriggerEventKind, TriggerTiming, View,
};

/// Query rows with every value as text, NULL as `None`.
pub(crate) type TextRows = Vec<Vec<Option<String>>>;

/// Describe how the foreign keys of the tables that both schemas have
/// differ, or `None` when they match. The foreign keys of a table are
/// compared as a set: the engines may number them differently, and the
/// numbers are not part of a foreign key.
pub(crate) fn foreign_key_mismatch(turso: &Schema, sqlite: &Schema) -> Option<String> {
    for turso_table in &turso.tables {
        let Some(sqlite_table) =
            sqlite.table_in_database(&turso_table.name, turso_table.database.as_deref())
        else {
            continue;
        };
        let turso_keys: HashSet<&ForeignKey> = turso_table.foreign_keys.iter().collect();
        let sqlite_keys: HashSet<&ForeignKey> = sqlite_table.foreign_keys.iter().collect();
        if turso_keys != sqlite_keys {
            return Some(format!(
                "Foreign key mismatch in table '{}': Turso has {:?}, SQLite has {:?}",
                turso_table.qualified_name(),
                turso_table.foreign_keys,
                sqlite_table.foreign_keys
            ));
        }
    }
    None
}

/// Whether introspection reads the foreign keys and unique keys of each
/// table. Reading them costs several pragmas per table, and only foreign
/// key mode uses them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Keys {
    Read,
    Skip,
}

/// Introspects schema from a database connection.
pub struct SchemaIntrospector;

impl SchemaIntrospector {
    /// Introspect schema from a Turso connection.
    pub fn from_turso(conn: &Arc<turso_core::Connection>) -> Result<Schema> {
        Self::populate_turso_schema(conn, SchemaBuilder::new(), None, Keys::Read)
            .map(SchemaBuilder::build)
    }

    /// Introspect schema from a SQLite connection.
    pub fn from_sqlite(conn: &rusqlite::Connection) -> Result<Schema> {
        Self::populate_sqlite_schema(conn, SchemaBuilder::new(), None, Keys::Read)
            .map(SchemaBuilder::build)
    }

    /// Get table names and their stored CREATE TABLE statements from a
    /// Turso connection. If `db_name` is Some, queries that attached
    /// database; otherwise queries `sqlite_master`.
    fn get_table_info_turso(
        conn: &Arc<turso_core::Connection>,
        db_name: Option<&str>,
    ) -> Result<Vec<(String, Option<String>)>> {
        let mut tables = Vec::new();
        let prefix = match db_name {
            Some(db) => format!("{db}."),
            None => String::new(),
        };
        let query = format!(
            "SELECT name, sql FROM {prefix}sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' ORDER BY name"
        );
        let mut rows = conn
            .query(&query)
            .context("Failed to query table info")?
            .context("Expected rows from query")?;

        rows.run_with_row_callback(|row| {
            if let turso_core::Value::Text(name) = row.get_value(0) {
                let sql = match row.get_value(1) {
                    turso_core::Value::Text(sql) => Some(sql.as_str().to_string()),
                    _ => None,
                };
                tables.push((name.as_str().to_string(), sql));
            }
            Ok(())
        })
        .context("Failed to iterate table info")?;

        Ok(tables)
    }

    /// Get table names and their stored CREATE TABLE statements from a
    /// SQLite connection. If `db_name` is Some, queries that attached
    /// database; otherwise queries `sqlite_master`.
    pub(crate) fn get_table_info_sqlite(
        conn: &rusqlite::Connection,
        db_name: Option<&str>,
    ) -> Result<Vec<(String, Option<String>)>> {
        let prefix = match db_name {
            Some(db) => format!("{db}."),
            None => String::new(),
        };
        let query = format!(
            "SELECT name, sql FROM {prefix}sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' ORDER BY name"
        );
        let mut stmt = conn
            .prepare(&query)
            .context("Failed to prepare table query")?;

        let tables = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .context("Failed to query tables")?
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to collect table info")?;

        Ok(tables)
    }

    fn get_triggers_turso(
        conn: &Arc<turso_core::Connection>,
        db_name: Option<&str>,
    ) -> Result<Vec<Trigger>> {
        let prefix = db_name.map_or_else(String::new, |db| format!("{db}."));
        let query = format!(
            "SELECT name, tbl_name, sql FROM {prefix}sqlite_master WHERE type='trigger' ORDER BY name"
        );
        let mut triggers = Vec::new();
        let mut rows = conn
            .query(&query)
            .context("Failed to query trigger info")?
            .context("Expected rows from trigger query")?;

        rows.run_with_row_callback(|row| {
            let (turso_core::Value::Text(name), turso_core::Value::Text(table_name)) =
                (row.get_value(0), row.get_value(1))
            else {
                return Ok(());
            };
            let sql = match row.get_value(2) {
                turso_core::Value::Text(sql) => Some(sql.as_str().to_string()),
                _ => None,
            };
            triggers.push(Self::new_trigger(
                name.as_str(),
                table_name.as_str(),
                db_name,
                sql.as_deref(),
            ));
            Ok(())
        })
        .context("Failed to iterate trigger info")?;

        Ok(triggers)
    }

    fn get_triggers_sqlite(
        conn: &rusqlite::Connection,
        db_name: Option<&str>,
    ) -> Result<Vec<Trigger>> {
        let prefix = db_name.map_or_else(String::new, |db| format!("{db}."));
        let query = format!(
            "SELECT name, tbl_name, sql FROM {prefix}sqlite_master WHERE type='trigger' ORDER BY name"
        );
        let mut stmt = conn
            .prepare(&query)
            .context("Failed to prepare trigger query")?;

        stmt.query_map([], |row| {
            let sql: Option<String> = row.get(2)?;
            Ok(Self::new_trigger(
                &row.get::<_, String>(0)?,
                &row.get::<_, String>(1)?,
                db_name,
                sql.as_deref(),
            ))
        })
        .context("Failed to query triggers")?
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("Failed to collect trigger info")
    }

    /// Determine if a CREATE TABLE SQL statement declares a STRICT table.
    fn sql_is_strict(sql: &str) -> bool {
        let trimmed = sql.trim_end().to_uppercase();
        if let Some(pos) = trimmed.rfind(')') {
            let after_paren = trimmed[pos + 1..].trim();
            after_paren == "STRICT"
        } else {
            false
        }
    }

    /// Introspect schema from a Turso connection, including attached databases.
    pub(crate) fn from_turso_with_attached(
        conn: &Arc<turso_core::Connection>,
        keys: Keys,
    ) -> Result<Schema> {
        let mut builder = SchemaBuilder::new();
        builder = Self::populate_turso_schema(conn, builder, None, keys)?;
        builder = Self::populate_turso_schema(conn, builder, Some("temp"), keys)?;

        for db_name in Self::get_attached_databases_turso(conn)? {
            if db_name == "temp" {
                continue;
            }
            builder = Self::populate_turso_schema(conn, builder, Some(&db_name), keys)?;
        }

        Ok(builder.build())
    }

    /// Introspect schema from a SQLite connection, including attached databases.
    pub(crate) fn from_sqlite_with_attached(
        conn: &rusqlite::Connection,
        keys: Keys,
    ) -> Result<Schema> {
        let mut builder = SchemaBuilder::new();
        builder = Self::populate_sqlite_schema(conn, builder, None, keys)?;
        builder = Self::populate_sqlite_schema(conn, builder, Some("temp"), keys)?;

        for db_name in Self::get_attached_databases_sqlite(conn)? {
            if db_name == "temp" {
                continue;
            }
            builder = Self::populate_sqlite_schema(conn, builder, Some(&db_name), keys)?;
        }

        Ok(builder.build())
    }

    /// Get names of non-main databases, including `temp`, from Turso.
    fn get_attached_databases_turso(conn: &Arc<turso_core::Connection>) -> Result<Vec<String>> {
        let mut databases = Vec::new();
        let mut rows = conn
            .query("PRAGMA database_list")
            .context("Failed to query database_list")?
            .context("Expected rows from PRAGMA database_list")?;

        rows.run_with_row_callback(|row| {
            if let turso_core::Value::Text(name) = row.get_value(1) {
                let name = name.as_str();
                if name != "main" {
                    databases.push(name.to_string());
                }
            }
            Ok(())
        })
        .context("Failed to iterate database_list")?;

        Ok(databases)
    }

    /// Get names of non-main databases, including `temp`, from SQLite.
    fn get_attached_databases_sqlite(conn: &rusqlite::Connection) -> Result<Vec<String>> {
        let mut stmt = conn
            .prepare("PRAGMA database_list")
            .context("Failed to prepare database_list query")?;

        let databases = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .context("Failed to query database_list")?
            .filter_map(|r| r.ok())
            .filter(|name| name != "main")
            .collect();

        Ok(databases)
    }

    /// Get columns from a Turso connection using a custom PRAGMA query.
    fn get_columns_turso_query(
        conn: &Arc<turso_core::Connection>,
        query: &str,
    ) -> Result<Vec<ColumnDef>> {
        let mut columns = Vec::new();
        let mut rows = conn
            .query(query)
            .context("Failed to query column info")?
            .context("Expected rows from PRAGMA")?;

        rows.run_with_row_callback(|row| {
            let name = match row.get_value(1) {
                turso_core::Value::Text(s) => s.as_str().to_string(),
                _ => return Ok(()),
            };

            let declared_type = match row.get_value(2) {
                turso_core::Value::Text(s) => Some(s.as_str().to_string()),
                _ => None,
            };
            let type_str = declared_type
                .as_deref()
                .map_or_else(|| "TEXT".to_string(), str::to_uppercase);

            let notnull = match row.get_value(3) {
                turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => *i != 0,
                _ => false,
            };

            let pk = match row.get_value(5) {
                turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => *i != 0,
                _ => false,
            };

            let data_type = Self::parse_type(&type_str);
            let mut column = Self::new_column(name, data_type, declared_type);

            if !notnull && !pk {
                // Column is nullable (default)
            } else {
                column = column.not_null();
            }

            if pk {
                column = column.primary_key();
            }

            columns.push(column);
            Ok(())
        })
        .context("Failed to iterate columns")?;

        Ok(columns)
    }

    fn populate_turso_schema(
        conn: &Arc<turso_core::Connection>,
        mut builder: SchemaBuilder,
        db_name: Option<&str>,
        keys: Keys,
    ) -> Result<SchemaBuilder> {
        if let Some(db_name) = db_name {
            builder = builder.database(db_name.to_string());
        }

        for (table_name, sql) in Self::get_table_info_turso(conn, db_name)? {
            let columns_query = match db_name {
                Some(db_name) => format!("PRAGMA {db_name}.table_info(\"{table_name}\")"),
                None => format!("PRAGMA table_info(\"{table_name}\")"),
            };
            let columns = Self::get_columns_turso_query(conn, &columns_query)?;
            if !columns.is_empty() {
                let query = |sql: &str| Self::turso_text_query(conn, sql);
                let (foreign_keys, unique_keys) = match keys {
                    Keys::Read => {
                        Self::table_keys(&query, db_name, &table_name, &columns, sql.as_deref())?
                    }
                    Keys::Skip => (Vec::new(), Vec::new()),
                };
                let mut table = if sql.as_deref().is_some_and(Self::sql_is_strict) {
                    Table::new_strict(table_name.clone(), columns)
                } else {
                    Table::new(table_name.clone(), columns)
                };
                table.foreign_keys = foreign_keys;
                table.unique_keys = unique_keys;
                let table = match db_name {
                    Some(db_name) => table.in_database(db_name.to_string()),
                    None => table,
                };
                builder = builder.table(table);
            }

            for index in Self::get_indexes_turso(conn, db_name, &table_name)? {
                builder = builder.index(index);
            }
        }

        for trigger in Self::get_triggers_turso(conn, db_name)? {
            builder = builder.trigger(trigger);
        }

        let query = |sql: &str| Self::turso_text_query(conn, sql);
        let tables = builder.tables_so_far().to_vec();
        for view in Self::get_views(&query, db_name, &tables)? {
            builder = builder.view(view);
        }

        Ok(builder)
    }

    fn populate_sqlite_schema(
        conn: &rusqlite::Connection,
        mut builder: SchemaBuilder,
        db_name: Option<&str>,
        keys: Keys,
    ) -> Result<SchemaBuilder> {
        if let Some(db_name) = db_name {
            builder = builder.database(db_name.to_string());
        }

        for (table_name, sql) in Self::get_table_info_sqlite(conn, db_name)? {
            let columns = Self::get_columns_sqlite_query(conn, db_name, &table_name)?;
            if !columns.is_empty() {
                let query = |sql: &str| Self::sqlite_text_query(conn, sql);
                let (foreign_keys, unique_keys) = match keys {
                    Keys::Read => {
                        Self::table_keys(&query, db_name, &table_name, &columns, sql.as_deref())?
                    }
                    Keys::Skip => (Vec::new(), Vec::new()),
                };
                let mut table = if sql.as_deref().is_some_and(Self::sql_is_strict) {
                    Table::new_strict(table_name.clone(), columns)
                } else {
                    Table::new(table_name.clone(), columns)
                };
                table.foreign_keys = foreign_keys;
                table.unique_keys = unique_keys;
                let table = match db_name {
                    Some(db_name) => table.in_database(db_name.to_string()),
                    None => table,
                };
                builder = builder.table(table);
            }

            for index in Self::get_indexes_sqlite(conn, db_name, &table_name)? {
                builder = builder.index(index);
            }
        }

        for trigger in Self::get_triggers_sqlite(conn, db_name)? {
            builder = builder.trigger(trigger);
        }

        let query = |sql: &str| Self::sqlite_text_query(conn, sql);
        let tables = builder.tables_so_far().to_vec();
        for view in Self::get_views(&query, db_name, &tables)? {
            builder = builder.view(view);
        }

        Ok(builder)
    }

    /// A trigger of the database `db_name`, with what its stored CREATE
    /// TRIGGER statement `sql` says.
    fn new_trigger(
        name: &str,
        table_name: &str,
        db_name: Option<&str>,
        sql: Option<&str>,
    ) -> Trigger {
        let trigger = Trigger::new(name, table_name);
        let trigger = match sql.and_then(trigger_definition) {
            Some(definition) => trigger.with_definition(definition),
            None => trigger,
        };
        match db_name {
            Some(db_name) => trigger.in_database(db_name),
            None => trigger,
        }
    }

    /// The views of the database `db_name`, read with `query`. The views
    /// that IVM mode creates on Turso only are left out: their names start
    /// with `ivm_`, and a materialized view is one of them.
    fn get_views(
        query: &dyn Fn(&str) -> Result<TextRows>,
        db_name: Option<&str>,
        tables: &[Table],
    ) -> Result<Vec<View>> {
        let prefix = db_name.map_or_else(String::new, |db| format!("{db}."));
        let rows = query(&format!(
            "SELECT name, sql FROM {prefix}sqlite_master WHERE type='view' \
             AND name NOT LIKE 'ivm\\_%' ESCAPE '\\' ORDER BY name"
        ))?;
        let mut views = Vec::new();
        for row in rows {
            let Some(name) = row.first().cloned().flatten() else {
                continue;
            };
            let sql = row.get(1).cloned().flatten();
            // A view whose query no longer resolves, for example after a
            // DROP TABLE of a table it reads, has no columns that a
            // statement can use.
            let columns = query(&format!("PRAGMA {prefix}table_info(\"{name}\")"))
                .map(|rows| rows.iter().filter_map(|row| view_column(row)).collect())
                .unwrap_or_default();
            let view = View::new(name, columns);
            let view = match sql.as_deref() {
                Some(sql) => {
                    let (sources, column_sources) =
                        view_sources(sql, view.columns.len(), db_name, tables);
                    view.with_sources(sources, column_sources)
                }
                None => view,
            };
            views.push(match db_name {
                Some(db_name) => view.in_database(db_name),
                None => view,
            });
        }
        Ok(views)
    }

    /// Run `sql` on Turso and return its rows as text.
    pub(crate) fn turso_text_query(
        conn: &Arc<turso_core::Connection>,
        sql: &str,
    ) -> Result<TextRows> {
        let mut out = Vec::new();
        let mut rows = conn
            .query(sql)
            .with_context(|| format!("Failed to run {sql}"))?
            .with_context(|| format!("Expected rows from {sql}"))?;
        rows.run_with_row_callback(|row| {
            let values = (0..row.len())
                .map(|i| match row.get_value(i) {
                    turso_core::Value::Null => None,
                    turso_core::Value::Text(s) => Some(s.as_str().to_string()),
                    other => Some(other.to_string()),
                })
                .collect();
            out.push(values);
            Ok(())
        })
        .with_context(|| format!("Failed to iterate {sql}"))?;
        Ok(out)
    }

    /// Run `sql` on SQLite and return its rows as text.
    pub(crate) fn sqlite_text_query(conn: &rusqlite::Connection, sql: &str) -> Result<TextRows> {
        use rusqlite::types::ValueRef;
        let mut stmt = conn
            .prepare(sql)
            .with_context(|| format!("Failed to prepare {sql}"))?;
        let column_count = stmt.column_count();
        let rows = stmt
            .query_map([], |row| {
                (0..column_count)
                    .map(|i| {
                        Ok(match row.get_ref(i)? {
                            ValueRef::Null => None,
                            ValueRef::Integer(v) => Some(v.to_string()),
                            ValueRef::Real(v) => Some(v.to_string()),
                            ValueRef::Text(v) | ValueRef::Blob(v) => {
                                Some(String::from_utf8_lossy(v).into_owned())
                            }
                        })
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .with_context(|| format!("Failed to run {sql}"))?
            .collect::<rusqlite::Result<Vec<_>>>()
            .with_context(|| format!("Failed to collect {sql}"))?;
        Ok(rows)
    }

    /// The foreign keys and the unique keys (see `Table::unique_keys`) of a
    /// table, read with `query` from `PRAGMA foreign_key_list`,
    /// `PRAGMA index_list` and `PRAGMA index_info`. The pragma does not
    /// report whether a foreign key is deferred, so that is read from
    /// `create_sql`, the stored CREATE TABLE statement.
    fn table_keys(
        query: &dyn Fn(&str) -> Result<TextRows>,
        db_name: Option<&str>,
        table_name: &str,
        columns: &[ColumnDef],
        create_sql: Option<&str>,
    ) -> Result<(Vec<ForeignKey>, Vec<Vec<String>>)> {
        let prefix = db_name.map_or_else(String::new, |db| format!("{db}."));
        let foreign_key_rows = query(&format!(
            "PRAGMA {prefix}foreign_key_list(\"{table_name}\")"
        ))?;
        let mut foreign_keys = Self::foreign_keys_from_list(&foreign_key_rows, db_name)
            .with_context(|| format!("Failed to read the foreign keys of {table_name}"))?;
        if let Some(sql) = create_sql.filter(|_| !foreign_keys.is_empty()) {
            let deferred = deferred_foreign_keys(sql)
                .with_context(|| format!("Failed to parse the CREATE TABLE of {table_name}"))?;
            for fk in &mut foreign_keys {
                fk.deferred = deferred.iter().any(|columns| {
                    columns.len() == fk.columns.len()
                        && columns
                            .iter()
                            .zip(&fk.columns)
                            .all(|(a, b)| a.eq_ignore_ascii_case(b))
                });
            }
        }

        // A rowid alias primary key has no index. A primary key of several
        // columns has one, with the columns in key order.
        let mut unique_keys: Vec<Vec<String>> = Vec::new();
        let primary_key: Vec<String> = columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();
        if primary_key.len() == 1 {
            unique_keys.push(primary_key);
        }
        for index in query(&format!("PRAGMA {prefix}index_list(\"{table_name}\")"))? {
            let origin = index.get(3).cloned().flatten();
            let partial = index.get(4).cloned().flatten();
            let is_constraint = matches!(origin.as_deref(), Some("u" | "pk"));
            if !is_constraint || partial.as_deref() == Some("1") {
                continue;
            }
            let Some(index_name) = index.get(1).cloned().flatten() else {
                continue;
            };
            let key: Option<Vec<String>> =
                query(&format!("PRAGMA {prefix}index_info(\"{index_name}\")"))?
                    .into_iter()
                    .map(|column| column.get(2).cloned().flatten())
                    .collect();
            if let Some(key) = key.filter(|key| !key.is_empty() && !unique_keys.contains(key)) {
                unique_keys.push(key);
            }
        }
        Ok((foreign_keys, unique_keys))
    }

    /// Group the rows of `PRAGMA foreign_key_list` (id, seq, table, from, to,
    /// on_update, on_delete, match) into foreign keys. SQLite keeps a parent
    /// in the child's database, so the parent database is `db_name`. A
    /// foreign key that names no parent columns references the parent's
    /// primary key and gets no parent columns.
    fn foreign_keys_from_list(rows: &TextRows, db_name: Option<&str>) -> Result<Vec<ForeignKey>> {
        let text = |row: &[Option<String>], i: usize, what: &str| -> Result<String> {
            row.get(i)
                .cloned()
                .flatten()
                .with_context(|| format!("foreign_key_list row {row:?} has no {what}"))
        };
        let number = |row: &[Option<String>], i: usize, what: &str| -> Result<i64> {
            text(row, i, what)?
                .parse()
                .with_context(|| format!("foreign_key_list {what} is not an integer"))
        };
        // Order the rows by foreign key id, then by position in the key.
        let mut ordered = Vec::with_capacity(rows.len());
        for row in rows {
            ordered.push((number(row, 0, "id")?, number(row, 1, "seq")?, row));
        }
        ordered.sort_by_key(|(id, seq, _)| (*id, *seq));
        let mut foreign_keys = Vec::new();
        for members in ordered.chunk_by(|a, b| a.0 == b.0) {
            let first = members[0].2;
            let mut columns = Vec::with_capacity(members.len());
            let mut parent_columns = Vec::with_capacity(members.len());
            for (_, _, row) in members {
                columns.push(text(row, 3, "from")?);
                parent_columns.push(row.get(4).cloned().flatten());
            }
            let parent_columns = if parent_columns.iter().all(Option::is_none) {
                Vec::new()
            } else {
                parent_columns
                    .into_iter()
                    .map(Option::unwrap_or_default)
                    .collect()
            };
            foreign_keys.push(ForeignKey {
                columns,
                parent_database: db_name.map(str::to_string),
                parent_table: text(first, 2, "table")?,
                parent_columns,
                on_delete: Self::parse_fk_action(&text(first, 6, "on_delete")?)?,
                on_update: Self::parse_fk_action(&text(first, 5, "on_update")?)?,
                deferred: false,
            });
        }
        Ok(foreign_keys)
    }

    fn parse_fk_action(action: &str) -> Result<FkAction> {
        Ok(match action.to_uppercase().as_str() {
            "NO ACTION" => FkAction::NoAction,
            "RESTRICT" => FkAction::Restrict,
            "SET NULL" => FkAction::SetNull,
            "SET DEFAULT" => FkAction::SetDefault,
            "CASCADE" => FkAction::Cascade,
            other => anyhow::bail!("unknown foreign key action {other:?}"),
        })
    }

    fn get_columns_sqlite_query(
        conn: &rusqlite::Connection,
        db_name: Option<&str>,
        table_name: &str,
    ) -> Result<Vec<ColumnDef>> {
        let query = match db_name {
            Some(db_name) => format!("PRAGMA {db_name}.table_info(\"{table_name}\")"),
            None => format!("PRAGMA table_info(\"{table_name}\")"),
        };
        let mut stmt = conn.prepare(&query).context("Failed to prepare PRAGMA")?;

        let columns = stmt
            .query_map([], |row| {
                let name: String = row.get(1)?;
                let declared_type: Option<String> = row.get(2).ok();
                let notnull: i64 = row.get(3)?;
                let pk: i64 = row.get(5)?;

                Ok((name, declared_type, notnull != 0, pk != 0))
            })
            .context("Failed to query columns")?
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to collect columns")?;

        let mut result = Vec::new();
        for (name, declared_type, notnull, pk) in columns {
            let type_str = declared_type.as_deref().unwrap_or("TEXT");
            let data_type = Self::parse_type(&type_str.to_uppercase());
            let mut column = Self::new_column(name, data_type, declared_type);

            if notnull || pk {
                column = column.not_null();
            }

            if pk {
                column = column.primary_key();
            }

            result.push(column);
        }

        Ok(result)
    }

    /// A column with the declared type that `PRAGMA table_info` reports, if
    /// it reports one.
    fn new_column(name: String, data_type: DataType, declared_type: Option<String>) -> ColumnDef {
        let column = ColumnDef::new(name, data_type);
        match declared_type.filter(|declared| !declared.is_empty()) {
            Some(declared) => column.declared_type(declared),
            None => column,
        }
    }

    fn get_indexes_turso(
        conn: &Arc<turso_core::Connection>,
        db_name: Option<&str>,
        table_name: &str,
    ) -> Result<Vec<Index>> {
        let query = match db_name {
            Some(db_name) => format!("PRAGMA {db_name}.index_list(\"{table_name}\")"),
            None => format!("PRAGMA index_list(\"{table_name}\")"),
        };
        let mut indexes = Vec::new();
        let mut rows = conn
            .query(&query)
            .context("Failed to query index info")?
            .context("Expected rows from PRAGMA index_list")?;

        rows.run_with_row_callback(|row| {
            let name = match row.get_value(1) {
                turso_core::Value::Text(s) => s.as_str().to_string(),
                _ => return Ok(()),
            };
            let unique = match row.get_value(2) {
                turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => *i != 0,
                _ => false,
            };
            let origin = match row.get_value(3) {
                turso_core::Value::Text(s) => Some(s.as_str().to_string()),
                _ => None,
            };
            if origin.as_deref().is_some_and(|origin| origin != "c")
                || name.starts_with("sqlite_autoindex_")
            {
                return Ok(());
            }

            let columns = Self::get_index_columns_turso(conn, db_name, &name).map_err(|err| {
                turso_core::LimboError::InternalError(format!(
                    "Failed to introspect index columns for {name}: {err}"
                ))
            })?;
            let mut index = Index::new(name, table_name.to_string(), columns);
            if unique {
                index = index.unique();
            }
            if let Some(db_name) = db_name {
                index = index.in_database(db_name.to_string());
            }
            indexes.push(index);
            Ok(())
        })
        .context("Failed to iterate index_list")?;

        Ok(indexes)
    }

    fn get_indexes_sqlite(
        conn: &rusqlite::Connection,
        db_name: Option<&str>,
        table_name: &str,
    ) -> Result<Vec<Index>> {
        let query = match db_name {
            Some(db_name) => format!("PRAGMA {db_name}.index_list(\"{table_name}\")"),
            None => format!("PRAGMA index_list(\"{table_name}\")"),
        };
        let mut stmt = conn
            .prepare(&query)
            .context("Failed to prepare PRAGMA index_list")?;

        let mut indexes = Vec::new();
        let rows = stmt
            .query_map([], |row| {
                let name: String = row.get(1)?;
                let unique: i64 = row.get(2)?;
                let origin: String = row.get::<_, String>(3)?;
                Ok((name, unique != 0, origin))
            })
            .context("Failed to query index_list")?;

        for row in rows {
            let (name, unique, origin) = row.context("Failed to read index_list row")?;
            if origin != "c" || name.starts_with("sqlite_autoindex_") {
                continue;
            }
            let columns = Self::get_index_columns_sqlite(conn, db_name, &name)?;
            let mut index = Index::new(name, table_name.to_string(), columns);
            if unique {
                index = index.unique();
            }
            if let Some(db_name) = db_name {
                index = index.in_database(db_name.to_string());
            }
            indexes.push(index);
        }

        Ok(indexes)
    }

    fn get_index_columns_turso(
        conn: &Arc<turso_core::Connection>,
        db_name: Option<&str>,
        index_name: &str,
    ) -> Result<Vec<String>> {
        let query = match db_name {
            Some(db_name) => format!("PRAGMA {db_name}.index_info(\"{index_name}\")"),
            None => format!("PRAGMA index_info(\"{index_name}\")"),
        };
        let mut columns = Vec::new();
        let mut rows = conn
            .query(&query)
            .context("Failed to query index columns")?
            .context("Expected rows from PRAGMA index_info")?;

        rows.run_with_row_callback(|row| {
            // Expression index columns have cid < 0 (typically -2).
            // Skip them since they don't map to a named column.
            let cid = match row.get_value(1) {
                turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => *i,
                _ => return Ok(()),
            };
            if cid < 0 {
                return Ok(());
            }
            if let turso_core::Value::Text(name) = row.get_value(2) {
                columns.push(name.as_str().to_string());
            }
            Ok(())
        })
        .context("Failed to iterate index_info")?;

        Ok(columns)
    }

    fn get_index_columns_sqlite(
        conn: &rusqlite::Connection,
        db_name: Option<&str>,
        index_name: &str,
    ) -> Result<Vec<String>> {
        let query = match db_name {
            Some(db_name) => format!("PRAGMA {db_name}.index_info(\"{index_name}\")"),
            None => format!("PRAGMA index_info(\"{index_name}\")"),
        };
        let mut stmt = conn
            .prepare(&query)
            .context("Failed to prepare PRAGMA index_info")?;

        // Expression index columns return NULL for the column name.
        // We skip them since they don't map to a named column.
        let columns = stmt
            .query_map([], |row| row.get::<_, Option<String>>(2))
            .context("Failed to query index_info")?
            .filter_map(|r| r.ok().flatten())
            .collect();
        Ok(columns)
    }

    fn parse_type(type_str: &str) -> DataType {
        // SQLite type affinity rules (simplified)
        let upper = type_str.to_uppercase();
        // Check for array types first (e.g., "INTEGER[]", "TEXT[]", "REAL[]")
        if upper.ends_with("[]") {
            let base = upper.trim_end_matches("[]").trim();
            return if base.contains("INT") {
                DataType::IntegerArray
            } else if base.contains("REAL") || base.contains("FLOA") || base.contains("DOUB") {
                DataType::RealArray
            } else {
                DataType::TextArray
            };
        }
        // The affinity rules of SQLite, in the order SQLite applies them.
        // ANY is the untyped column type of a STRICT table.
        if upper.contains("INT") {
            DataType::Integer
        } else if upper.contains("CHAR") || upper.contains("CLOB") || upper.contains("TEXT") {
            DataType::Text
        } else if upper.contains("BLOB") {
            DataType::Blob
        } else if upper.is_empty() || upper == "ANY" {
            DataType::Any
        } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
            DataType::Real
        } else {
            DataType::Numeric
        }
    }
}

/// A column of a view from a row of `PRAGMA table_info`. A name that is not
/// a plain identifier, such as the text of an expression that SQLite takes
/// as the name of a result column without an alias, is quoted, so that the
/// generator can write it as it is.
fn view_column(row: &[Option<String>]) -> Option<ColumnDef> {
    let name = row.get(1).cloned().flatten()?;
    let declared_type = row.get(2).cloned().flatten();
    let data_type = SchemaIntrospector::parse_type(&declared_type.clone().unwrap_or_default());
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    let name = if plain {
        name
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    };
    Some(SchemaIntrospector::new_column(
        name,
        data_type,
        declared_type,
    ))
}

/// The relations that a stored CREATE VIEW statement reads, by name, and for
/// each of its `column_count` columns the column of a table of the view's
/// FROM clause that the column shows unchanged, as (table, column). A view
/// of the database `db_name` reads the tables of `tables` in that database,
/// and a TEMP view also those of the main database. `*` shows the columns of
/// a FROM clause with one table. Without a known source, a column has
/// `None`; every column has `None` when the statement cannot be read.
fn view_sources(
    sql: &str,
    column_count: usize,
    db_name: Option<&str>,
    tables: &[Table],
) -> (Vec<String>, Vec<Option<(String, String)>>) {
    use turso_core::ast::{Cmd, Expr, OneSelect, ResultColumn, SelectTable, Stmt};
    let unknown = || (Vec::new(), vec![None; column_count]);
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let Some(Ok(Cmd::Stmt(Stmt::CreateView { select, .. }))) = parser.next() else {
        return unknown();
    };
    let OneSelect::Select { columns, from, .. } = &select.body.select else {
        return unknown();
    };
    // (name, alias) of each table of the FROM clause.
    let mut items: Vec<(String, Option<String>)> = Vec::new();
    if let Some(from) = from {
        let tables = std::iter::once(from.select.as_ref())
            .chain(from.joins.iter().map(|j| j.table.as_ref()));
        for table in tables {
            if let SelectTable::Table(name, alias, _) = table {
                let alias = alias.as_ref().map(|alias| match alias {
                    turso_core::ast::As::As(name) | turso_core::ast::As::Elided(name) => {
                        name.as_str().to_string()
                    }
                    other => format!("{other:?}"),
                });
                items.push((name.name.as_str().to_string(), alias));
            }
        }
    }
    let sources: Vec<String> = items.iter().map(|(name, _)| name.clone()).collect();
    let table_columns = |name: &str| -> Option<Vec<String>> {
        tables
            .iter()
            .find(|t| {
                t.name == name
                    && (t.database.as_deref() == db_name
                        || (db_name == Some("temp") && t.database.is_none()))
            })
            .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
    };
    let mut column_sources: Vec<Option<(String, String)>> = Vec::new();
    for column in columns {
        match column {
            ResultColumn::Star => match items.as_slice() {
                [(name, _)] => match table_columns(name) {
                    Some(names) => {
                        column_sources.extend(names.into_iter().map(|c| Some((name.clone(), c))))
                    }
                    None => return (sources, vec![None; column_count]),
                },
                _ => return (sources, vec![None; column_count]),
            },
            ResultColumn::TableStar(_) => return (sources, vec![None; column_count]),
            ResultColumn::Expr(expr, _) => column_sources.push(match expr.as_ref() {
                Expr::Id(column) if items.len() == 1 => {
                    Some((items[0].0.clone(), column.as_str().to_string()))
                }
                Expr::Qualified(qualifier, column) => items
                    .iter()
                    .find(|(name, alias)| {
                        alias
                            .as_deref()
                            .unwrap_or(name)
                            .eq_ignore_ascii_case(qualifier.as_str())
                    })
                    .map(|(name, _)| (name.clone(), column.as_str().to_string())),
                _ => None,
            }),
        }
    }
    if column_sources.len() != column_count {
        return (sources, vec![None; column_count]);
    }
    (sources, column_sources)
}

/// What a stored CREATE TRIGGER statement says: its timing, its event, the
/// columns of `UPDATE OF`, and the tables and views that its body writes.
/// `None` when the statement cannot be read.
fn trigger_definition(sql: &str) -> Option<TriggerDefinition> {
    use turso_core::ast::{Cmd, Stmt, TriggerCmd, TriggerEvent, TriggerTime};
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let Some(Ok(Cmd::Stmt(Stmt::CreateTrigger {
        time,
        event,
        commands,
        ..
    }))) = parser.next()
    else {
        return None;
    };
    let timing = match time {
        Some(TriggerTime::After) => TriggerTiming::After,
        Some(TriggerTime::InsteadOf) => TriggerTiming::InsteadOf,
        Some(TriggerTime::Before) | None => TriggerTiming::Before,
    };
    let (event, update_of) = match event {
        TriggerEvent::Insert => (TriggerEventKind::Insert, Vec::new()),
        TriggerEvent::Delete => (TriggerEventKind::Delete, Vec::new()),
        TriggerEvent::Update => (TriggerEventKind::Update, Vec::new()),
        TriggerEvent::UpdateOf(columns) => (
            TriggerEventKind::Update,
            columns.iter().map(|c| c.as_str().to_string()).collect(),
        ),
    };
    let writes = commands
        .iter()
        .filter_map(|command| match command {
            TriggerCmd::Insert { tbl_name, .. }
            | TriggerCmd::Update { tbl_name, .. }
            | TriggerCmd::Delete { tbl_name, .. } => Some(tbl_name.as_str().to_string()),
            TriggerCmd::Select(_) => None,
        })
        .collect();
    Some(TriggerDefinition {
        timing,
        event,
        update_of,
        writes,
    })
}

/// The child columns of every DEFERRABLE INITIALLY DEFERRED foreign key of
/// a stored CREATE TABLE statement, parsed with the SQLite parser.
/// `DEFERRABLE` alone, or with `INITIALLY IMMEDIATE`, is checked at once.
fn deferred_foreign_keys(create_sql: &str) -> Result<Vec<Vec<String>>> {
    use turso_core::ast::{
        Cmd, ColumnConstraint, CreateTableBody, DeferSubclause, InitDeferredPred, Stmt,
        TableConstraint,
    };
    let is_deferred = |clause: &Option<DeferSubclause>| {
        clause.as_ref().is_some_and(|clause| {
            clause.deferrable && clause.init_deferred == Some(InitDeferredPred::InitiallyDeferred)
        })
    };
    let mut parser = turso_parser::parser::Parser::new(create_sql.as_bytes());
    let cmd = parser
        .next()
        .context("the statement is empty")?
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let Cmd::Stmt(Stmt::CreateTable {
        body:
            CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints,
                ..
            },
        ..
    }) = cmd
    else {
        anyhow::bail!("not a CREATE TABLE with columns: {create_sql}");
    };
    let mut deferred = Vec::new();
    for column in &columns {
        for constraint in &column.constraints {
            if let ColumnConstraint::ForeignKey { defer_clause, .. } = &constraint.constraint {
                if is_deferred(defer_clause) {
                    deferred.push(vec![column.col_name.as_str().to_string()]);
                }
            }
        }
    }
    for constraint in &constraints {
        if let TableConstraint::ForeignKey {
            columns,
            defer_clause,
            ..
        } = &constraint.constraint
        {
            if is_deferred(defer_clause) {
                deferred.push(
                    columns
                        .iter()
                        .map(|c| c.col_name.as_str().to_string())
                        .collect(),
                );
            }
        }
    }
    Ok(deferred)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_parse_type() {
        assert!(matches!(
            SchemaIntrospector::parse_type("INTEGER"),
            DataType::Integer
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("INT"),
            DataType::Integer
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("BIGINT"),
            DataType::Integer
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("REAL"),
            DataType::Real
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("FLOAT"),
            DataType::Real
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("DOUBLE"),
            DataType::Real
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("TEXT"),
            DataType::Text
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("VARCHAR(255)"),
            DataType::Text
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("BLOB"),
            DataType::Blob
        ));
        assert!(matches!(SchemaIntrospector::parse_type(""), DataType::Any));
        assert!(matches!(
            SchemaIntrospector::parse_type("DECIMAL(10,2)"),
            DataType::Numeric
        ));
        assert!(matches!(
            SchemaIntrospector::parse_type("BOOLEAN"),
            DataType::Numeric
        ));
    }

    #[test]
    fn test_sqlite_with_attached_always_includes_temp_database() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();

        let schema = SchemaIntrospector::from_sqlite_with_attached(&conn, Keys::Read).unwrap();

        assert!(
            schema.attached_databases.contains(&"temp".to_string()),
            "temp should be available as a fuzz target even before temp objects exist"
        );
    }

    #[test]
    fn test_sqlite_with_attached_discovers_temp_tables() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute("CREATE TEMP TABLE t(x INTEGER)", []).unwrap();

        let schema = SchemaIntrospector::from_sqlite_with_attached(&conn, Keys::Read).unwrap();
        let temp_tables = schema.table_names_in_database(Some("temp"));

        assert_eq!(temp_tables, HashSet::from([String::from("t")]));
    }

    #[test]
    fn test_sqlite_with_attached_discovers_triggers() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "
            CREATE TABLE main_table(x INTEGER);
            CREATE TRIGGER main_trigger AFTER INSERT ON main_table BEGIN SELECT 1; END;
            CREATE TEMP TRIGGER temp_trigger AFTER INSERT ON main_table BEGIN SELECT 1; END;
            ",
        )
        .unwrap();

        let schema = SchemaIntrospector::from_sqlite_with_attached(&conn, Keys::Read).unwrap();
        let triggers: HashSet<_> = schema
            .triggers
            .iter()
            .map(|trigger| {
                (
                    trigger.qualified_name(),
                    trigger.table_name.as_str().to_string(),
                )
            })
            .collect();

        assert_eq!(
            triggers,
            HashSet::from([
                ("main_trigger".to_string(), "main_table".to_string()),
                ("temp.temp_trigger".to_string(), "main_table".to_string()),
            ])
        );
    }

    #[test]
    fn introspection_reads_foreign_keys_and_unique_keys() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "ATTACH ':memory:' AS aux;
             CREATE TABLE aux.p (id INTEGER PRIMARY KEY, a, b, UNIQUE (a, b));
             CREATE TABLE aux.c (
                 x, y, z REFERENCES p ON DELETE SET DEFAULT,
                 FOREIGN KEY (x, y) REFERENCES p(a, b) ON UPDATE CASCADE
             );",
        )
        .unwrap();

        let schema = SchemaIntrospector::from_sqlite_with_attached(&conn, Keys::Read).unwrap();
        let parent = schema.table_in_database("p", Some("aux")).unwrap();
        assert_eq!(
            parent.unique_keys,
            vec![
                vec!["id".to_string()],
                vec!["a".to_string(), "b".to_string()]
            ]
        );
        let child = schema.table_in_database("c", Some("aux")).unwrap();
        let foreign_keys: HashSet<ForeignKey> = child.foreign_keys.iter().cloned().collect();
        let aux = Some("aux".to_string());
        assert_eq!(
            foreign_keys,
            HashSet::from([
                ForeignKey {
                    columns: vec!["z".to_string()],
                    parent_database: aux.clone(),
                    parent_table: "p".to_string(),
                    parent_columns: Vec::new(),
                    on_delete: FkAction::SetDefault,
                    on_update: FkAction::NoAction,
                    deferred: false,
                },
                ForeignKey {
                    columns: vec!["x".to_string(), "y".to_string()],
                    parent_database: aux,
                    parent_table: "p".to_string(),
                    parent_columns: vec!["a".to_string(), "b".to_string()],
                    on_delete: FkAction::NoAction,
                    on_update: FkAction::Cascade,
                    deferred: false,
                },
            ])
        );
    }

    /// An in-memory Turso connection with foreign keys on. The database
    /// must outlive the connection.
    fn turso_connection() -> (Arc<turso_core::Database>, Arc<turso_core::Connection>) {
        let db = turso_core::Database::open_file_with_flags(
            Arc::new(crate::memory::MemorySimIO::new(0)),
            "schema-test.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(turso_sqlite::SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(turso_core::ConnectOpts::new(
                turso_core::SessionRole::Superuser,
            ))
            .unwrap();
        conn.execute("PRAGMA foreign_keys=ON").unwrap();
        (db, conn)
    }

    #[test]
    fn both_engines_report_composite_primary_keys_deferral_and_forward_references() {
        // `c` references `later` before it exists; `later` then references
        // `c` back.
        let statements = [
            "CREATE TABLE p (a INTEGER NOT NULL, b TEXT, v, PRIMARY KEY (a, b))",
            "CREATE TABLE c (id INTEGER PRIMARY KEY, x, y, \
             z REFERENCES later DEFERRABLE INITIALLY DEFERRED, \
             w REFERENCES p(a) DEFERRABLE INITIALLY IMMEDIATE, \
             FOREIGN KEY (x, y) REFERENCES p ON DELETE CASCADE)",
            "CREATE TABLE later (id INTEGER PRIMARY KEY, cid REFERENCES c)",
        ];
        let (_db, turso) = turso_connection();
        let sqlite = rusqlite::Connection::open_in_memory().unwrap();
        sqlite.execute("PRAGMA foreign_keys=ON", []).unwrap();
        for sql in statements {
            turso.execute(sql).unwrap();
            sqlite.execute(sql, []).unwrap();
        }

        let turso = SchemaIntrospector::from_turso_with_attached(&turso, Keys::Read).unwrap();
        let sqlite = SchemaIntrospector::from_sqlite_with_attached(&sqlite, Keys::Read).unwrap();
        assert_eq!(foreign_key_mismatch(&turso, &sqlite), None);
        for schema in [&turso, &sqlite] {
            let parent = schema.table_in_database("p", None).unwrap();
            assert_eq!(parent.primary_key_columns(), ["a", "b"]);
            assert_eq!(parent.unique_keys, [["a", "b"]]);
            let child = schema.table_in_database("c", None).unwrap();
            let deferred: Vec<&str> = child
                .foreign_keys
                .iter()
                .filter(|fk| fk.deferred)
                .map(|fk| fk.parent_table.as_str())
                .collect();
            assert_eq!(deferred, ["later"]);
            for shape in [
                sql_gen::FkShape::CompositePrimaryKeyParent,
                sql_gen::FkShape::MutualReference,
                sql_gen::FkShape::DeferredChild,
            ] {
                assert!(
                    shape.is_present(schema, sql_gen::Dialect::Sqlite),
                    "{shape:?}"
                );
            }
        }
    }

    #[test]
    fn trigger_definitions_are_read_from_the_stored_statement() {
        let definition = trigger_definition(
            "CREATE TRIGGER trg INSTEAD OF UPDATE OF a, b ON v FOR EACH ROW WHEN NEW.a > 1 \
             BEGIN UPDATE t SET a = NEW.a WHERE id = OLD.id; INSERT INTO log VALUES (1); \
             SELECT RAISE(IGNORE); DELETE FROM w WHERE x = OLD.x; END",
        )
        .unwrap();
        assert_eq!(definition.timing, TriggerTiming::InsteadOf);
        assert_eq!(definition.event, TriggerEventKind::Update);
        assert_eq!(definition.update_of, ["a", "b"]);
        assert_eq!(definition.writes, ["t", "log", "w"]);
        let before =
            trigger_definition("CREATE TRIGGER trg DELETE ON t BEGIN SELECT 1; END").unwrap();
        assert_eq!(before.timing, TriggerTiming::Before);
        assert_eq!(before.event, TriggerEventKind::Delete);
    }

    #[test]
    fn both_engines_report_views_with_their_columns_and_sources() {
        let statements = [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b REAL)",
            "CREATE TABLE u (id INTEGER PRIMARY KEY, t_id INTEGER)",
            "CREATE VIEW v (k, x) AS SELECT id, a || 'x' FROM t WHERE b > 0",
            "CREATE VIEW w AS SELECT s0.id, s1.t_id AS tid, upper(s0.a) AS up \
             FROM t AS s0 JOIN u AS s1 ON s0.id = s1.t_id",
            "CREATE TEMP VIEW tv AS SELECT id, a, b FROM t",
            "CREATE VIEW sv AS SELECT * FROM t",
            "CREATE VIEW unnamed AS SELECT a || 'x' FROM t",
            "CREATE TRIGGER trg INSTEAD OF DELETE ON w BEGIN DELETE FROM t WHERE id = OLD.id; END",
        ];
        let pair = crate::shrink::EnginePair::build_strict(&statements.join("\n")).unwrap();
        let (turso, sqlite) = pair.connections();
        let turso = SchemaIntrospector::from_turso_with_attached(turso, Keys::Skip).unwrap();
        let sqlite = SchemaIntrospector::from_sqlite_with_attached(sqlite, Keys::Skip).unwrap();
        for schema in [&turso, &sqlite] {
            let v = schema.view_in_database("v", None).unwrap();
            let names: Vec<&str> = v.columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, ["k", "x"]);
            assert_eq!(v.sources, ["t"]);
            assert_eq!(
                v.column_sources,
                [Some(("t".to_string(), "id".to_string())), None]
            );
            let w = schema.view_in_database("w", None).unwrap();
            assert_eq!(w.sources, ["t", "u"]);
            assert_eq!(
                w.column_sources,
                [
                    Some(("t".to_string(), "id".to_string())),
                    Some(("u".to_string(), "t_id".to_string())),
                    None
                ]
            );
            let tv = schema.view_in_database("tv", Some("temp")).unwrap();
            assert_eq!(tv.columns.len(), 3);
            assert_eq!(
                tv.column_sources[2],
                Some(("t".to_string(), "b".to_string()))
            );
            let sv = schema.view_in_database("sv", None).unwrap();
            assert_eq!(sv.columns.len(), 3);
            assert_eq!(
                sv.column_sources[1],
                Some(("t".to_string(), "a".to_string()))
            );
            // A column named by the text of an expression is quoted.
            let unnamed = schema.view_in_database("unnamed", None).unwrap();
            assert!(unnamed.columns[0].name.starts_with('"'));
            let trigger = schema.triggers.iter().find(|t| t.name == "trg").unwrap();
            let definition = trigger.definition.as_ref().unwrap();
            assert_eq!(definition.timing, TriggerTiming::InsteadOf);
            assert_eq!(definition.writes, ["t"]);
        }
    }

    #[test]
    fn a_view_whose_table_is_gone_has_no_columns_in_sqlite() {
        let sqlite = rusqlite::Connection::open_in_memory().unwrap();
        sqlite
            .execute_batch(
                "CREATE TABLE t (a INTEGER); CREATE VIEW v AS SELECT a FROM t; DROP TABLE t;",
            )
            .unwrap();
        let schema = SchemaIntrospector::from_sqlite_with_attached(&sqlite, Keys::Skip).unwrap();
        let view = schema.view_in_database("v", None).unwrap();
        assert!(view.columns.is_empty());
        assert_eq!(view.sources, ["t"]);
        assert_eq!(schema.readable_views().count(), 0);
    }
}
