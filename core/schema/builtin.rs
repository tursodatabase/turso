//! The catalog tables and types that the schema of every database has,
//! whatever its dialect.

use super::ident::{IdentRules, SqliteIdentRules};
use super::{SchemaBuilder, Table};
use crate::pragma::PragmaVirtualTable;
use crate::sync::{Arc, OnceLock};
use crate::vtab::{VirtualTable, VirtualTableType};
use turso_ext::VTabKind;

/// Starts the schema of a database: the built-in catalog tables and, if
/// `enable_custom_types`, the catalog of types. A dialect adds its own tables
/// and types to the builder.
pub fn schema_builder(
    rules: &'static dyn IdentRules,
    enable_custom_types: bool,
) -> crate::Result<SchemaBuilder> {
    let builder = SchemaBuilder::new()?
        .ident_rules(rules)
        .custom_types(enable_custom_types);
    builtin_catalog(builder, rules, enable_custom_types)
}

/// Adds the standard SQLite-style catalog tables.
///
/// `pragma_*` virtual tables use the dedicated `VirtualTableType::Pragma`
/// variant (they aren't `InternalVirtualTable`), so they are added as
/// tables.
fn builtin_catalog(
    mut builder: SchemaBuilder,
    rules: &'static dyn IdentRules,
    enable_custom_types: bool,
) -> crate::Result<SchemaBuilder> {
    let pragma_tables = pragma_tables()?;
    #[cfg(feature = "json")]
    let json_tables = json_tables()?;
    #[cfg(not(feature = "json"))]
    let json_tables: &[(Arc<str>, Arc<Table>)] = &[];
    // Each database makes a schema with these shared tables. Added one at a
    // time, they grew the map of its tables four times.
    builder = builder.reserve_tables(pragma_tables.len() + json_tables.len());

    for (name, table) in pragma_tables {
        builder = builder.table(Arc::clone(name), with_rules(table, rules));
    }

    for (name, table) in json_tables {
        let name = match rules.key(name) {
            std::borrow::Cow::Borrowed(_) => Arc::clone(name),
            std::borrow::Cow::Owned(key) => Arc::from(key),
        };
        builder = builder.table(name, with_rules(table, rules));
    }
    #[cfg(feature = "cli_only")]
    {
        builder = builder
            .internal_vtab(crate::dbpage::DbPageTable::new())?
            .internal_vtab(crate::btree_dump::BtreeDumpTable::new())?;
    }
    if enable_custom_types {
        builder = builder.internal_vtab(crate::turso_types_vtab::TursoTypesTable::new())?;
    }
    Ok(builder)
}

/// The `pragma_*` virtual tables, by name. They hold no state of a database,
/// so every schema shares them and their names. A schema change that alters
/// a shared table copies it first, with `Arc::make_mut`.
fn pragma_tables() -> crate::Result<&'static [(Arc<str>, Arc<Table>)]> {
    // Built once per process: building them parses the column definitions
    // of every PRAGMA, which was most of the time of opening an empty
    // in-memory database.
    static TABLES: OnceLock<Vec<(Arc<str>, Arc<Table>)>> = OnceLock::new();
    if let Some(tables) = TABLES.get() {
        return Ok(tables);
    }
    let tables = PragmaVirtualTable::functions()
        .into_iter()
        .map(|(tab, columns)| {
            let name = format!("pragma_{}", tab.pragma_name);
            let vtab = VirtualTable {
                columns: VirtualTable::columns_from_definitions(&name, &columns, None)?,
                name,
                strict: false,
                kind: VTabKind::TableValuedFunction,
                vtab_type: VirtualTableType::Pragma(tab),
                vtab_id: 0,
                is_droppable: false,
                innocuous: true,
                ident_rules: SqliteIdentRules::get(),
            };
            Ok((
                Arc::from(vtab.name.as_str()),
                Arc::new(Table::Virtual(Arc::new(vtab))),
            ))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    // `OnceLock` rather than `LazyLock`, so a failed build returns its error.
    // Threads that race here build the same tables; the first one wins.
    Ok(TABLES.get_or_init(|| tables))
}

/// The `json_each` and `json_tree` tables, by name. Like the pragma tables,
/// they hold no state of a database, so every schema shares them and,
/// when the rules do not change them, their names.
#[cfg(feature = "json")]
fn json_tables() -> crate::Result<&'static [(Arc<str>, Arc<Table>)]> {
    // Built once per process: each build parses the column definitions of
    // the tables, and each database kept its own copy of them.
    static TABLES: OnceLock<Vec<(Arc<str>, Arc<Table>)>> = OnceLock::new();
    if let Some(tables) = TABLES.get() {
        return Ok(tables);
    }
    let tables = [
        crate::json::vtab::JsonVirtualTable::json_each(),
        crate::json::vtab::JsonVirtualTable::json_tree(),
    ]
    .into_iter()
    .map(|table| {
        let vtab = VirtualTable::wrap_internal_table(table, SqliteIdentRules::get())?;
        Ok((
            Arc::from(vtab.name.as_str()),
            Arc::new(Table::Virtual(vtab)),
        ))
    })
    .collect::<crate::Result<Vec<_>>>()?;
    // Threads that race here build the same tables. The first one wins.
    Ok(TABLES.get_or_init(|| tables))
}

/// The shared pragma or JSON table `table`, with `rules` to compare the names
/// of its columns. Schemas with the rules that the shared tables have share
/// them.
fn with_rules(table: &Arc<Table>, rules: &'static dyn IdentRules) -> Arc<Table> {
    let Table::Virtual(vtab) = table.as_ref() else {
        return Arc::clone(table);
    };
    if vtab.ident_rules.id() == rules.id() {
        return Arc::clone(table);
    }
    let mut vtab = vtab.as_ref().clone();
    vtab.ident_rules = rules;
    Arc::new(Table::Virtual(Arc::new(vtab)))
}

#[cfg(test)]
mod tests {
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::security::roles::SessionRole;
    use crate::sync::Arc;
    use crate::{ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenOptions};

    #[test]
    fn opening_a_new_database_parses_no_sql() {
        let db = Database::open_file(
            Arc::new(MemoryIO::new()),
            ":memory:",
            Arc::new(DialectThatCannotParse),
        )
        .unwrap();
        db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
    }

    #[test]
    fn opening_a_new_mvcc_database_parses_no_sql() {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::default().with_mvcc(true)),
        )
        .unwrap();
        assert!(db.get_mv_store().is_some());
        db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
    }
}
