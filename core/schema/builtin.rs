//! The catalog tables and types that the schema of every database has,
//! whatever its dialect.

use super::{SchemaBuilder, Table};
use crate::pragma::PragmaVirtualTable;
use crate::sync::{Arc, OnceLock};
use crate::vtab::{VirtualTable, VirtualTableType};
use turso_ext::VTabKind;

/// Starts the schema of a database: the built-in catalog tables and, if
/// `enable_custom_types`, the catalog of types. A dialect adds its own tables
/// and types to the builder.
pub fn schema_builder(enable_custom_types: bool) -> crate::Result<SchemaBuilder> {
    let builder = SchemaBuilder::new()?.custom_types(enable_custom_types);
    builtin_catalog(builder, enable_custom_types)
}

/// Adds the standard SQLite-style catalog tables.
///
/// `pragma_*` virtual tables use the dedicated `VirtualTableType::Pragma`
/// variant (they aren't `InternalVirtualTable`), so they are added as
/// tables.
fn builtin_catalog(
    mut builder: SchemaBuilder,
    enable_custom_types: bool,
) -> crate::Result<SchemaBuilder> {
    for (name, table) in pragma_tables()? {
        builder = builder.table(name.clone(), Arc::clone(table));
    }

    #[cfg(feature = "json")]
    {
        builder = builder
            .internal_vtab(crate::json::vtab::JsonVirtualTable::json_each())?
            .internal_vtab(crate::json::vtab::JsonVirtualTable::json_tree())?;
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
/// so every schema shares them. A schema change that alters a shared table
/// copies it first, with `Arc::make_mut`.
fn pragma_tables() -> crate::Result<&'static [(String, Arc<Table>)]> {
    // Built once per process: building them parses the column definitions
    // of every PRAGMA, which was most of the time of opening an empty
    // in-memory database.
    static TABLES: OnceLock<Vec<(String, Arc<Table>)>> = OnceLock::new();
    if let Some(tables) = TABLES.get() {
        return Ok(tables);
    }
    let tables = PragmaVirtualTable::functions()
        .into_iter()
        .map(|(tab, columns)| {
            let vtab = VirtualTable {
                name: format!("pragma_{}", tab.pragma_name),
                columns: VirtualTable::columns_from_definitions(&columns)?,
                strict: false,
                kind: VTabKind::TableValuedFunction,
                vtab_type: VirtualTableType::Pragma(tab),
                vtab_id: 0,
                is_droppable: false,
                innocuous: true,
                connector: None,
            };
            Ok((vtab.name.clone(), Arc::new(Table::Virtual(Arc::new(vtab)))))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    // `OnceLock` rather than `LazyLock`, so a failed build returns its error.
    // Threads that race here build the same tables; the first one wins.
    Ok(TABLES.get_or_init(|| tables))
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
