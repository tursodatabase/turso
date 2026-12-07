//! The rows of `pg_namespace`: the schemas of a database.
//!
//! `pg_namespace` is a catalog of [`crate::catalog_table`]. Its stored table
//! is where the database keeps the schemas that statements create:
//! `CREATE SCHEMA` inserts a row, `DROP SCHEMA` deletes it, and the schema
//! loader of core reads the rows to know the namespaces. As in PostgreSQL,
//! the oid of the row is the only identity of the schema, so it is also the
//! id of the namespace in core. A new schema takes its oid from the oid
//! counter of [`crate::oids`].
//!
//! The built-in rows are those of a database that `initdb` of PostgreSQL
//! made: `pg_catalog`, `pg_toast`, `public` and `information_schema`.
//! `public` is one of them, so no statement drops it. It is the default
//! namespace of the dialect.
//!
//! `pg_catalog` is the root namespace of core, which has the id 0, and its
//! oid is 11. It is the one namespace whose id is not its oid.

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    CmdContext, CreateSchema, DropSchema, Insn, LoadQuery, LoadStep, ProgramBuilder, Result, Row,
    SchemaLoad,
};
use turso_pg_catalog::{CatalogTable, PgNamespace};
use turso_pg_parser::sqlstate::SQLSTATE_READ_ONLY_SQL_TRANSACTION;

use crate::catalog::PostgresDialect;
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::error::sqlstate_error;

/// The oid that initdb gives the schema `public`.
pub(crate) const PUBLIC_NAMESPACE_OID: i64 = turso_pg_catalog::PG_PUBLIC_NAMESPACE as i64;

/// The namespace of the schema `public`.
pub(crate) const PUBLIC_NAMESPACE: NamespaceId = NamespaceId::new(PUBLIC_NAMESPACE_OID as u32);

const NAME_COLUMN: usize = 1;
const OWNER_COLUMN: usize = 2;

/// The oid of the schema of `namespace`.
pub(crate) fn namespace_oid(namespace: NamespaceId) -> i64 {
    if namespace.is_root() {
        return i64::from(crate::procs::PG_CATALOG);
    }
    i64::from(namespace.as_u32())
}

/// The query that reads the `(id, name)` of each schema that a statement
/// created from the stored table of `pg_namespace`. None while the database
/// has no such table, which is until the open functions of the frontend
/// create it. The query is a statement of the engine, so it reads the
/// stored table and not the built-in rows: `public` is the default
/// namespace of the dialect, and the other built-in schemas are not
/// namespaces of core.
fn namespace_rows_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgNamespace::NAME)
        .then(|| format!("SELECT oid, nspname FROM {}", PgNamespace::NAME))
}

/// The step that gives the schemas of the database to the schema of core:
/// it reads the rows of [`namespace_rows_query`], and core names the
/// namespaces from them. It runs before the step that loads the class
/// catalog, which names the schema of each relation.
#[derive(Default)]
pub(crate) struct NamespaceRows {
    queried: bool,
    rows: Vec<(i64, String)>,
}

impl LoadStep for NamespaceRows {
    fn next_query(&mut self, load: &mut SchemaLoad) -> Result<Option<LoadQuery>> {
        // The names are loaded already in a schema that the MVCC bootstrap
        // read while the database was opened.
        if self.queried || load.schema().namespace_names_loaded() {
            return Ok(None);
        }
        self.queried = true;
        if let Some(query) = namespace_rows_query(load.schema()) {
            return Ok(Some(LoadQuery::engine_metadata_read(query)));
        }
        load.schema_mut()?
            .load_namespace_names(&PostgresDialect::default(), &[])?;
        Ok(None)
    }

    fn row(&mut self, _load: &mut SchemaLoad, row: &Row) -> Result<()> {
        self.rows
            .push((row.get::<i64>(0)?, row.get::<&str>(1)?.to_string()));
        Ok(())
    }

    fn end_of_rows(&mut self, load: &mut SchemaLoad) -> Result<()> {
        load.schema_mut()?
            .load_namespace_names(&PostgresDialect::default(), &self.rows)
    }
}

/// Emits the insert of the row of a new schema, and puts its oid into the
/// register that core reads the id of the namespace from.
pub(crate) fn emit_create_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &CreateSchema<'_>,
) -> Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::String8 {
        value: schema.name.to_string(),
        dest: row.column(NAME_COLUMN),
    });
    // The bootstrap superuser owns a new schema.
    program.emit_int(crate::catalog::SUPERUSER_OID, row.column(OWNER_COLUMN));
    writer.insert(program, &row);
    program.emit_insn(Insn::Copy {
        src_reg: row.rowid,
        dst_reg: schema.id_reg,
        extra_amount: 0,
    });
    Ok(())
}

/// Emits the deletion of the row of the schema that the statement drops.
pub(crate) fn emit_drop_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &DropSchema<'_>,
) -> Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let oid_reg = program.alloc_register();
    program.emit_int(namespace_oid(schema.id), oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!(
            "{} has no row for schema {}",
            PgNamespace::NAME,
            schema.name
        ),
    );
    writer.delete(program, &row);
    Ok(())
}

/// Opens the stored table of `pg_namespace` for writing. A database has no
/// such table when the open functions of the frontend did not create it, as
/// in a read-only open of a database without it.
fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<PgNamespace>())?.ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_READ_ONLY_SQL_TRANSACTION,
            format!("the database has no {} table", PgNamespace::NAME),
            None,
        )
    })
}
