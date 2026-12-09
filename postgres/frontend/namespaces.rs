//! The schemas of a database, which core calls namespaces.
//!
//! The frontend keeps them in a table of its own in the root namespace,
//! `__turso_internal_namespaces`. A row has the id of the namespace, which
//! is the rowid, and its name. `CREATE SCHEMA` inserts a row, `DROP SCHEMA`
//! deletes it, and a step of the schema loader gives the rows to the schema
//! of core, which names the namespaces from them.
//!
//! The open functions of the frontend create the table with a row for
//! `public`, which has the id 1. A new schema takes the id after the largest
//! one that a namespace or a stored object has.

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    CmdContext, CreateSchema, DropSchema, Insn, LoadQuery, LoadStep, ProgramBuilder, Result, Row,
    SchemaLoad,
};
use turso_pg_parser::sqlstate::SQLSTATE_READ_ONLY_SQL_TRANSACTION;

use crate::catalog::PostgresDialect;
use crate::catalog_writer::CatalogWriter;
use crate::error::sqlstate_error;
use crate::schema_init::TableInit;

const NAMESPACES_TABLE_NAME: &str = "__turso_internal_namespaces";

/// The namespace of the schema `public` of a database that still has the
/// one that it was created with.
pub(crate) const PUBLIC_NAMESPACE: NamespaceId = NamespaceId::new(1);

const NAME_COLUMN: usize = 1;

pub(crate) const TABLE_INIT: TableInit = TableInit {
    table: NAMESPACES_TABLE_NAME,
    statements: &[
        "CREATE TABLE __turso_internal_namespaces (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
        "INSERT INTO __turso_internal_namespaces (id, name) VALUES (1, 'public')",
    ],
};

/// The query that reads the `(id, name)` of each schema. None while the
/// database has no namespaces table, which is until the open functions of
/// the frontend create it.
fn namespace_rows_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, NAMESPACES_TABLE_NAME)
        .then(|| format!("SELECT id, name FROM {NAMESPACES_TABLE_NAME}"))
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
        // Without the table, the database has the default namespaces of
        // the dialect.
        load.schema_mut()?
            .load_namespace_names(&PostgresDialect::default(), None)?;
        Ok(None)
    }

    fn row(&mut self, _load: &mut SchemaLoad, row: &Row) -> Result<()> {
        self.rows
            .push((row.get::<i64>(0)?, row.get::<&str>(1)?.to_string()));
        Ok(())
    }

    fn end_of_rows(&mut self, load: &mut SchemaLoad) -> Result<()> {
        load.schema_mut()?
            .load_namespace_names(&PostgresDialect::default(), Some(&self.rows))
    }
}

/// Emits the insert of the row of a new schema, and puts its id into the
/// register that core reads the id of the namespace from.
pub(crate) fn emit_create_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &CreateSchema<'_>,
) -> Result<()> {
    let writer = open_writer(program, ctx.schema)?;
    let row = writer.alloc_row(program);
    // The id is chosen when the statement is prepared, from the schema in
    // memory, so that the id of a namespace whose objects are still stored
    // is not given again.
    let id = ctx.schema.next_namespace_id();
    program.emit_int(i64::from(id.as_u32()), row.rowid);
    program.emit_insn(Insn::String8 {
        value: schema.name.to_string(),
        dest: row.column(NAME_COLUMN),
    });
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
    let id_reg = program.alloc_register();
    program.emit_int(i64::from(schema.id.as_u32()), id_reg);
    let row = writer.seek_row(
        program,
        id_reg,
        format!(
            "{NAMESPACES_TABLE_NAME} has no row for schema {}",
            schema.name
        ),
    );
    writer.delete(program, &row);
    Ok(())
}

/// Opens the namespaces table for writing. A database has no such table
/// when the open functions of the frontend did not create it, as in a
/// read-only open of a database without it.
fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open_table(program, schema, NAMESPACES_TABLE_NAME, 0)?.ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_READ_ONLY_SQL_TRANSACTION,
            "the database has no namespaces table",
            None,
        )
    })
}
