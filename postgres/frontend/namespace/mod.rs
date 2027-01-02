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
//! Except `pg_catalog`, they are the default namespaces of the dialect, so a
//! new database has them and stores no row for them. The views of
//! `information_schema` are in its namespace, and a superuser can create
//! tables there. `DROP SCHEMA public` writes a tombstone for
//! its built-in row, and the schema loader then gives core no namespace
//! for it. A later `CREATE SCHEMA public` makes a stored row with a new
//! oid, as in PostgreSQL.
//!
//! `pg_catalog` is the root namespace of core, which has the id 0, and its
//! oid is 11. It is the one namespace whose id is not its oid.

pub(crate) mod acl;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    CatalogApply, CmdContext, CreateSchema, DropSchema, Insn, LimboError, LoadQuery, LoadStep,
    Numeric, ProgramBuilder, Result, Row, SchemaLoad, Value,
};
use turso_pg_catalog::{CatalogTable, PgInitPrivs, PgNamespace};

use crate::catalog::PostgresDialect;
use crate::catalog_table::{catalog, TOMBSTONE_TABLE_NAME};
use crate::catalog_writer::CatalogWriter;
use crate::schema_state::{change_schema_state_and_namespaces, emit_catalog_apply};

use acl::{emit_forget, replaces_builtin_row};

/// The oid that initdb gives the schema `public`.
pub(crate) const PUBLIC_NAMESPACE_OID: i64 = turso_pg_catalog::PG_PUBLIC_NAMESPACE as i64;

/// The namespace of the schema `public`.
pub(crate) const PUBLIC_NAMESPACE: NamespaceId = NamespaceId::new(PUBLIC_NAMESPACE_OID as u32);

/// The built-in rows of `pg_namespace` without `pg_catalog`, which is the
/// root namespace.
pub(crate) static DEFAULT_NAMESPACES: [(NamespaceId, &str); 3] = {
    let [pg_catalog, others @ ..] = &turso_pg_catalog::PG_NAMESPACE;
    assert!(pg_catalog.oid == turso_pg_catalog::PG_CATALOG_NAMESPACE);
    let [a, b, c] = others;
    [
        (NamespaceId::new(a.oid), a.nspname),
        (NamespaceId::new(b.oid), b.nspname),
        (NamespaceId::new(c.oid), c.nspname),
    ]
};

pub(crate) const NAME_COLUMN: usize = 1;
const OWNER_COLUMN: usize = 2;

/// The oid of the schema of `namespace`.
pub(crate) fn namespace_oid(namespace: NamespaceId) -> i64 {
    if namespace.is_root() {
        return i64::from(turso_pg_catalog::PG_CATALOG_NAMESPACE);
    }
    i64::from(namespace.as_u32())
}

/// The namespace of schema `oid`. The inverse of [namespace_oid].
pub(crate) fn namespace_of_oid(oid: u32) -> NamespaceId {
    if oid == turso_pg_catalog::PG_CATALOG_NAMESPACE {
        return NamespaceId::ROOT;
    }
    NamespaceId::new(oid)
}

/// The query that reads the `(id, name)` of each schema that a statement
/// created from the stored table of `pg_namespace`, and then the oid of
/// each built-in schema that a statement dropped, with NULL as its name.
/// None while the database has no stored table, which is until the open
/// functions of the frontend create it. The query is a statement of the
/// engine, so it reads the stored table and not the built-in rows, which are
/// [`DEFAULT_NAMESPACES`] and the root namespace.
fn namespace_rows_query(schema: &Schema) -> Option<String> {
    if !schema.has_table(NamespaceId::ROOT, PgNamespace::NAME) {
        return None;
    }
    let mut query = format!("SELECT oid, nspname FROM {}", PgNamespace::NAME);
    if schema.has_table(NamespaceId::ROOT, TOMBSTONE_TABLE_NAME) {
        let tombstones = catalog::<PgNamespace>().select_tombstones_sql();
        query.push_str(&format!(" UNION ALL SELECT key1, NULL FROM ({tombstones})"));
    }
    Some(query)
}

/// The step that gives the schemas of the database to the schema of core:
/// it reads the rows of [`namespace_rows_query`], and core names the
/// namespaces from them. It runs before the step that loads the class
/// catalog, which names the schema of each relation.
#[derive(Default)]
pub(crate) struct NamespaceRows {
    queried: bool,
    rows: Vec<(i64, String)>,
    /// The built-in schemas that a statement dropped.
    dropped: Vec<NamespaceId>,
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
            .load_namespace_names(&PostgresDialect, &[], &[])?;
        Ok(None)
    }

    fn row(&mut self, _load: &mut SchemaLoad, row: &Row) -> Result<()> {
        let oid = row.get::<i64>(0)?;
        match row.get::<&Value>(1)?.to_text() {
            Some(name) => self.rows.push((oid, name.to_string())),
            None => {
                let id = u32::try_from(oid).map_err(|_| {
                    LimboError::Corrupt(format!(
                        "a tombstone of {} has the oid {oid}",
                        PgNamespace::NAME
                    ))
                })?;
                self.dropped.push(NamespaceId::new(id));
            }
        }
        Ok(())
    }

    fn end_of_rows(&mut self, load: &mut SchemaLoad) -> Result<()> {
        load.schema_mut()?
            .load_namespace_names(&PostgresDialect, &self.dropped, &self.rows)
    }
}

/// Emits the insert of the row of a new schema, and puts its oid into the
/// register that core reads the id of the namespace from.
pub(crate) fn emit_create_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &CreateSchema<'_>,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgNamespace>())?;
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
    emit_catalog_apply(
        program,
        NamespaceCreated {
            name: schema.name.to_string(),
        },
        vec![row.rowid],
    );
    Ok(())
}

/// A schema that CREATE SCHEMA inserted. The instruction's value is its oid. The typer must
/// find the new schema by name.
#[derive(Debug)]
struct NamespaceCreated {
    name: String,
}

impl CatalogApply for NamespaceCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        let [Value::Numeric(Numeric::Integer(oid))] = values else {
            return Err(LimboError::InternalError(format!(
                "CREATE SCHEMA read back {values:?} where the oid of the schema was written"
            )));
        };
        let id = NamespaceId::new(u32::try_from(*oid).map_err(|_| {
            LimboError::InternalError(format!("the oid {oid} of a new schema is not an oid"))
        })?);
        change_schema_state_and_namespaces(schema, Some((id, Some(&self.name))), |_| Ok(()))
    }
}

/// Emits the deletion of the row of the schema that the statement drops.
/// A schema that a statement created has a stored row. A built-in schema
/// has none, so its built-in row gets a tombstone, and so does the row of
/// its initial privileges. A built-in schema that a GRANT gave a stored
/// row has the tombstone already, and loses the stored row.
pub(crate) fn emit_drop_schema(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    schema: &DropSchema<'_>,
) -> Result<()> {
    let oid = namespace_oid(schema.id);
    let is_builtin = u32::try_from(oid).is_ok_and(|oid| PgNamespace::by_oid(oid).is_some());
    if !is_builtin || replaces_builtin_row(ctx.schema, schema.id) {
        emit_delete_row(program, ctx, oid, schema.name)?;
    } else {
        catalog::<PgNamespace>().emit_tombstone(program, ctx.schema, &[oid])?;
    }
    if is_builtin {
        // PostgreSQL deletes the initial privileges of an object with the
        // object. `public` is the one built-in schema that a statement
        // drops, and `initdb` granted privileges on it.
        catalog::<PgInitPrivs>().emit_tombstone(
            program,
            ctx.schema,
            &[oid, i64::from(PgNamespace::OID), 0],
        )?;
    }
    emit_forget(program, schema.id);
    Ok(())
}

/// Emits the deletion of the stored row of schema `name`, whose oid is
/// `oid`.
fn emit_delete_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    oid: i64,
    name: &str,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgNamespace>())?;
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    let row = writer.seek_row(
        program,
        oid_reg,
        format!("{} has no row for schema {name}", PgNamespace::NAME),
    );
    writer.delete(program, &row);
    Ok(())
}
