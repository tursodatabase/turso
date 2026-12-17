//! The PostgreSQL frontend's schema state: what the engine keeps for it as
//! the opaque dialect schema state of the main database. It holds the
//! relation catalog of [`crate::classes`] with the policies of
//! [`crate::policies`] and the owners of the sequences of
//! [`crate::depends`], the column defaults of [`crate::attrdefs`], the
//! constraints of [`crate::constraints`], the roles of [`crate::roles`]
//! with their memberships of [`crate::auth_members`], the functions of
//! [`crate::function_catalog`] and the privileges on schemas of
//! [`crate::namespace::acl`] and the types of users of
//! [`crate::user_types`], each loaded from its own table, and the typer of
//! these rows.

use std::sync::Arc;

use crate::typing::Oid;
use turso_core::dialect::{BoundExpressions, SchemaStateRow};
use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    CatalogApply, Dialect, Insn, LimboError, LoadQuery, LoadStep, ProgramBuilder, Row, SchemaLoad,
    Value, MAIN_DB_ID,
};
use turso_pg_catalog::{CatalogTable, PgEnum, PgNamespace, PgType};

use crate::attrdefs::{self, ColumnDefaults};
use crate::auth_members;
use crate::catalog::PostgresDialect;
use crate::catalog_table::TOMBSTONE_TABLE_NAME;
use crate::classes::{self, ClassCatalog};
use crate::constraints::{self, ConstraintCatalog};
use crate::depends;
use crate::function_catalog::{self, FunctionCatalog};
use crate::indexes;
use crate::namespace::{self, acl::NamespaceAcls};
use crate::policies;
use crate::roles::{self, RoleCatalog};
use crate::type_catalog::PgCatalog;
use crate::typer::PgTyper;
use crate::user_types::{self, TypeCatalog};

#[derive(Debug, Clone)]
pub(crate) struct SchemaState {
    pub(crate) classes: Arc<ClassCatalog>,
    pub(crate) defaults: Arc<ColumnDefaults>,
    pub(crate) constraints: Arc<ConstraintCatalog>,
    pub(crate) roles: Arc<RoleCatalog>,
    pub(crate) functions: Arc<FunctionCatalog>,
    pub(crate) namespace_acls: Arc<NamespaceAcls>,
    pub(crate) types: Arc<TypeCatalog>,
    /// The schemas that the typer has, with their pg_namespace oids.
    namespaces: Arc<[(Oid, String)]>,
    /// The typer of the schemas of the schema and of the rows above. Every
    /// change of the state makes it again, so it never reads old rows.
    typer: Arc<PgTyper>,
}

impl SchemaState {
    /// The typer of the statements that the schema of this state compiles.
    pub(crate) fn typer(&self) -> &PgTyper {
        &self.typer
    }

    /// Makes the typer again from the schemas `namespaces` and the rows of
    /// this state.
    fn make_typer<'a>(&mut self, namespaces: impl Iterator<Item = (NamespaceId, &'a str)>) {
        self.namespaces = namespaces
            .map(|(id, name)| {
                let oid = Oid::try_from(namespace::namespace_oid(id))
                    .expect("the oid of a schema is an oid");
                (oid, name.to_string())
            })
            .collect();
        self.make_typer_of_namespaces();
    }

    /// Makes the typer again from the schemas and the rows of this state.
    fn make_typer_of_namespaces(&mut self) {
        self.typer = Arc::new(PgTyper::new(PgCatalog::new(
            self.namespaces.clone(),
            self.functions.clone(),
            self.types.clone(),
            self.classes.clone(),
            self.roles.clone(),
            self.namespace_acls.clone(),
        )));
    }
}

/// The frontend's schema state, or None when it is not loaded, as in a
/// read-only open of an empty database.
pub(crate) fn schema_state(schema: &Schema) -> Option<&SchemaState> {
    schema.dialect_schema.as_ref()?.downcast_ref()
}

/// The steps that load what the frontend stores: the schemas, then the
/// frontend's schema state.
pub(crate) fn load_steps() -> Vec<Box<dyn LoadStep>> {
    vec![
        Box::new(namespace::NamespaceRows::default()),
        Box::new(SchemaStateRows::default()),
    ]
}

/// Loads the frontend's schema state. It reads the tables of [`Table`] in
/// order. `reading` is the table being read now, None before the first one.
/// When a table ends, its rows go into `classes`, `defaults`, `roles`, `functions`,
/// `namespace_acls`, `type_rows` or `enum_rows`. The step stores the result only after the last table,
/// because a statement must never see classes without their roles. The
/// schemas come after the roles, which their privileges name.
#[derive(Default)]
struct SchemaStateRows {
    reading: Option<TableRows>,
    classes: ClassCatalog,
    defaults: ColumnDefaults,
    constraints: ConstraintCatalog,
    roles: RoleCatalog,
    functions: FunctionCatalog,
    namespace_acls: NamespaceAcls,
    /// The rows of pg_type and pg_enum, which make the types once both are
    /// read.
    type_rows: Vec<Vec<Value>>,
    enum_rows: Vec<Vec<Value>>,
    domain_constraint_rows: Vec<Vec<Value>>,
}

struct TableRows {
    table: Table,
    rows: Vec<Vec<Value>>,
}

/// The tables that the schema state is loaded from, in the order of the
/// load.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Table {
    Classes,
    /// `pg_index`, for the table of each index.
    Indexes,
    /// `pg_policy`, for the policies of each table.
    Policies,
    /// `pg_depend`, for the column that owns each sequence.
    Depends,
    /// `pg_attrdef`, for the oid of each column default.
    Defaults,
    /// `pg_constraint`, for the constraints of each table.
    Constraints,
    Roles,
    Memberships,
    Functions,
    Namespaces,
    Types,
    Enums,
    /// The constraints of domains, which come after their domains.
    DomainConstraints,
}

impl Table {
    const ALL: [Table; 13] = [
        Table::Classes,
        Table::Indexes,
        Table::Policies,
        Table::Depends,
        Table::Defaults,
        Table::Constraints,
        Table::Roles,
        Table::Memberships,
        Table::Functions,
        Table::Namespaces,
        Table::Types,
        Table::Enums,
        Table::DomainConstraints,
    ];

    /// The query that reads the table, None when the database does not
    /// have it.
    fn query(self, schema: &Schema) -> turso_core::Result<Option<String>> {
        Ok(match self {
            Table::Classes => classes::schema_state_query(schema)?,
            Table::Indexes => indexes::schema_state_query(schema),
            Table::Policies => policies::schema_state_query(schema),
            Table::Depends => depends::schema_state_query(schema),
            Table::Defaults => attrdefs::schema_state_query(schema),
            Table::Constraints => constraints::schema_state_query(schema),
            Table::Roles => roles::schema_state_query(schema),
            Table::Memberships => auth_members::schema_state_query(schema),
            Table::Functions => function_catalog::schema_state_query(schema),
            Table::Namespaces => namespace::acl::schema_state_query(schema),
            Table::Types => user_types::schema_state_types_query(schema),
            Table::Enums => user_types::schema_state_enums_query(schema),
            Table::DomainConstraints => user_types::schema_state_domain_constraints_query(schema),
        })
    }
}

impl LoadStep for SchemaStateRows {
    fn next_query(&mut self, load: &mut SchemaLoad) -> turso_core::Result<Option<LoadQuery>> {
        let schema = load.schema();
        let read = self.reading.as_ref().map(|reading| reading.table);
        // No classes table: this database has no schema state at all.
        if read.is_none() && Table::Classes.query(schema)?.is_none() {
            return Ok(None);
        }
        // A table that is missing has no rows. A database that the frontend
        // never opened writable has no stored catalog tables.
        for table in Table::ALL.into_iter().filter(|table| Some(*table) > read) {
            if let Some(sql) = table.query(schema)? {
                self.reading = Some(TableRows {
                    table,
                    rows: Vec::new(),
                });
                return Ok(Some(LoadQuery::engine_metadata_read(sql)));
            }
        }
        self.store_schema_state(load)?;
        Ok(None)
    }

    fn row(&mut self, _load: &mut SchemaLoad, row: &Row) -> turso_core::Result<()> {
        let reading = self.reading.as_mut().expect("a row belongs to a statement");
        reading.rows.push(row.get_values().cloned().collect());
        Ok(())
    }

    fn end_of_rows(&mut self, _load: &mut SchemaLoad) -> turso_core::Result<()> {
        let TableRows { table, rows } = self.reading.as_ref().expect("rows belong to a statement");
        match table {
            Table::Classes => self.classes = ClassCatalog::from_rows(rows)?,
            Table::Indexes => self.classes.set_index_tables(rows)?,
            Table::Policies => self.classes.set_policies(rows)?,
            Table::Depends => self.classes.set_sequence_owners(rows)?,
            Table::Defaults => self.defaults = ColumnDefaults::from_rows(rows)?,
            Table::Constraints => self.constraints = ConstraintCatalog::from_rows(rows)?,
            Table::Roles => self.roles = RoleCatalog::new(rows, &[])?,
            Table::Memberships => self.roles.set_memberships(rows)?,
            Table::Functions => self.functions = FunctionCatalog::new(rows)?,
            Table::Namespaces => {
                self.namespace_acls = NamespaceAcls::new(rows, &self.roles)?;
            }
            Table::Types => self.type_rows = rows.clone(),
            Table::Enums => self.enum_rows = rows.clone(),
            Table::DomainConstraints => self.domain_constraint_rows = rows.clone(),
        }
        Ok(())
    }
}

impl SchemaStateRows {
    fn store_schema_state(&mut self, load: &mut SchemaLoad) -> turso_core::Result<()> {
        let mut state = SchemaState {
            classes: Arc::new(ClassCatalog::default()),
            defaults: Arc::new(ColumnDefaults::default()),
            constraints: Arc::new(std::mem::take(&mut self.constraints)),
            roles: Arc::new(std::mem::take(&mut self.roles)),
            functions: Arc::new(std::mem::take(&mut self.functions)),
            namespace_acls: Arc::new(std::mem::take(&mut self.namespace_acls)),
            types: Arc::new(TypeCatalog::new(
                &self.type_rows,
                &self.enum_rows,
                &self.domain_constraint_rows,
            )?),
            namespaces: Arc::default(),
            typer: Arc::new(PgTyper::new(PgCatalog::default())),
        };
        // The step of the schemas ran before this one.
        state.make_typer(load.schema().namespaces());
        // The tables of users waited for the typer, which reads the types of
        // their columns (StoredTable::Wait). A column type does not need the
        // classes. The classes are checked against the tables, so they come
        // after the tables, and the typer is made again with them.
        load.schema_mut()?.dialect_schema = Some(Arc::new(state.clone()));
        load.load_pending_tables()?;
        state.classes = Arc::new(std::mem::take(&mut self.classes).complete(load.schema())?);
        state.types.check_row_types(&state.classes)?;
        let defaults = std::mem::take(&mut self.defaults);
        defaults.check(load.schema(), &state.classes)?;
        state.defaults = Arc::new(defaults);
        state.make_typer(load.schema().namespaces());
        load.schema_mut()?.dialect_schema = Some(Arc::new(state));
        Ok(())
    }
}

/// The tables whose rows give the schemas and the types of the state, which
/// the text of a stored table names
/// ([`turso_core::Dialect::schema_state_tables`]).
pub(crate) const RECOVERED_TABLES: &[&str] = &[
    PgNamespace::NAME,
    TOMBSTONE_TABLE_NAME,
    PgType::NAME,
    PgEnum::NAME,
    user_types::DOMAIN_CONSTRAINTS_TABLE,
];

/// Changes the schemas and the types of the state of `schema` for `rows`,
/// the rows of [`RECOVERED_TABLES`] that a transaction of the logical log
/// wrote or deleted, and makes the typer again
/// ([`turso_core::Dialect::apply_schema_state_rows`]). A database whose tables
/// of the frontend are only in the log has no state yet, and starts from
/// an empty one. The classes, the roles, the functions and the privileges
/// stay as they are: the text of a stored table names only types and
/// schemas, and the load steps read every table again after the recovery.
pub(crate) fn apply_recovered_rows(
    schema: &mut Schema,
    rows: &[SchemaStateRow],
) -> turso_core::Result<()> {
    let mut state = match schema_state(schema) {
        Some(state) => state.clone(),
        None => {
            let mut state = SchemaState {
                classes: Arc::default(),
                defaults: Arc::default(),
                constraints: Arc::default(),
                roles: Arc::default(),
                functions: Arc::default(),
                namespace_acls: Arc::default(),
                types: Arc::default(),
                namespaces: Arc::default(),
                typer: Arc::new(PgTyper::new(PgCatalog::default())),
            };
            state.make_typer(PostgresDialect.default_namespaces().iter().copied());
            state
        }
    };
    let corrupt = |row: &SchemaStateRow| {
        LimboError::Corrupt(format!("the logical log has an invalid row: {row:?}"))
    };
    let mut namespaces = state.namespaces.to_vec();
    for row in rows {
        match (row.table, row.values.as_deref()) {
            (PgNamespace::NAME, values) => {
                namespaces.retain(|(oid, _)| i64::from(*oid) != row.rowid);
                if let Some(values) = values {
                    let name = values.get(namespace::NAME_COLUMN).and_then(Value::to_text);
                    let oid = Oid::try_from(row.rowid).ok();
                    let (Some(oid), Some(name)) = (oid, name) else {
                        return Err(corrupt(row));
                    };
                    namespaces.push((oid, name.to_string()));
                }
            }
            // A tombstone of pg_namespace is a built-in schema that a
            // statement dropped.
            (TOMBSTONE_TABLE_NAME, Some(values)) => {
                let (Some(catalog), Some(oid)) = (
                    values.first().and_then(Value::as_int),
                    values.get(1).and_then(Value::as_int),
                ) else {
                    return Err(corrupt(row));
                };
                if catalog == i64::from(PgNamespace::OID) {
                    namespaces.retain(|(other, _)| i64::from(*other) != oid);
                }
            }
            // No statement deletes a tombstone, and the row id does not
            // say which row of which catalog comes back.
            (TOMBSTONE_TABLE_NAME, None) => return Err(corrupt(row)),
            _ => {}
        }
    }
    state.types = Arc::new(state.types.with_changed_rows(rows)?);
    state.namespaces = namespaces.into();
    state.make_typer_of_namespaces();
    schema.dialect_schema = Some(Arc::new(state));
    Ok(())
}

/// Changes the frontend's schema state in `schema` with `change`, so that
/// it follows the stored rows the running statement wrote, and makes its
/// typer again. Does nothing when the state is not loaded.
pub(crate) fn change_schema_state(
    schema: &mut Schema,
    change: impl FnOnce(&mut SchemaState) -> turso_core::Result<()>,
) -> turso_core::Result<()> {
    change_schema_state_and_namespaces(schema, None, change)
}

/// [change_schema_state] for a statement that creates or drops a schema.
/// Core changes the schemas of `schema` after the frontend's instructions
/// run, so the typer gets the schemas as they will be: the schemas of
/// `schema` with `namespace` added (`Some(name)`) or removed (`None`).
pub(crate) fn change_schema_state_and_namespaces(
    schema: &mut Schema,
    namespace: Option<(NamespaceId, Option<&str>)>,
    change: impl FnOnce(&mut SchemaState) -> turso_core::Result<()>,
) -> turso_core::Result<()> {
    let Some(state) = schema.dialect_schema.take() else {
        return Ok(());
    };
    let mut state: Arc<SchemaState> = state.downcast().map_err(|_| {
        LimboError::InternalError("the dialect schema state is not the frontend's".into())
    })?;
    let result = change(Arc::make_mut(&mut state));
    let state_mut = Arc::make_mut(&mut state);
    match namespace {
        None => state_mut.make_typer(schema.namespaces()),
        Some((id, Some(name))) => state_mut.make_typer(
            schema
                .namespaces()
                .filter(|(other, _)| *other != id)
                .chain(std::iter::once((id, name))),
        ),
        Some((id, None)) => {
            state_mut.make_typer(schema.namespaces().filter(|(other, _)| *other != id))
        }
    }
    schema.dialect_schema = Some(state);
    result
}

/// Emits the instruction that makes the change `apply` to the in-memory
/// schema state of the main database, with the values of `value_regs`.
pub(crate) fn emit_catalog_apply(
    program: &mut ProgramBuilder,
    apply: impl CatalogApply + 'static,
    value_regs: Vec<usize>,
) {
    program.emit_insn(Insn::CatalogApply {
        db: MAIN_DB_ID,
        apply: Arc::new(apply),
        value_regs,
        bound_expressions: BoundExpressions::Keep,
    });
}

/// [emit_catalog_apply] for a change of the functions. The bound form of a
/// DEFAULT or a CHECK constraint that calls a function has the body of the
/// function in place of the call, so the instruction binds the stored
/// expressions of the tables again after the change.
// FIXME(pg-catalog): PostgreSQL stores the oid of the function in the
// expression tree (pg_attrdef.adbin, pg_constraint.conbin) and reads the
// body from pg_proc when it plans a statement that computes the expression
// (inline_function in clauses.c). The schema here keeps one bound form for
// all statements. A bound form that keeps the call, with the body put in
// place when a statement uses it, replaces the second bind.
pub(crate) fn emit_function_catalog_apply(
    program: &mut ProgramBuilder,
    apply: impl CatalogApply + 'static,
    value_regs: Vec<usize>,
) {
    program.emit_insn(Insn::CatalogApply {
        db: MAIN_DB_ID,
        apply: Arc::new(apply),
        value_regs,
        bound_expressions: BoundExpressions::BindAgain,
    });
}
