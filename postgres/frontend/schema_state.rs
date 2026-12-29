//! The PostgreSQL frontend's schema state: what the engine keeps for it as
//! the opaque dialect schema state of the main database. It holds the
//! relation catalog of [`crate::classes`] with the tables of the indexes
//! of [`crate::indexes`], the policies of [`crate::policies`] and the
//! owners of the sequences of [`crate::depends`], the column defaults of [`crate::attrdefs`], the
//! constraints of [`crate::constraints`], the roles of [`crate::roles`]
//! with their memberships of [`crate::auth_members`], the functions of
//! [`crate::function_catalog`] and the privileges on schemas of
//! [`crate::namespace::acl`], the user types of [`crate::user_types`], and
//! the typer of these rows.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::typing::Oid;
use turso_core::dialect::{BoundExpressions, SchemaStateRow};
use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    CatalogApply, Insn, LimboError, LoadQuery, LoadStep, ProgramBuilder, Row, SchemaLoad, Value,
    MAIN_DB_ID,
};
use turso_pg_catalog::{
    CatalogTable, PgAttrdef, PgAttribute, PgClass, PgConstraint, PgDepend, PgEnum, PgNamespace,
    PgType,
};

use crate::attrdefs::{self, ColumnDefaults};
use crate::attributes::{self, StoredColumns};
use crate::auth_members;
use crate::catalog_table::TOMBSTONE_TABLE_NAME;
use crate::classes::{self, ClassCatalog};
use crate::constraints::{self, ConstraintCatalog};
use crate::depends::{self, DependCatalog};
use crate::facts::POSTGRES_FACTS;
use crate::function_catalog::{self, FunctionCatalog};
use crate::indexes::{self, IndexKey};
use crate::namespace::{self, acl::NamespaceAcls};
use crate::policies;
use crate::roles::{self, RoleCatalog};
use crate::table_of_rows::RowsOfTables;
use crate::type_catalog::PgCatalog;
use crate::typer::PgTyper;
use crate::user_types::TypeCatalog;

#[derive(Debug, Clone)]
pub(crate) struct SchemaState {
    pub(crate) classes: Arc<ClassCatalog>,
    pub(crate) defaults: Arc<ColumnDefaults>,
    pub(crate) constraints: Arc<ConstraintCatalog>,
    pub(crate) roles: Arc<RoleCatalog>,
    pub(crate) functions: Arc<FunctionCatalog>,
    pub(crate) namespace_acls: Arc<NamespaceAcls>,
    pub(crate) types: Arc<TypeCatalog>,
    pub(crate) depends: Arc<DependCatalog>,
    /// The rows of the catalog that the tables of the users are made from.
    /// Only a load of the schema has them, from the read of the state
    /// tables until it stores the state that it read with SQL. None at any
    /// other time: a statement changes the rows in the file, and not this
    /// copy.
    pub(crate) table_rows: Option<Arc<RowsOfTables>>,
    /// The schemas that the typer knows, with their pg_namespace oids.
    namespaces: Arc<[(Oid, String)]>,
    /// Rebuilt on every change of the state, so it never reads old rows.
    typer: Arc<PgTyper>,
}

impl SchemaState {
    pub(crate) fn typer(&self) -> &PgTyper {
        &self.typer
    }

    /// The name of the schema `namespace`, None when the state has no such
    /// schema.
    pub(crate) fn namespace_name(&self, namespace: NamespaceId) -> Option<String> {
        let oid = Oid::try_from(namespace::namespace_oid(namespace)).ok()?;
        self.namespaces
            .iter()
            .find(|(other, _)| *other == oid)
            .map(|(_, name)| name.clone())
    }

    /// Rebuilds the typer from `namespaces` and the rows of this state.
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
        Box::new(SchemaStateLoad::default()),
    ]
}

/// Loads the frontend's schema state. It reads the tables of [`Table`] in
/// order. `reading` is the table being read now, None before the first one.
/// When a table ends, its rows go into their field. The result is stored only
/// after the last table,
/// because a statement must never see classes without their roles. The
/// classes and the schemas come after the roles, which their privileges
/// name.
#[derive(Default)]
struct SchemaStateLoad {
    reading: Option<TableRows>,
    classes: ClassCatalog,
    /// The key of each index, by oid, from `pg_index`.
    index_keys: HashMap<i64, IndexKey>,
    /// The stored rows of the columns of each relation, by oid, from
    /// `pg_attribute`.
    columns: BTreeMap<i64, StoredColumns>,
    defaults: ColumnDefaults,
    constraints: ConstraintCatalog,
    roles: RoleCatalog,
    functions: FunctionCatalog,
    namespace_acls: NamespaceAcls,
    depends: DependCatalog,
}

struct TableRows {
    table: Table,
    rows: Vec<Vec<Value>>,
}

/// The tables that the schema state is loaded from, in the order of the
/// load.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Table {
    Roles,
    Memberships,
    /// `pg_class`, for the relations.
    Classes,
    /// `pg_attribute`, for the numbers of the columns and the privileges
    /// on them.
    Columns,
    /// `pg_index`, for the table and the key of each index.
    Indexes,
    /// `pg_policy`, for the policies of each table.
    Policies,
    /// `pg_depend`, for the column that owns each sequence.
    Depends,
    /// `pg_attrdef`, for the oid of each column default.
    Defaults,
    /// `pg_constraint`, for the constraints of each table.
    Constraints,

    Functions,
    Namespaces,
    /// `pg_depend`, for the dependencies of the objects of users.
    Dependencies,
}

impl Table {
    const ALL: [Table; 12] = [
        Table::Roles,
        Table::Memberships,
        Table::Classes,
        Table::Columns,
        Table::Indexes,
        Table::Policies,
        Table::Depends,
        Table::Defaults,
        Table::Constraints,
        Table::Functions,
        Table::Namespaces,
        Table::Dependencies,
    ];

    /// The query that reads the table, None when the database does not
    /// have it.
    fn query(self, schema: &Schema) -> Option<String> {
        match self {
            Table::Classes => classes::schema_state_query(schema),
            Table::Columns => attributes::schema_state_query(schema),
            Table::Indexes => indexes::schema_state_query(schema),
            Table::Policies => policies::schema_state_query(schema),
            Table::Depends => depends::schema_state_query(schema),
            Table::Defaults => attrdefs::schema_state_query(schema),
            Table::Constraints => constraints::schema_state_query(schema),
            Table::Roles => roles::schema_state_query(schema),
            Table::Memberships => auth_members::schema_state_query(schema),
            Table::Functions => function_catalog::schema_state_query(schema),
            Table::Namespaces => namespace::acl::schema_state_query(schema),
            Table::Dependencies => depends::dependencies_query(schema),
        }
    }
}

impl LoadStep for SchemaStateLoad {
    fn next_query(&mut self, load: &mut SchemaLoad) -> turso_core::Result<Option<LoadQuery>> {
        let schema = load.schema();
        let read = self.reading.as_ref().map(|reading| reading.table);
        // No stored table of pg_class: this database has no schema state at all.
        if read.is_none() && Table::Classes.query(schema).is_none() {
            return Ok(None);
        }
        // A table that is missing has no rows. A database that the frontend
        // never opened writable has no stored catalog tables.
        for table in Table::ALL.into_iter().filter(|table| Some(*table) > read) {
            if let Some(sql) = table.query(schema) {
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
            Table::Classes => self.classes = ClassCatalog::from_rows(rows, &self.roles)?,
            Table::Columns => self.columns = self.classes.set_columns(rows, &self.roles)?,
            Table::Indexes => self.index_keys = self.classes.set_index_tables(rows)?,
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
            Table::Dependencies => self.depends = DependCatalog::from_rows(rows)?,
        }
        Ok(())
    }
}

impl SchemaStateLoad {
    fn store_schema_state(&mut self, load: &mut SchemaLoad) -> turso_core::Result<()> {
        // The read of the state tables before the tables made the types.
        let types = schema_state(load.schema())
            .expect("the state tables are read before this step")
            .types
            .clone();
        let mut state = SchemaState {
            classes: Arc::new(ClassCatalog::default()),
            defaults: Arc::new(ColumnDefaults::default()),
            constraints: Arc::new(std::mem::take(&mut self.constraints)),
            roles: Arc::new(std::mem::take(&mut self.roles)),
            functions: Arc::new(std::mem::take(&mut self.functions)),
            namespace_acls: Arc::new(std::mem::take(&mut self.namespace_acls)),
            types,
            depends: Arc::new(std::mem::take(&mut self.depends)),
            table_rows: None,
            namespaces: Arc::default(),
            typer: Arc::new(PgTyper::new(PgCatalog::default())),
        };
        // The classes are checked against the tables, so they load after them.
        state.classes = Arc::new(std::mem::take(&mut self.classes).complete(
            load.schema(),
            &self.index_keys,
            &self.columns,
        )?);
        state.types.check_row_types(&state.classes)?;
        let defaults = std::mem::take(&mut self.defaults);
        defaults.check(load.schema(), &state.classes)?;
        state.defaults = Arc::new(defaults);
        state.make_typer(load.schema().namespaces());
        // The load made the tables of the users from these rows. The check
        // makes each table a second time, from its text, so only a debug
        // build pays for it. The tests run it on each load.
        let table_rows = schema_state(load.schema()).and_then(|read| read.table_rows.clone());
        if let Some(table_rows) = table_rows.filter(|_| cfg!(debug_assertions)) {
            let dialect = crate::catalog::PostgresDialect;
            let schema = load.schema();
            table_rows.check_tables(
                schema,
                state.typer(),
                &|namespace| state.namespace_name(namespace),
                &|text, root_page| {
                    turso_core::dialect::Dialect::parse_table_sql(&dialect, schema, text, root_page)
                },
            )?;
        }
        load.schema_mut()?.dialect_schema = Some(Arc::new(state));
        Ok(())
    }
}

/// The tables that a load reads before it builds the tables of the users:
/// those that hold the schemas and the types, with the constraints of the
/// domains, and those whose rows describe the tables
/// ([`crate::table_of_rows::TABLES`]).
pub(crate) const RECOVERED_TABLES: &[&str] = &[
    PgNamespace::NAME,
    TOMBSTONE_TABLE_NAME,
    PgType::NAME,
    PgEnum::NAME,
    PgConstraint::NAME,
    PgClass::NAME,
    PgAttribute::NAME,
    PgAttrdef::NAME,
    PgDepend::NAME,
];

/// Applies rows of [`RECOVERED_TABLES`]: the rows that a logical log
/// transaction wrote or deleted, or all rows at the snapshot of a passive
/// checkpoint or of a schema load. Then rebuilds the typer. Only schemas and
/// types change, because stored table text names only those. The load reads
/// the rest again.
pub(crate) fn apply_recovered_rows(
    schema: &mut Schema,
    rows: &[SchemaStateRow],
) -> turso_core::Result<()> {
    // A schema without a state is new: `rows` has all rows of the tables.
    // With a state, `rows` has only the rows that a transaction changed.
    let has_all_rows = schema_state(schema).is_none();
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
                depends: Arc::default(),
                table_rows: None,
                namespaces: Arc::default(),
                typer: Arc::new(PgTyper::new(PgCatalog::default())),
            };
            state.make_typer(POSTGRES_FACTS.schema.default_namespaces.iter().copied());
            state
        }
    };
    let corrupt = |row: &SchemaStateRow| {
        LimboError::Corrupt(format!("the logical log has an invalid row: {row:?}"))
    };
    let mut namespaces = state.namespaces.to_vec();
    // A pg_namespace tombstone hides the built-in row of a schema. A stored row with the
    // same oid replaces the built-in row: the first GRANT or REVOKE on `public` writes
    // both. So the tombstones apply before the stored rows, as in
    // `Schema::load_namespace_names`, and the result does not depend on the order of the
    // tables in `rows`. A passive checkpoint gives the stored rows first.
    for row in rows.iter().filter(|row| row.table == TOMBSTONE_TABLE_NAME) {
        // No statement deletes a tombstone, and the rowid does not say which row comes back.
        let Some(values) = row.values.as_deref() else {
            return Err(corrupt(row));
        };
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
    for row in rows.iter().filter(|row| row.table == PgNamespace::NAME) {
        namespaces.retain(|(oid, _)| i64::from(*oid) != row.rowid);
        if let Some(values) = row.values.as_deref() {
            let name = values.get(namespace::NAME_COLUMN).and_then(Value::to_text);
            let oid = Oid::try_from(row.rowid).ok();
            let (Some(oid), Some(name)) = (oid, name) else {
                return Err(corrupt(row));
            };
            namespaces.push((oid, name.to_string()));
        }
    }
    state.types = Arc::new(state.types.with_changed_rows(rows)?);
    // The rows that describe the tables. A new schema gets all of them. For a
    // transaction of the logical log, the rows that it changed are applied
    // to the rows of the state. A state without these rows stays without
    // them: a statement changed the rows in the file after the load.
    state.table_rows = match (&state.table_rows, has_all_rows) {
        (_, true) => Some(Arc::new(RowsOfTables::default().with_changed_rows(rows)?)),
        (Some(table_rows), false) => Some(Arc::new(table_rows.with_changed_rows(rows)?)),
        (None, false) => None,
    };
    state.namespaces = namespaces.into();
    state.make_typer_of_namespaces();
    schema.dialect_schema = Some(Arc::new(state));
    Ok(())
}

/// Changes the frontend's schema state in `schema` with `change`, so that
/// matches the rows that the running statement wrote, and rebuilds its
/// typer. Does nothing when the state is not loaded.
pub(crate) fn change_schema_state(
    schema: &mut Schema,
    change: impl FnOnce(&mut SchemaState) -> turso_core::Result<()>,
) -> turso_core::Result<()> {
    change_schema_state_and_namespaces(schema, None, change)
}

/// [change_schema_state] for CREATE SCHEMA and DROP SCHEMA. Core changes the
/// schemas only after these instructions run, so this adds or removes `namespace` itself.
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

/// [emit_catalog_apply] for a change of the functions. Then binds the stored
/// expressions again, because a bound DEFAULT or CHECK has the function body inlined.
// FIXME(pg-catalog): PostgreSQL stores the function oid and inlines the body at
// plan time. A bound form that keeps the call would replace the second bind.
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
