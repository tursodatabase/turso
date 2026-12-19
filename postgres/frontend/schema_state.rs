//! The PostgreSQL frontend's schema state: what the engine keeps for it as
//! the opaque dialect schema state of the main database. It holds the
//! relation catalog of [`crate::classes`] with the tables of the indexes
//! of [`crate::indexes`], the policies of [`crate::policies`], the triggers
//! of [`crate::triggers`] and the owners of the sequences of
//! [`crate::depends`], the column defaults of [`crate::attrdefs`], the
//! constraints of [`crate::constraints`], the roles of [`crate::roles`]
//! with their memberships of [`crate::auth_members`], the functions of
//! [`crate::function_catalog`] and the privileges on schemas of
//! [`crate::namespace::acl`], each loaded from its own table.

use std::collections::HashMap;
use std::sync::Arc;

use turso_core::schema::Schema;
use turso_core::{
    CatalogApply, Insn, LimboError, LoadQuery, LoadStep, ProgramBuilder, Row, SchemaLoad, Value,
    MAIN_DB_ID,
};

use crate::attrdefs::{self, ColumnDefaults};
use crate::auth_members;
use crate::classes::{self, ClassCatalog};
use crate::constraints::{self, ConstraintCatalog};
use crate::depends;
use crate::function_catalog::{self, FunctionCatalog};
use crate::indexes::{self, IndexKey};
use crate::namespace::{self, acl::NamespaceAcls};
use crate::policies;
use crate::roles::{self, RoleCatalog};
use crate::triggers;
use crate::type_catalog::{self, TypeCatalog};

#[derive(Debug, Clone, Default)]
pub(crate) struct SchemaState {
    pub(crate) classes: Arc<ClassCatalog>,
    pub(crate) defaults: Arc<ColumnDefaults>,
    pub(crate) constraints: Arc<ConstraintCatalog>,
    pub(crate) roles: Arc<RoleCatalog>,
    pub(crate) types: Arc<TypeCatalog>,
    pub(crate) functions: Arc<FunctionCatalog>,
    pub(crate) namespace_acls: Arc<NamespaceAcls>,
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
/// When a table ends, its rows go into `classes`, `defaults`, `roles`,
/// `functions` or `namespace_acls`. The step stores the result only after the last table,
/// because a statement must never see classes without their roles. The
/// classes and the schemas come after the roles, which their privileges
/// name.
#[derive(Default)]
struct SchemaStateRows {
    reading: Option<TableRows>,
    classes: ClassCatalog,
    /// The key of each index, by oid, from `pg_index`.
    index_keys: HashMap<i64, IndexKey>,
    defaults: ColumnDefaults,
    constraints: ConstraintCatalog,
    roles: RoleCatalog,
    types: TypeCatalog,
    functions: FunctionCatalog,
    namespace_acls: NamespaceAcls,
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
    /// The private table of the privileges on columns.
    ColumnAcls,
    /// `pg_index`, for the table and the key of each index.
    Indexes,
    /// `pg_policy`, for the policies of each table.
    Policies,
    /// `pg_trigger`, for the triggers of each table.
    Triggers,
    /// `pg_depend`, for the column that owns each sequence.
    Depends,
    /// `pg_attrdef`, for the oid of each column default.
    Defaults,
    /// `pg_constraint`, for the constraints of each table.
    Constraints,
    Types,
    Functions,
    Namespaces,
}

impl Table {
    const ALL: [Table; 13] = [
        Table::Roles,
        Table::Memberships,
        Table::Classes,
        Table::ColumnAcls,
        Table::Indexes,
        Table::Policies,
        Table::Triggers,
        Table::Depends,
        Table::Defaults,
        Table::Constraints,
        Table::Types,
        Table::Functions,
        Table::Namespaces,
    ];

    /// The query that reads the table, None when the database does not
    /// have it.
    fn query(self, schema: &Schema) -> Option<String> {
        match self {
            Table::Classes => classes::schema_state_query(schema),
            Table::ColumnAcls => classes::column_acls_query(schema),
            Table::Indexes => indexes::schema_state_query(schema),
            Table::Policies => policies::schema_state_query(schema),
            Table::Triggers => triggers::schema_state_query(schema),
            Table::Depends => depends::schema_state_query(schema),
            Table::Defaults => attrdefs::schema_state_query(schema),
            Table::Constraints => constraints::schema_state_query(schema),
            Table::Roles => roles::schema_state_query(schema),
            Table::Memberships => auth_members::schema_state_query(schema),
            Table::Types => type_catalog::schema_state_query(schema),
            Table::Functions => function_catalog::schema_state_query(schema),
            Table::Namespaces => namespace::acl::schema_state_query(schema),
        }
    }
}

impl LoadStep for SchemaStateRows {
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
            Table::ColumnAcls => self.classes.set_column_acls(rows)?,
            Table::Indexes => self.index_keys = self.classes.set_index_tables(rows)?,
            Table::Policies => self.classes.set_policies(rows)?,
            Table::Triggers => self.classes.set_triggers(rows)?,
            Table::Depends => self.classes.set_sequence_owners(rows)?,
            Table::Defaults => self.defaults = ColumnDefaults::from_rows(rows)?,
            Table::Constraints => self.constraints = ConstraintCatalog::from_rows(rows)?,
            Table::Roles => self.roles = RoleCatalog::new(rows, &[])?,
            Table::Memberships => self.roles.set_memberships(rows)?,
            Table::Types => self.types = TypeCatalog::new(rows)?,
            Table::Functions => self.functions = FunctionCatalog::new(rows)?,
            Table::Namespaces => {
                self.namespace_acls = NamespaceAcls::new(rows, &self.roles)?;
            }
        }
        Ok(())
    }
}

impl SchemaStateRows {
    fn store_schema_state(&mut self, load: &mut SchemaLoad) -> turso_core::Result<()> {
        let classes =
            std::mem::take(&mut self.classes).complete(load.schema(), &self.index_keys)?;
        let defaults = std::mem::take(&mut self.defaults);
        defaults.check(load.schema(), &classes)?;
        load.schema_mut()?.dialect_schema = Some(Arc::new(SchemaState {
            classes: Arc::new(classes),
            defaults: Arc::new(defaults),
            constraints: Arc::new(std::mem::take(&mut self.constraints)),
            roles: Arc::new(std::mem::take(&mut self.roles)),
            types: Arc::new(std::mem::take(&mut self.types)),
            functions: Arc::new(std::mem::take(&mut self.functions)),
            namespace_acls: Arc::new(std::mem::take(&mut self.namespace_acls)),
        }));
        Ok(())
    }
}

/// Changes the frontend's schema state in `schema` with `change`, so that
/// it follows the stored rows the running statement wrote. Does nothing when
/// the state is not loaded.
pub(crate) fn change_schema_state(
    schema: &mut Schema,
    change: impl FnOnce(&mut SchemaState) -> turso_core::Result<()>,
) -> turso_core::Result<()> {
    let Some(state) = schema.dialect_schema.take() else {
        return Ok(());
    };
    let mut state: Arc<SchemaState> = state.downcast().map_err(|_| {
        LimboError::InternalError("the dialect schema state is not the frontend's".into())
    })?;
    let result = change(Arc::make_mut(&mut state));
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
    });
}
