//! The relation catalog: the rows of `pg_class`.
//!
//! `sqlite_schema` describes the engine's storage: type, name, root page
//! and SQL. `pg_class` is a catalog of [`crate::catalog_table`]: its stored
//! table has a row for each relation that a user created, with the columns
//! of PostgreSQL, and the binary has the rows of the catalogs of PostgreSQL.
//! The column that owns a sequence is in `pg_depend`, see
//! [`crate::depends`], the table of an index is in `pg_index`, see
//! [`crate::indexes`], the row-level security policies are in
//! `pg_policy`, see [`crate::policies`], and the triggers are in
//! `pg_trigger`, see [`crate::triggers`].
//!
//! A row is made as a [`PgClass`], the struct of the catalog, so the types
//! of its fields decide the values that the stored table holds.
//!
//! `pg_class` has no column for the name that the engine's schema gives a
//! relation. That name is `relname`. The engine names the index of a PRIMARY
//! KEY or UNIQUE constraint after the constraint, as PostgreSQL does. The
//! schema has no object for the primary key of a rowid table, so the row of
//! that index has no relation of the schema, see [`ClassCatalog::complete`].
//!
//! The privileges on a column are `attacl` of the row of the column in
//! `pg_attribute`, see [`crate::attributes`].
//!
//! Core knows nothing of these tables. [`crate::catalog::PostgresDialect`]
//! maintains them through the engine's catalog hooks: every statement that
//! adds, renames or removes a relation calls back here to write the matching
//! row in the same transaction as its `sqlite_schema` rows, so the two can
//! never disagree after a crash, and the engine loads the rows back with
//! the rest of the frontend's schema state, see [`crate::schema_state`],
//! whenever it loads the schema.
//!
//! The PostgreSQL opening functions create these tables before
//! returning the database. Every user relation receives a row when created.
//!
//! Oids start at 16384, PostgreSQL's `FirstNormalObjectId`, and come from
//! the counter of [`crate::oids`], so the oid of a dropped relation is not
//! given again. Row-level security policies take their oids from the same
//! counter.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use turso_core::alloc::TryClone;
use turso_core::ast;
use turso_core::namespace::NamespaceId;
use turso_core::schema::{
    is_user_relation_name, BTreeTable, RelationKind, Schema, Table, UniqueSet,
};
use turso_core::security::permission::{Action, Object, PermissionDenied};
use turso_core::security::roles::RoleId;
use turso_core::{
    AccessStatement, AnalyzedExpression, Catalog, CatalogApply, CatalogCmd, CatalogEffect,
    CmdContext, CmdOrigin, Connection, CreateIndex, CreateTable, DropColumn, GrantedPrivilege,
    Insn, LimboError, LoadStep, NewOwner, Numeric, OwnerColumn, ProgramBuilder, RelationName,
    SchemaExpression, SqliteCatalog, Value,
};

use turso_core::MAIN_DB_ID;
use turso_pg_catalog::{column_position, CatalogTable, PgAttribute, PgClass, PgRewrite, StoredRow};
use turso_pg_parser::errcodes::{
    ERRCODE_DUPLICATE_OBJECT, ERRCODE_DUPLICATE_TABLE, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_GRANT_OPERATION,
    ERRCODE_READ_ONLY_SQL_TRANSACTION, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WRONG_OBJECT_TYPE,
};

use crate::acl::{Acl, ColumnAcls, Privileges, PUBLIC_OID};
use crate::attributes::{self, AttrNumber, AttributeKey, ColumnNumbers, ColumnRef, StoredColumns};
use crate::auth_members::role_does_not_exist;
use crate::catalog::{engine_role_by_name, role_oid, role_oid_by_name};
use crate::catalog_columns::PrintedRow;
use crate::catalog_statement::CatalogStatement;
use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_stored_value, CatalogWriter, RowRegs};
use crate::depends::{
    self, column_dependencies, Dependency, DependencyKind, ExpressionUses, ObjectAddress, Oid,
    SequenceOwner, PG_CLASS_OID,
};
use crate::descriptions::{emit_delete_comments, Dropped};
use crate::error::{not_supported, sqlstate_error, sqlstate_error_with_hint};
use crate::function_catalog;
use crate::indexes::{IndexExpressions, IndexKey, KeyType, NewIndex, NewIndexColumn};
use crate::namespace::acl::emit_grant_schemas;
use crate::namespace::{namespace_of_oid, namespace_oid};
use crate::node_tree::NodeTree;
pub(crate) use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::policies::{self, PolicyDetails, TablePolicies};
use crate::roles::predefined::privileges_on_all_relations;
use crate::roles::{schema_roles, stored_role_id, RoleCatalog};
use crate::schema_init::is_stored_catalog_table;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};
use crate::triggers::{self, TableTriggers};
use turso_core::security::policy::RowPolicy;

const COLUMN_OID: usize = column_position(PgClass::COLUMNS, "oid");
const COLUMN_RELNAME: usize = column_position(PgClass::COLUMNS, "relname");
const COLUMN_RELNAMESPACE: usize = column_position(PgClass::COLUMNS, "relnamespace");
const COLUMN_RELTYPE: usize = column_position(PgClass::COLUMNS, "reltype");
const COLUMN_RELKIND: usize = column_position(PgClass::COLUMNS, "relkind");
const COLUMN_RELACL: usize = column_position(PgClass::COLUMNS, "relacl");

/// A new value for the column `$field` of a class row, as a
/// [`ClassChange`]. The type of the field of [`PgClass`] decides the form
/// of the value in the stored table.
macro_rules! class_change {
    ($field:ident: $value:expr) => {{
        const COLUMN: usize = column_position(PgClass::COLUMNS, stringify!($field));
        let row = PgClass::<String> {
            $field: $value,
            ..UNSET_CLASS
        };
        (COLUMN, stored_class_values(&row).swap_remove(COLUMN))
    }};
}

/// The columns of `pg_class` that the load of the schema state reads, in
/// the order of the row that [`class_from_row`] takes.
const LOADED_COLUMNS: [&str; 8] = [
    "oid",
    "relname",
    "relnamespace",
    "relkind",
    "relowner",
    "relrowsecurity",
    "relacl",
    "relhastriggers",
];

/// Fails for a database that has relations and no stored table of
/// `pg_class`, as an earlier version of tursopg made it.
pub(crate) fn refuse_relations_without_class_table(schema: &Schema) -> turso_core::Result<()> {
    if !schema.has_table(NamespaceId::ROOT, PgClass::NAME)
        && !RelationSchemas::new(schema).kinds.is_empty()
    {
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "the database has relations but no relation catalog, as an earlier version of tursopg \
             made it; this version does not open it",
            None,
        ));
    }
    Ok(())
}

/// The kind of a row of `pg_class`: its `relkind`. The kinds of the engine's relations, and the
/// composite type, which has a row and no relation in the schema of the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClassKind {
    Table,
    View,
    MaterializedView,
    Sequence,
    Index,
    CompositeType,
}

impl From<RelationKind> for ClassKind {
    fn from(kind: RelationKind) -> Self {
        match kind {
            RelationKind::Table => Self::Table,
            RelationKind::View => Self::View,
            RelationKind::MaterializedView => Self::MaterializedView,
            RelationKind::Sequence => Self::Sequence,
            RelationKind::Index => Self::Index,
        }
    }
}

impl ClassKind {
    /// The kind of the relation that the schema of the engine has for a class of this kind. None
    /// for a composite type, which has no relation there.
    fn engine_kind(self) -> Option<RelationKind> {
        match self {
            Self::Table => Some(RelationKind::Table),
            Self::View => Some(RelationKind::View),
            Self::MaterializedView => Some(RelationKind::MaterializedView),
            Self::Sequence => Some(RelationKind::Sequence),
            Self::Index => Some(RelationKind::Index),
            Self::CompositeType => None,
        }
    }

    /// The kind in words, such as `table` or `composite type`.
    pub(crate) fn name(self) -> &'static str {
        self.engine_kind()
            .map_or("composite type", RelationKind::name)
    }

    /// The kind as PostgreSQL words an object that a role owns or holds privileges on. It records
    /// a composite type as the type, so it reports `type`.
    pub(crate) fn name_for_role(self) -> &'static str {
        match self {
            Self::CompositeType => "type",
            kind => kind.name(),
        }
    }

    /// The kind as an error message names it, such as `a table` or `a composite type`.
    pub(crate) fn with_article(self) -> &'static str {
        self.engine_kind()
            .map_or("a composite type", RelationKind::with_article)
    }

    /// The kind in the plural, such as `tables` or `composite types`.
    fn plural(self) -> &'static str {
        match self {
            Self::Table => "tables",
            Self::View => "views",
            Self::MaterializedView => "materialized views",
            Self::Sequence => "sequences",
            Self::Index => "indexes",
            Self::CompositeType => "composite types",
        }
    }

    /// The detail of an error for an operation that a relation of this kind does not support.
    pub(crate) fn not_supported_detail(self) -> String {
        format!("This operation is not supported for {}.", self.plural())
    }

    /// Whether PostgreSQL cannot open a relation of this kind as a table, which an operation on
    /// a table needs.
    pub(crate) fn cannot_be_opened_as_table(self) -> bool {
        matches!(self, Self::Index | Self::CompositeType)
    }

    /// Whether a class of this kind is a type that stands alone: its row type is the object, and
    /// the class is a part of it. The row type of any other class is a part of the class.
    pub(crate) fn is_standalone_type(self) -> bool {
        self == Self::CompositeType
    }

    /// Whether the relation that the schema of the engine has for a class of this kind has the
    /// name of the class. An index gets its engine name when the catalog completes, and a
    /// composite type has no relation.
    fn names_engine_relation(self) -> bool {
        !matches!(self, Self::Index | Self::CompositeType)
    }

    /// Whether `name` can be the name of a class of this kind that a user made. The engine keeps
    /// some names for itself, in the kinds of relation that it has. A composite type has none.
    fn is_user_name(self, name: &str) -> bool {
        self.engine_kind()
            .is_none_or(|kind| is_user_relation_name(kind, name))
    }
}

/// PostgreSQL's error for an operation on a relation that it cannot open as a table.
pub(crate) fn cannot_open_relation(name: &str, kind: ClassKind) -> turso_core::LimboError {
    sqlstate_error(
        ERRCODE_WRONG_OBJECT_TYPE,
        format!("cannot open relation \"{name}\""),
        Some(kind.not_supported_detail()),
    )
}

/// PostgreSQL's `pg_class.relkind` letter for `kind`.
pub(crate) fn relkind_letter(kind: ClassKind) -> char {
    match kind {
        ClassKind::Table => 'r',
        ClassKind::View => 'v',
        ClassKind::MaterializedView => 'm',
        ClassKind::Sequence => 'S',
        ClassKind::Index => 'i',
        ClassKind::CompositeType => 'c',
    }
}

/// The relation kind that the `pg_class.relkind` letter `letter` stands for.
pub(crate) fn class_kind_of_letter(letter: &str) -> Option<ClassKind> {
    const KINDS: [ClassKind; 6] = [
        ClassKind::Table,
        ClassKind::View,
        ClassKind::MaterializedView,
        ClassKind::Sequence,
        ClassKind::Index,
        ClassKind::CompositeType,
    ];
    KINDS
        .into_iter()
        .find(|kind| letter.chars().eq([relkind_letter(*kind)]))
}

/// One row of the catalog: the identity and ownership of a relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelationClass {
    pub(crate) oid: i64,
    /// The relation's bare name, with the namespace in `relnamespace`.
    pub(crate) relname: String,
    pub(crate) relnamespace: NamespaceId,
    pub(crate) relkind: ClassKind,
    pub(crate) relowner: RoleId,
    /// The column that owns this sequence, None when no column owns it. It
    /// is what the row of the sequence in `pg_depend` says.
    relownedby: Option<SequenceOwner>,
    /// The name the engine's schema gives the relation, None for the primary
    /// key index of a rowid table, which the schema does not have.
    pub(crate) engine_name: Option<String>,
    /// The oid of the table of an index, 0 for any other relation. It is
    /// `indrelid` of the row of the index in `pg_index`.
    pub(crate) relindrelid: i64,
    /// The expressions of an index: `indexprs` and `indpred` of its row in
    /// `pg_index`.
    pub(crate) index_expressions: Arc<IndexExpressions>,
    /// The numbers of the columns: `attnum` of the rows of the relation in
    /// `pg_attribute`.
    pub(crate) columns: ColumnNumbers,
    /// The fields of a composite type, in the order of their numbers. The schema of the engine
    /// has the columns of any other relation.
    fields: Arc<[attributes::Attribute]>,
    /// The privileges `GRANT` gave, None before the first `GRANT`.
    pub(crate) relacl: Option<Acl>,
    /// The privileges `GRANT` gave on single columns: `attacl` of the rows
    /// of the columns in `pg_attribute`.
    pub(crate) attacls: ColumnAcls,
    /// Whether the table has row-level security.
    relrowsecurity: bool,
    /// The table's row-level security policies.
    pub(crate) relpolicies: TablePolicies,
    /// The table's triggers of `pg_trigger`.
    pub(crate) reltriggers: TableTriggers,
    /// Whether the table had a trigger: CREATE TRIGGER sets it, and DROP
    /// TRIGGER leaves it set.
    pub(crate) relhastriggers: bool,
}

impl RelationClass {
    /// Whether this is the index of a PRIMARY KEY or UNIQUE constraint. The engine's schema has
    /// every other index under its PostgreSQL name.
    pub(crate) fn is_constraint_index(&self) -> bool {
        self.relkind == ClassKind::Index && self.engine_name.as_ref() != Some(&self.relname)
    }

    /// The fields of a composite type. None for any other relation.
    pub(crate) fn composite_fields(&self) -> Option<&[attributes::Attribute]> {
        (self.relkind == ClassKind::CompositeType).then(|| &*self.fields)
    }

    /// The name of the attribute of this relation that has the number `number`: a field of a
    /// composite type, or a column of the table that `schema` has.
    pub(crate) fn attribute_name(&self, schema: &Schema, number: AttrNumber) -> Option<String> {
        let position = self.columns.position(number)?;
        if let Some(fields) = self.composite_fields() {
            return Some(fields.get(position)?.name.clone());
        }
        let table = schema.get_btree_table(self.relnamespace, self.engine_name.as_deref()?)?;
        Some(table.columns().get(position)?.name.clone())
    }
}

/// The class rows of a database, loaded as the engine's opaque dialect
/// schema state.
#[derive(Debug, Clone, Default)]
pub(crate) struct ClassCatalog {
    by_oid: BTreeMap<i64, RelationClass>,
    oids_by_engine_name: HashMap<(NamespaceId, String), i64>,
    oids_by_relname: HashMap<(NamespaceId, String), i64>,
    index_oids_by_table: HashMap<i64, BTreeSet<i64>>,
}

impl ClassCatalog {
    /// Completes a catalog that has the stored rows of `pg_class`, and the
    /// table of each index from `pg_index`: gives each index the name that
    /// the schema has for it, checks that every user relation of `schema`
    /// has a row and that every row agrees with `schema`, and adds the
    /// built-in catalogs. `index_keys` has the key of each index, by oid,
    /// and `columns` the stored rows of the columns of each relation, by
    /// oid.
    pub(crate) fn complete(
        self,
        schema: &Schema,
        index_keys: &HashMap<i64, IndexKey>,
        columns: &BTreeMap<i64, StoredColumns>,
    ) -> turso_core::Result<Self> {
        let mut catalog = self;
        let relations = RelationSchemas::new(schema);
        // The checks below, and the statements, convert the positions of
        // the columns of a table to numbers. So the rows of the columns of
        // each table must be the columns that the schema has.
        let no_columns = StoredColumns::default();
        for class in catalog.classes() {
            if class.relkind != ClassKind::Table {
                continue;
            }
            if let Some(table) = schema.get_btree_table(class.relnamespace, &class.relname) {
                let stored = columns.get(&class.oid).unwrap_or(&no_columns);
                stored.check_table(&class.relname, &table)?;
            }
        }
        catalog.set_index_engine_names(schema, &relations, index_keys)?;
        for (namespace, name) in relations.kinds.keys() {
            if catalog.get_by_name(*namespace, name).is_none() {
                return Err(LimboError::Corrupt(format!(
                    "relation \"{name}\" of namespace {} has no row in {}",
                    namespace.as_u32(),
                    PgClass::NAME
                )));
            }
        }
        for class in catalog.classes() {
            catalog.check_relation(schema, &relations, class)?;
        }
        // The file stores only user relations. Built-in identities belong to the binary.
        for &(oid, name, kind, _) in crate::catalog::BUILTIN_CATALOGS.iter() {
            let builtin = u32::try_from(oid).expect("the oid of a built-in relation is an oid");
            catalog.add(RelationClass {
                oid,
                relname: name.to_string(),
                relnamespace: NamespaceId::ROOT,
                relkind: kind.into(),
                relowner: RoleId::SUPERUSER,
                relownedby: None,
                engine_name: Some(name.to_string()),
                index_expressions: Arc::default(),
                relindrelid: 0,
                columns: attributes::numbers_of_builtin_relation(builtin),
                fields: Arc::default(),
                // initdb's privileges. pg_dump diffs these against pg_init_privs.
                relacl: Acl::of_builtin_relation(builtin),
                attacls: ColumnAcls::of_builtin_relation(builtin),
                relrowsecurity: false,
                relpolicies: TablePolicies::default(),
                reltriggers: TableTriggers::default(),
                relhastriggers: false,
            });
        }
        Ok(catalog)
    }

    /// Gives each index the name that the schema has for it, which
    /// `pg_class` does not store: its `relname`. The index of a PRIMARY KEY
    /// or UNIQUE constraint has the name of the constraint in both. The
    /// primary key of a rowid table is the table itself, and keeps no name.
    fn set_index_engine_names(
        &mut self,
        schema: &Schema,
        relations: &RelationSchemas,
        index_keys: &HashMap<i64, IndexKey>,
    ) -> turso_core::Result<()> {
        let indexes: Vec<i64> = self
            .classes()
            .filter(|class| class.relkind == ClassKind::Index)
            .map(|class| class.oid)
            .collect();
        for oid in indexes {
            let class = self.get_by_oid(oid).expect("the oid is of a class");
            let namespace = class.relnamespace;
            let corrupt = || {
                LimboError::Corrupt(format!(
                    "the index \"{}\" of {} is not an index of the schema",
                    class.relname,
                    PgClass::NAME
                ))
            };
            if !relations
                .index_tables
                .contains_key(&(namespace, class.relname.clone()))
            {
                let key = index_keys.get(&oid).ok_or_else(corrupt)?;
                let table_class = self.get_by_oid(class.relindrelid).ok_or_else(corrupt)?;
                let table = schema
                    .get_btree_table(namespace, &table_class.relname)
                    .ok_or_else(corrupt)?;
                if key.primary && table.get_rowid_alias_column().is_some() {
                    continue;
                }
                return Err(corrupt());
            }
            let class = self.remove_by_oid(oid).expect("the oid is of a class");
            self.add(RelationClass {
                engine_name: Some(class.relname.clone()),
                ..class
            });
        }
        Ok(())
    }

    /// Checks the stored identity of `class` against the schema. Stored
    /// rows are input from disk, so an invalid identity is corruption.
    fn check_relation(
        &self,
        schema: &Schema,
        relations: &RelationSchemas,
        class: &RelationClass,
    ) -> turso_core::Result<()> {
        let invalid = || {
            LimboError::Corrupt(format!(
                "stored class row for \"{}\" has no matching relation",
                class.relname
            ))
        };
        if class.oid < FIRST_NORMAL_OBJECT_ID {
            return Err(invalid());
        }
        if let Some(name) = &class.engine_name {
            if relations
                .kinds
                .get(&(class.relnamespace, name.clone()))
                .map(|kind| ClassKind::from(*kind))
                != Some(class.relkind)
            {
                return Err(invalid());
            }
        } else if class.relkind.names_engine_relation() {
            return Err(invalid());
        }
        match class.relkind {
            ClassKind::CompositeType => {}
            ClassKind::Table | ClassKind::MaterializedView => {
                let table = schema
                    .get_btree_table(class.relnamespace, &class.relname)
                    .ok_or_else(invalid)?;
                let rowid_indexes = self
                    .indexes_of(class.oid)
                    .filter(|index| index.engine_name.is_none())
                    .count();
                if rowid_indexes != usize::from(table.get_rowid_alias_column().is_some()) {
                    return Err(invalid());
                }
            }
            ClassKind::View => {
                schema
                    .get_view(class.relnamespace, &class.relname)
                    .ok_or_else(invalid)?;
            }
            ClassKind::Sequence => {
                if let Some(owner) = class.relownedby {
                    let table_class = self
                        .get_by_oid(owner.table_oid)
                        .filter(|table| table.relkind == ClassKind::Table)
                        .filter(|table| table.relnamespace == class.relnamespace)
                        .ok_or_else(invalid)?;
                    if table_class.columns.position(owner.column_number).is_none() {
                        return Err(invalid());
                    }
                }
            }
            ClassKind::Index => {
                let table_class = self.get_by_oid(class.relindrelid).ok_or_else(invalid)?;
                if table_class.relnamespace != class.relnamespace
                    || table_class.relowner != class.relowner
                    || !matches!(
                        table_class.relkind,
                        ClassKind::Table | ClassKind::MaterializedView
                    )
                {
                    return Err(invalid());
                }
                let table = schema
                    .get_btree_table(class.relnamespace, &table_class.relname)
                    .ok_or_else(invalid)?;
                if let Some(name) = &class.engine_name {
                    let table_name = relations
                        .index_tables
                        .get(&(class.relnamespace, name.clone()))
                        .ok_or_else(invalid)?;
                    if table_name.as_str() != table.name.key() {
                        return Err(invalid());
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns a catalog of `rows`, the rows that [`schema_state_query`]
    /// read. `roles` has the roles that the lists of the rows name. An
    /// index has no table and no name in the schema until
    /// [`Self::set_index_tables`] and [`Self::complete`] give it them, and
    /// [`Self::complete`] checks the rows.
    pub(crate) fn from_rows(rows: &[Vec<Value>], roles: &RoleCatalog) -> turso_core::Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            let class = class_from_row(row, roles)?;
            if catalog.by_oid.contains_key(&class.oid)
                || catalog.name_is_taken(class.relnamespace, &class.relname)
            {
                return Err(LimboError::Corrupt(format!(
                    "{} has a duplicate relation: {class:?}",
                    PgClass::NAME
                )));
            }
            catalog.add(class);
        }
        Ok(catalog)
    }

    /// Gives each index its table from `rows`, the rows that
    /// [`crate::indexes::schema_state_query`] read. Returns the key of each
    /// index, by oid.
    pub(crate) fn set_index_tables(
        &mut self,
        rows: &[Vec<Value>],
    ) -> turso_core::Result<HashMap<i64, IndexKey>> {
        let mut keys = HashMap::new();
        for row in rows {
            let (index_oid, table_oid, key) = crate::indexes::index_table_and_key(row)?;
            let index = self
                .remove_by_oid(index_oid)
                .filter(|class| class.relkind == ClassKind::Index && class.relindrelid == 0)
                .ok_or_else(|| {
                    LimboError::Corrupt(format!(
                        "pg_index has a row for {index_oid}, which is not an index or has two rows"
                    ))
                })?;
            self.add(RelationClass {
                relindrelid: table_oid,
                index_expressions: key.expressions.clone(),
                ..index
            });
            keys.insert(index_oid, key);
        }
        Ok(keys)
    }

    /// Gives the relations the numbers of their columns and the
    /// privileges on them from `rows`, the rows that
    /// [`crate::attributes::schema_state_query`] read. Returns what the
    /// rows say about the columns of each relation, by oid, for
    /// [`ClassCatalog::complete`].
    pub(crate) fn set_columns(
        &mut self,
        rows: &[Vec<Value>],
        roles: &RoleCatalog,
    ) -> turso_core::Result<BTreeMap<i64, StoredColumns>> {
        let relations = attributes::columns_of_relations(rows, roles)?;
        for (oid, columns) in &relations {
            let class = self.by_oid.get_mut(oid).ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "{} has rows for the relation {oid}, which has no row in {}",
                    PgAttribute::NAME,
                    PgClass::NAME
                ))
            })?;
            class.columns = columns.numbers.clone();
            class.attacls = columns.acls.clone();
            if class.relkind == ClassKind::CompositeType {
                class.fields = columns.attributes().into();
            }
        }
        Ok(relations)
    }

    /// Gives the sequences their owners from `rows`, the rows that
    /// [`depends::schema_state_query`] read. They also have the rows of the
    /// indexes, which say nothing that the catalog keeps.
    pub(crate) fn set_sequence_owners(&mut self, rows: &[Vec<Value>]) -> turso_core::Result<()> {
        for row in rows {
            let (relation_oid, owner) = depends::relation_and_owner(row)?;
            let corrupt = || {
                LimboError::Corrupt(format!(
                    "pg_depend has a row for {relation_oid}, which is not an index, or is a sequence with two owners"
                ))
            };
            let relation = self.by_oid.get_mut(&relation_oid).ok_or_else(corrupt)?;
            match relation.relkind {
                ClassKind::Index => {}
                ClassKind::Sequence if relation.relownedby.is_none() => {
                    relation.relownedby = Some(owner);
                }
                _ => return Err(corrupt()),
            }
        }
        Ok(())
    }

    /// Gives the tables their policies from `rows`, the rows that
    /// [`policies::schema_state_query`] read.
    pub(crate) fn set_policies(&mut self, rows: &[Vec<Value>]) -> turso_core::Result<()> {
        for row in rows {
            let (table_oid, details, policy) = policies::policy_from_row(row)?;
            let table = self.by_oid.get_mut(&table_oid).ok_or_else(|| {
                LimboError::Corrupt(format!(
                    "policy \"{}\" is on the relation {table_oid}, which has no class row",
                    policy.name
                ))
            })?;
            if table.relpolicies.oid_of(&policy.name).is_some() {
                return Err(LimboError::Corrupt(format!(
                    "table \"{}\" has two policies named \"{}\"",
                    table.relname, policy.name
                )));
            }
            table.relpolicies.push(details, policy);
        }
        Ok(())
    }

    /// Gives the tables their triggers from `rows`, the rows that
    /// [`triggers::schema_state_query`] read.
    pub(crate) fn set_triggers(&mut self, rows: &[Vec<Value>]) -> turso_core::Result<()> {
        for row in rows {
            let (table_oid, name, event, data) = triggers::trigger_from_row(row)?;
            let corrupt = |problem: &str| {
                LimboError::Corrupt(format!(
                    "trigger \"{name}\" is on the relation {table_oid}, {problem}"
                ))
            };
            let table = self
                .by_oid
                .get_mut(&table_oid)
                .filter(|table| table.relkind == ClassKind::Table)
                .ok_or_else(|| corrupt("which is not a table"))?;
            if table.reltriggers.get(&name).is_some() {
                return Err(corrupt("which has another trigger of the name"));
            }
            let has_column = |number: &AttrNumber| table.columns.position(*number).is_some();
            if !data.columns.iter().all(has_column) {
                return Err(corrupt("which does not have a column of its UPDATE OF"));
            }
            let table_name = table.engine_name.clone().unwrap_or_default();
            if let Some(when) = &data.when {
                when.analyzed(&table.columns)
                    .ok_or_else(|| corrupt("which does not have a column of its WHEN"))?;
            }
            table.reltriggers.push(name, event, data, &table_name);
        }
        Ok(())
    }

    /// Changes the triggers of the table with the oid `table_oid` with
    /// `change`, which also gets the name of the table. Does nothing when no
    /// table has the oid. A table that has a trigger after the change has
    /// `relhastriggers` set, as [`emit_set_has_triggers`] sets it in the
    /// class row.
    pub(crate) fn change_triggers(
        &mut self,
        table_oid: i64,
        change: impl FnOnce(&mut TableTriggers, &str),
    ) {
        if let Some(table) = self.by_oid.get_mut(&table_oid) {
            let table_name = table.engine_name.clone().unwrap_or_default();
            change(&mut table.reltriggers, &table_name);
            table.relhastriggers |= !table.reltriggers.is_empty();
        }
    }

    /// The class rows, ordered by oid.
    pub(crate) fn classes(&self) -> impl Iterator<Item = &RelationClass> {
        self.by_oid.values()
    }

    pub(crate) fn get_by_oid(&self, oid: i64) -> Option<&RelationClass> {
        self.by_oid.get(&oid)
    }

    /// Whether `schema` has the relation of class row `oid`. False while the
    /// CREATE statement runs, because the class row is written first.
    pub(crate) fn schema_has(&self, schema: &Schema, oid: i64) -> bool {
        self.get_by_oid(oid).is_some_and(|class| {
            let name = class.engine_name.as_deref().unwrap_or(&class.relname);
            match class.relkind {
                ClassKind::Table | ClassKind::MaterializedView => {
                    schema.get_btree_table(class.relnamespace, name).is_some()
                }
                ClassKind::View => schema.get_view(class.relnamespace, name).is_some(),
                ClassKind::CompositeType => true,
                ClassKind::Index | ClassKind::Sequence => {
                    unreachable!("an index and a sequence have no row type")
                }
            }
        })
    }

    /// The row of the relation that the engine's schema calls `name`.
    pub(crate) fn get_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&RelationClass> {
        self.oids_by_engine_name
            .get(&(namespace, name.to_string()))
            .and_then(|oid| self.by_oid.get(oid))
    }

    /// The row of the relation of `namespace` that has the PostgreSQL name
    /// `name`.
    pub(crate) fn get_by_relname(
        &self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<&RelationClass> {
        self.oids_by_relname
            .get(&(namespace, name.to_string()))
            .and_then(|oid| self.by_oid.get(oid))
    }

    /// Whether a relation of `namespace` has the PostgreSQL name `name`.
    pub(crate) fn name_is_taken(&self, namespace: NamespaceId, name: &str) -> bool {
        self.oids_by_relname
            .contains_key(&(namespace, name.to_string()))
    }

    /// The rows of the indexes of the table with oid `table_oid`, ordered by
    /// oid.
    pub(crate) fn indexes_of(&self, table_oid: i64) -> impl Iterator<Item = &RelationClass> {
        self.index_oids_by_table
            .get(&table_oid)
            .into_iter()
            .flatten()
            .map(|oid| self.by_oid.get(oid).expect("indexed class exists"))
    }

    /// The relations the table with oid `table_oid` owns: the sequences of
    /// its serial columns.
    fn owned_by(&self, table_oid: i64) -> impl Iterator<Item = &RelationClass> {
        self.by_oid.values().filter(move |class| {
            class
                .relownedby
                .is_some_and(|owner| owner.table_oid == table_oid)
        })
    }

    fn get_mut_by_name(
        &mut self,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<&mut RelationClass> {
        let oid = self
            .oids_by_engine_name
            .get(&(namespace, name.to_string()))?;
        Some(self.by_oid.get_mut(oid).expect("all maps hold the row"))
    }

    fn add(&mut self, class: RelationClass) {
        assert!(
            !self.by_oid.contains_key(&class.oid),
            "oid {} is already in use",
            class.oid
        );
        let previous = self
            .oids_by_relname
            .insert((class.relnamespace, class.relname.clone()), class.oid);
        assert!(
            previous.is_none(),
            "relation {} already has a class row",
            class.relname
        );
        if let Some(engine_name) = &class.engine_name {
            let previous = self
                .oids_by_engine_name
                .insert((class.relnamespace, engine_name.clone()), class.oid);
            assert!(
                previous.is_none(),
                "relation {engine_name} already has a class row"
            );
        }
        if class.relkind == ClassKind::Index {
            assert!(self
                .index_oids_by_table
                .entry(class.relindrelid)
                .or_default()
                .insert(class.oid));
        }
        self.by_oid.insert(class.oid, class);
    }

    fn remove(&mut self, namespace: NamespaceId, engine_name: &str) -> Option<RelationClass> {
        let oid = self
            .oids_by_engine_name
            .get(&(namespace, engine_name.to_string()))
            .copied()?;
        self.remove_by_oid(oid)
    }

    fn remove_by_oid(&mut self, oid: i64) -> Option<RelationClass> {
        let class = self.by_oid.remove(&oid)?;
        if class.relkind == ClassKind::Index {
            let indexes = self
                .index_oids_by_table
                .get_mut(&class.relindrelid)
                .expect("index has a table entry");
            assert!(indexes.remove(&oid));
            if indexes.is_empty() {
                self.index_oids_by_table.remove(&class.relindrelid);
            }
        }
        self.oids_by_relname
            .remove(&(class.relnamespace, class.relname.clone()));
        if let Some(engine_name) = &class.engine_name {
            self.oids_by_engine_name
                .remove(&(class.relnamespace, engine_name.clone()));
        }
        Some(class)
    }
}

/// Schema lookups built once per load or scan, rather than searching every
/// relation and every index for each catalog row. The stored tables of the
/// catalog tables and their indexes are the frontend's, not the user's, so
/// they are not among the relations.
struct RelationSchemas {
    kinds: HashMap<(NamespaceId, String), RelationKind>,
    /// The table of each index.
    index_tables: HashMap<(NamespaceId, String), String>,
}

impl RelationSchemas {
    fn new(schema: &Schema) -> Self {
        let index_tables: HashMap<(NamespaceId, String), String> = schema
            .namespace_ids()
            .flat_map(|ns| {
                schema
                    .indexes(ns)
                    .filter(move |index| !is_stored_catalog_table(ns, &index.table_name))
                    .map(move |index| ((ns, index.name.key()), index.table_name.clone()))
            })
            .collect();
        let kinds = schema
            .user_relations()
            .into_iter()
            .filter(|(ns, name, kind)| match kind {
                RelationKind::Index => index_tables.contains_key(&(*ns, name.clone())),
                _ => !is_stored_catalog_table(*ns, name),
            })
            .map(|(ns, name, kind)| ((ns, name), kind))
            .collect();
        Self {
            kinds,
            index_tables,
        }
    }
}

/// The class of `row`, a row that [`schema_state_query`] read. An index
/// gets its table and its name in the schema later.
fn class_from_row(row: &[Value], roles: &RoleCatalog) -> turso_core::Result<RelationClass> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgClass::NAME));
    let integer = |position: usize| {
        row.get(position)
            .and_then(Value::as_int)
            .ok_or_else(corrupt)
    };
    if row.len() != LOADED_COLUMNS.len() {
        return Err(corrupt());
    }
    let oid = integer(0)?;
    let Value::Text(relname) = &row[1] else {
        return Err(corrupt());
    };
    // A relation that a user made in pg_catalog or information_schema is
    // in the root namespace, and its row has the oid of pg_catalog.
    let relnamespace = stored_namespace(integer(2)?).ok_or_else(corrupt)?;
    let Value::Text(relkind) = &row[3] else {
        return Err(corrupt());
    };
    let relkind = class_kind_of_letter(relkind.as_str()).ok_or_else(corrupt)?;
    let relowner = crate::catalog::role_id_from_oid(integer(4)?)
        .filter(|id| *id != RoleId::PUBLIC)
        .ok_or_else(corrupt)?;
    let relrowsecurity = match integer(5)? {
        0 => false,
        1 => true,
        _ => return Err(corrupt()),
    };
    let relhastriggers = match integer(7)? {
        0 => false,
        1 => true,
        _ => return Err(corrupt()),
    };
    let relacl = match &row[6] {
        Value::Null => None,
        Value::Text(text) => Some(
            Acl::parse_display(text.as_str(), &|name| role_oid_by_name(roles, name))
                .ok_or_else(corrupt)?,
        ),
        _ => return Err(corrupt()),
    };
    if oid <= 0 {
        return Err(corrupt());
    }
    let relname = relname.as_str().to_string();
    Ok(RelationClass {
        oid,
        // The schema has a relation that is not an index under its name.
        // `ClassCatalog::complete` finds the index of the schema of an
        // index.
        engine_name: relkind.names_engine_relation().then(|| relname.clone()),
        relname,
        // The rows of pg_index have the table and the expressions of each
        // index.
        relindrelid: 0,
        index_expressions: Arc::default(),
        // The rows of pg_attribute have the numbers of the columns.
        columns: ColumnNumbers::default(),
        fields: Arc::default(),
        relnamespace,
        relkind,
        relowner,
        // The rows of pg_depend have the owner of each sequence.
        relownedby: None,
        relacl,
        // The rows of pg_attribute have the lists of the columns.
        attacls: ColumnAcls::default(),
        relrowsecurity,
        // The rows of pg_policy have the policies, and the rows of
        // pg_trigger the triggers.
        relpolicies: TablePolicies::default(),
        reltriggers: TableTriggers::default(),
        relhastriggers,
    })
}

/// The catalog that the engine loaded with the frontend's schema state, or
/// None when it is not loaded, as in a read-only open of an empty database.
pub(crate) fn class_catalog(schema: &Schema) -> Option<&ClassCatalog> {
    schema_state(schema).map(|state| state.classes.as_ref())
}

/// The query that reads the relation catalog for the frontend's schema
/// state from the stored table of `pg_class`, or None when the database
/// has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema.has_table(NamespaceId::ROOT, PgClass::NAME).then(|| {
        format!(
            "SELECT {} FROM {}",
            LOADED_COLUMNS.join(", "),
            PgClass::NAME
        )
    })
}

/// Whether a statement does not see `row`, a stored row of `pg_class`.
/// `CREATE TABLE ... AS` and `CREATE MATERIALIZED VIEW` write the row of
/// the new relation before they run their query, and give the relation to
/// the schema after it. As in PostgreSQL, that query does not see the
/// relation that its statement creates.
///
/// FIXME(pg-snapshot): PostgreSQL hides every catalog row that the running
/// command wrote, because the query has the snapshot of the start of the
/// command. A statement snapshot for the stored catalogs would replace
/// this check, and would hide the rows of the other catalogs too.
pub(crate) fn hides_stored_row(schema: &Schema, row: &[Value]) -> bool {
    let (Some(namespace), Value::Text(name), Some(kind)) = (
        row[COLUMN_RELNAMESPACE].as_int(),
        &row[COLUMN_RELNAME],
        class_kind_of_stored_row(row),
    ) else {
        return false;
    };
    stored_namespace(namespace)
        .is_some_and(|namespace| is_unfinished_table(schema, kind, namespace, name.as_str()))
}

/// The kind of the class that the stored `pg_class` row `row` is. None when the row has no
/// `relkind` that is the letter of a kind.
pub(crate) fn class_kind_of_stored_row(row: &[Value]) -> Option<ClassKind> {
    class_kind_of_letter(row.get(COLUMN_RELKIND)?.to_text()?)
}

/// Whether the relation of the kind `kind` with the name `name` in
/// `namespace` is a table that its statement has not given to the schema
/// yet, see [`hides_stored_row`].
pub(crate) fn is_unfinished_table(
    schema: &Schema,
    kind: ClassKind,
    namespace: NamespaceId,
    name: &str,
) -> bool {
    matches!(kind, ClassKind::Table | ClassKind::MaterializedView)
        && schema.has_namespace(namespace)
        && schema.get_btree_table(namespace, name).is_none()
}

/// The namespace of the schema with the oid `oid` in a stored row of
/// `pg_class`. None when `oid` is not the oid of a schema.
fn stored_namespace(oid: i64) -> Option<NamespaceId> {
    u32::try_from(oid)
        .ok()
        .filter(|oid| *oid != 0)
        .map(namespace_of_oid)
}

/// Whether a statement does not see `row`, a built-in row of `pg_class`.
/// The built-in rows are the rows of a new PostgreSQL database. tursopg
/// shows the row of a relation that it serves, which is a relation of the
/// class catalog: `regclass` finds it and `pg_attribute` has its columns.
///
/// FIXME(pg-catalog): This hides the relations of PostgreSQL that tursopg
/// does not serve as PostgreSQL does: the indexes of the catalogs, the
/// relations of pg_toast and information_schema, and the catalogs and
/// views that have no table here or whose columns differ. A relation gets
/// its row when `BUILTIN_CATALOGS` lists it. This check goes away when
/// that list has every relation of PostgreSQL.
pub(crate) fn hides_builtin_row(schema: &Schema, row: &[Value]) -> bool {
    let class = class_catalog(schema)
        .zip(row[COLUMN_OID].as_int())
        .and_then(|(catalog, oid)| catalog.get_by_oid(oid));
    class.is_none()
}

/// [`turso_core::Dialect::relation_owner`] for the PostgreSQL frontend.
pub(crate) fn relation_owner(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> Option<RoleId> {
    Some(
        class_catalog(schema)?
            .get_by_name(namespace, name)?
            .relowner,
    )
}

/// [`turso_core::Dialect::owned_sequences`] for the PostgreSQL frontend.
pub(crate) fn owned_sequences(
    schema: &Schema,
    namespace: NamespaceId,
    table_name: &str,
    column: Option<&str>,
) -> Vec<String> {
    let Some(catalog) = class_catalog(schema) else {
        return Vec::new();
    };
    let Some(table) = catalog.get_by_name(namespace, table_name) else {
        return Vec::new();
    };
    // The number of the column `column`. A column that the table does not
    // have owns no sequence.
    let column_number = column.map(|column| {
        schema
            .get_btree_table(namespace, table_name)
            .and_then(|table| table.get_column(column).map(|(position, _)| position))
            .map(|position| table.columns.number(position))
    });
    catalog
        .owned_by(table.oid)
        .filter(|owned| {
            column_number.is_none_or(|number| {
                owned
                    .relownedby
                    .is_some_and(|owner| Some(owner.column_number) == number)
            })
        })
        .map(|owned| owned.relname.clone())
        .collect()
}

/// [`turso_core::Dialect::role_has_relation_privilege`] for the PostgreSQL
/// frontend: a role has the privileges the relation's list gives it, by oid
/// or through PUBLIC, together with those it gives the roles whose
/// privileges the role inherits. A relation without a list has the default
/// one, which gives the owner every privilege and no one else any. As in
/// PostgreSQL, an owner that revoked a privilege from itself no longer has
/// it, and the predefined roles `pg_read_all_data` and `pg_write_all_data`
/// give their privileges on every relation, whatever its list says. A table
/// without a class row is one of the engine's own, such as
/// `__turso_internal_authid`, and only a superuser uses it, because nothing
/// says who else may.
pub(crate) fn role_has_relation_privilege(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
    role: RoleId,
    privilege: ast::Privilege,
) -> bool {
    if is_stored_catalog_table(namespace, name) {
        return privilege == ast::Privilege::Select;
    }
    let Some(class) =
        class_catalog(schema).and_then(|catalog| catalog.get_by_name(namespace, name))
    else {
        return false;
    };
    let roles = schema_roles(schema);
    let wanted = Privileges::named_on(class.relkind, &[privilege]);
    if !wanted.is_empty() && privileges_on_all_relations(roles, role).contains(wanted) {
        return true;
    }
    let Some(acl) = &class.relacl else {
        return roles.has_privileges_of(role, class.relowner);
    };
    !wanted.is_empty() && acl.grants(&roles.oids_of_roles_used_by(role), wanted)
}

/// [`turso_core::Dialect::role_has_column_privilege`] for the PostgreSQL
/// frontend: a role has the privileges that the list of the column gives it,
/// by oid or through PUBLIC, together with those it gives the roles whose
/// privileges the role inherits. A column without a list gives no one a
/// privilege, as in PostgreSQL, where the owner has its privileges from the
/// list of the relation.
pub(crate) fn role_has_column_privilege(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
    column: &str,
    role: RoleId,
    privilege: ast::Privilege,
) -> bool {
    let Some(acl) = class_catalog(schema)
        .and_then(|catalog| catalog.get_by_name(namespace, name))
        .and_then(|class| class.attacls.get(column))
    else {
        return false;
    };
    let wanted = Privileges::named_of(Privileges::COLUMN, &[privilege]);
    let roles = schema_roles(schema);
    !wanted.is_empty() && acl.grants(&roles.oids_of_roles_used_by(role), wanted)
}

/// [`turso_core::Dialect::role_has_any_column_privilege`] for the PostgreSQL
/// frontend: whether `role` has `privilege` on at least one column of
/// relation `name` of `namespace`, as [role_has_column_privilege] says for
/// one column. This is `pg_attribute_aclcheck_all` of PostgreSQL with
/// `ACLMASK_ANY`.
pub(crate) fn role_has_any_column_privilege(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
    role: RoleId,
    privilege: ast::Privilege,
) -> bool {
    let Some(class) =
        class_catalog(schema).and_then(|catalog| catalog.get_by_name(namespace, name))
    else {
        return false;
    };
    let wanted = Privileges::named_of(Privileges::COLUMN, &[privilege]);
    let roles = schema_roles(schema).oids_of_roles_used_by(role);
    !wanted.is_empty()
        && class
            .attacls
            .iter()
            .any(|(_, acl)| acl.grants(&roles, wanted))
}

/// [`turso_core::Dialect::table_rls_enabled`] for the PostgreSQL frontend:
/// whether table `name` of `namespace` has row-level security, as
/// `pg_class.relrowsecurity` shows it. A relation without a class row is
/// the engine's, such as a catalog table, and has none; nor does any table
/// while the catalog is not loaded, when no relation has an owner either.
pub(crate) fn table_rls_enabled(schema: &Schema, namespace: NamespaceId, name: &str) -> bool {
    class_catalog(schema)
        .and_then(|catalog| catalog.get_by_name(namespace, name))
        .is_some_and(|class| class.relrowsecurity)
}

/// [`turso_core::Dialect::row_security_policies`] for the PostgreSQL
/// frontend.
pub(crate) fn row_security_policies<'a>(
    schema: &'a Schema,
    namespace: NamespaceId,
    name: &str,
) -> &'a [RowPolicy] {
    class_catalog(schema)
        .and_then(|catalog| catalog.get_by_name(namespace, name))
        .map_or(&[], |class| class.relpolicies.as_slice())
}

/// The catalog of a PostgreSQL database: the engine's `sqlite_schema` rows,
/// and a class row for each relation of the main database.
#[derive(Debug)]
pub(crate) struct PostgresCatalog;

// FIXME(pg-stored-text): tursopg still saves the SQL text of each table and of each
// index in `sqlite_schema`. The catalog of SQLite knows how to build a table or an index
// from that text. So `build_schema`, `add_stored_row` and `build_views_and_indexes` are
// not written here: they go to the catalog of SQLite. When the rows of `pg_class`,
// `pg_attribute` and `pg_index` hold all that a table and an index need, write the three
// methods here and build the tables and the indexes from those rows.
// One part is done: the expressions of a table already come from the catalog rows
// ([`Catalog::stored_analysis`]).
#[turso_macros::delegate(to = SqliteCatalog)]
impl Catalog for PostgresCatalog {
    /// Gives the saved tree of an expression of `table`. For a default and for a
    /// generated column, the tree is in `adbin`. For a CHECK, it is in `conbin`. For
    /// an index, the keys are in `indexprs` and the WHERE condition is in `indpred`.
    fn stored_analysis(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &BTreeTable,
        expression: SchemaExpression<'_>,
    ) -> Option<ast::Expr> {
        let state = schema_state(schema)?;
        let class = state.classes.get_by_name(namespace, table.name.as_str())?;
        // While a statement adds or drops a column, there are two forms of the table: the
        // old one and the new one. The column numbers here can be for the other form, and
        // then they do not fit `table`. So give no tree. The engine then reads the SQL
        // text of the expression.
        if class.columns.numbers().count() != table.columns().len() {
            return None;
        }
        // FIXME(pg-stored-text): from here on, the column numbers fit `table`. So the
        // catalog rows are damaged in two cases. First, the catalog has no tree for a
        // CHECK, for a generated column, or for a default that has a row in `pg_attrdef`.
        // Second, a tree reads a column number that the table does not have. This code
        // does not say so. It gives no tree, the engine reads the SQL text of the
        // expression, and nobody sees the damage. Example: the `adbin` of a generated
        // column names column 99 of a table with 3 columns.
        // An identity column is not such a case. Its sequence is not a default in
        // PostgreSQL, so it has no row in `pg_attrdef` and never has a tree.
        // When the SQL text of the table no longer has the expressions, report the two
        // cases as corruption, as the load of `pg_attrdef` does for a row that it
        // cannot read.
        let index_expressions = |index: &str| {
            let index = state.classes.get_by_name(namespace, index)?;
            (index.relindrelid == class.oid).then_some(&index.index_expressions)
        };
        match expression {
            SchemaExpression::Default(position) | SchemaExpression::Generated(position) => state
                .defaults
                .tree_of_column(class.oid, class.columns.number(position))?
                .analyzed(&class.columns),
            SchemaExpression::Check(name) => state
                .constraints
                .check_condition(class.oid, name)?
                .analyzed(&class.columns),
            SchemaExpression::IndexKey { index, expression } => index_expressions(index)?
                .keys
                .get(expression)?
                .analyzed(&class.columns),
            SchemaExpression::IndexPredicate(index) => index_expressions(index)?
                .predicate
                .as_ref()?
                .analyzed(&class.columns),
        }
    }

    fn emit(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        cmd: &CatalogCmd<'_>,
    ) -> turso_core::Result<()> {
        // FIXME: These commands return before the catalog of SQLite sees
        // them. A schema has no row in `sqlite_schema`, and the catalog of
        // SQLite stores no namespaces, so it refuses these commands with an
        // error. Every other command goes to it first, for its
        // `sqlite_schema` rows, and gets its class rows below. A catalog
        // that says for each command whether the catalog of SQLite has a
        // part in it would replace this early return.
        match cmd {
            CatalogCmd::CreateSchema(schema) => {
                return crate::namespace::emit_create_schema(program, ctx, schema)
            }
            CatalogCmd::DropSchema(schema) => {
                // For CASCADE, the frontend dropped the schema's other objects
                // with statements of their own before this one.
                function_catalog::emit_drop_schema_functions(program, ctx, schema)?;
                return crate::namespace::emit_drop_schema(program, ctx, schema);
            }
            // PostgreSQL checks column types before it writes the catalog rows.
            CatalogCmd::CreateTable(table) => {
                check_column_types(ctx.schema, table.table.columns())?
            }
            CatalogCmd::AddColumn(column) => {
                check_column_types(ctx.schema, column.table.columns().last())?
            }
            _ => {}
        }
        SqliteCatalog.emit(program, ctx, cmd)?;
        match cmd {
            CatalogCmd::CreateTable(table) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    emit_new_table_rows(program, &rows, table)?;
                }
            }
            CatalogCmd::CreateIndex(index) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    let table_oid = rows.oid_of(index.namespace, index.table);
                    let table_columns = rows.columns_of(index.namespace, index.table);
                    let row = new_index_of_statement(ctx, index, &table_columns)?;
                    let expressions = row.expressions.clone();
                    let key_numbers = table_columns.key_numbers(&row);
                    let index_oid_reg = rows.new_relation(
                        program,
                        NewRelation {
                            namespace: index.namespace,
                            name: index.written_name.as_str(),
                            engine_name: Some(index.name),
                            kind: NewRelationKind::Index {
                                table: index.table,
                                indexed_table: IndexedTable::Oid(table_oid),
                                row,
                                key: key_numbers.clone(),
                            },
                        },
                    )?;
                    // An index that is not the index of a constraint
                    // depends on its key columns, and on what its
                    // expressions and predicate use.
                    if let Some(index_oid_reg) = index_oid_reg {
                        emit_new_index_attributes(program, ctx, index, index_oid_reg)?;
                        let address = ObjectAddress::relation(Oid::Register(index_oid_reg));
                        let mut dependencies: Vec<Dependency> = column_dependencies(
                            address,
                            Oid::Value(table_oid),
                            key_numbers,
                            DependencyKind::Auto,
                        )
                        .collect();
                        for uses in index_uses(&expressions) {
                            dependencies.extend(uses.dependencies(
                                address,
                                Oid::Value(table_oid),
                                DependencyKind::Auto,
                            ));
                        }
                        depends::emit_dependencies(program, ctx.schema, dependencies)?;
                    }
                }
            }
            CatalogCmd::DropIndex(index) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    rows.dropped_relation(program, index.namespace, index.name)?;
                }
            }
            CatalogCmd::CreateSequence(sequence) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    let oid_reg = rows.new_relation(
                        program,
                        NewRelation::of_relation(
                            sequence.namespace,
                            sequence.name,
                            NewRelationKind::Sequence,
                        ),
                    )?;
                    if let Some(oid_reg) = oid_reg {
                        attributes::emit_new_attributes(
                            program,
                            ctx.schema,
                            oid_reg,
                            AttrNumber::FIRST,
                            &attributes::sequence_attributes(),
                        )?;
                        depends::emit_dependencies(
                            program,
                            ctx.schema,
                            [Dependency::on_schema(
                                ObjectAddress::relation(Oid::Register(oid_reg)),
                                sequence.namespace,
                            )],
                        )?;
                        crate::sequence_rows::emit_insert_sequence_row(
                            program,
                            ctx.schema,
                            oid_reg,
                            sequence.sequence,
                            sequence.data_type,
                        )?;
                    }
                }
            }
            CatalogCmd::DropSequence(sequence) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    rows.dropped_relation(program, sequence.namespace, sequence.name)?;
                }
            }
            CatalogCmd::DropTable(table) => {
                // A virtual table has no class row, in any database.
                if table.is_virtual {
                    return Ok(());
                }
                // The class rows that go away with the table: its own and
                // those of its indexes.
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    let table_oid = rows.oid_of(table.namespace, table.name);
                    crate::constraints::emit_dropped_table(program, ctx.schema, table_oid)?;
                    rows.dropped_relation(program, table.namespace, table.name)?;
                    for index in table.indexes {
                        rows.dropped_relation(program, table.namespace, index)?;
                    }
                    rows.dropped_rowid_primary_key_index(program, table_oid)?;
                }
            }
            CatalogCmd::CreateView(view) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    let natts = view_column_count(ctx.schema, view.namespace, view.select)?;
                    let view_oid_reg = rows.new_relation(
                        program,
                        NewRelation {
                            name: view.written_name.as_str(),
                            ..NewRelation::of_relation(
                                view.namespace,
                                view.name,
                                NewRelationKind::View { natts },
                            )
                        },
                    )?;
                    if let Some(view_oid_reg) = view_oid_reg {
                        emit_view_rule_dependencies(program, ctx, view, view_oid_reg)?;
                    }
                }
            }
            CatalogCmd::CreateMaterializedView(view) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    let natts = view_column_count(ctx.schema, view.namespace, view.select)?;
                    rows.new_relation(
                        program,
                        NewRelation {
                            name: view.written_name.as_str(),
                            ..NewRelation::of_relation(
                                view.namespace,
                                view.name,
                                NewRelationKind::MaterializedView { natts },
                            )
                        },
                    )?;
                }
            }
            CatalogCmd::DropView(view) => {
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    rows.dropped_relation(program, view.namespace, view.name)?;
                }
            }
            CatalogCmd::RenameTable(table) => {
                // A virtual table has no class row, in any database.
                if table.is_virtual {
                    return Ok(());
                }
                // The index of a constraint keeps its name, as in PostgreSQL.
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    rows.renamed_relation(
                        program,
                        table.namespace,
                        table.old_name,
                        table.written_new_name,
                    )?;
                }
            }
            CatalogCmd::RenameColumn(column) => {
                rename_column_in_class_rows(
                    program,
                    ctx,
                    column.namespace,
                    column.table,
                    column.old_name,
                    column.new_name.as_str(),
                )?;
            }
            CatalogCmd::AlterColumn(column) => {
                if writes_class_rows(ctx)? {
                    crate::attrdefs::assert_default_is_not_altered(
                        ctx.schema,
                        column.namespace,
                        column.table,
                        column.old_name,
                        column.definition,
                    );
                }
                rename_column_in_class_rows(
                    program,
                    ctx,
                    column.namespace,
                    column.table,
                    column.old_name,
                    column.definition.col_name.as_str(),
                )?;
            }
            CatalogCmd::ChangeColumn(column) => {
                // An engine table has no class row, no defaults and no constraints.
                let class = class_catalog(ctx.schema)
                    .and_then(|classes| classes.get_by_name(column.namespace, column.name));
                if let (true, Some(class)) = (writes_class_rows(ctx)?, class) {
                    let number = class.columns.number(column.column_index);
                    match column.change {
                        // SET DEFAULT gives the default a new oid, as in PostgreSQL.
                        ast::ColumnChange::SetDefault(_) | ast::ColumnChange::DropDefault => {
                            crate::attrdefs::emit_dropped_column_default(
                                program, ctx.schema, class.oid, number,
                            )?;
                            crate::attrdefs::emit_new_column_default(
                                program,
                                ctx,
                                class.oid,
                                column.namespace,
                                column.table,
                                &class.columns,
                                number,
                            )?;
                        }
                        ast::ColumnChange::SetNotNull => crate::constraints::emit_new_not_null(
                            program,
                            ctx,
                            column.namespace,
                            class,
                            &column.table.columns()[column.column_index].name,
                            number,
                            None,
                        )?,
                        ast::ColumnChange::DropNotNull => crate::constraints::emit_dropped_column(
                            program,
                            ctx.schema,
                            class.oid,
                            number,
                            column.table,
                        )?,
                    }
                    // The change sets atthasdef or attnotnull of the column.
                    if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                        rows.changed_table(
                            program,
                            column.namespace,
                            column.name,
                            column.table,
                            &class.columns,
                        )?;
                    }
                }
            }
            // PostgreSQL names the index of a UNIQUE constraint after the
            // constraint. A foreign key and a CHECK have no class row. Each
            // constraint has a row in pg_constraint.
            CatalogCmd::AddConstraint(constraint) => {
                let name = constraint
                    .constraint_name
                    .expect("the PostgreSQL translator names each constraint that it adds");
                if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                    let table_oid = rows.oid_of(constraint.namespace, constraint.name);
                    let columns = rows.columns_of(constraint.namespace, constraint.name);
                    let mut key = None;
                    if constraint.automatic_index.is_some() {
                        refuse_engine_index_name(name)?;
                        let set = constraint
                            .unique_set
                            .expect("a new UNIQUE constraint with an index has its set");
                        let row = new_index_of_unique_set(constraint.table, set);
                        let index_oid_reg = rows
                            .new_relation(
                                program,
                                NewRelation {
                                    namespace: constraint.namespace,
                                    name,
                                    engine_name: Some(name),
                                    kind: NewRelationKind::Index {
                                        table: constraint.name,
                                        indexed_table: IndexedTable::Oid(table_oid),
                                        row: row.clone(),
                                        key: columns.key_numbers(&row),
                                    },
                                },
                            )?
                            .expect("the index of a constraint of a user table has a class row");
                        rows.new_constraint_index_attributes(
                            program,
                            constraint.table,
                            &row,
                            index_oid_reg,
                        )?;
                        key = Some((row, index_oid_reg));
                    }
                    refuse_constraint_name_of_table(
                        ctx,
                        constraint.namespace,
                        constraint.table,
                        name,
                    )?;
                    crate::constraints::emit_added_constraint(
                        program,
                        ctx,
                        constraint,
                        &columns,
                        table_oid,
                        key.as_ref().map(|(row, oid_reg)| (row, *oid_reg)),
                    )?;
                    // A new CHECK constraint changes relchecks, and a new
                    // PRIMARY KEY makes its columns NOT NULL.
                    rows.changed_table(
                        program,
                        constraint.namespace,
                        constraint.name,
                        constraint.table,
                        &columns,
                    )?;
                    return Ok(());
                }
                // As in PostgreSQL, this check comes after the check of the
                // index name.
                refuse_constraint_name_of_table(ctx, constraint.namespace, constraint.table, name)?;
            }
            // The new column gets the next number that no column of the
            // table had, and its row in pg_attribute. A default of the new
            // column gets its row in pg_attrdef.
            CatalogCmd::AddColumn(column) => {
                if ctx.database_id == MAIN_DB_ID {
                    refuse_changed_view_width(
                        ctx.schema,
                        column.namespace,
                        column.name,
                        column.table,
                    )?;
                }
                // An engine table has no class row, no defaults and no constraints.
                let class = class_catalog(ctx.schema)
                    .and_then(|classes| classes.get_by_name(column.namespace, column.name));
                if let (true, Some(class)) = (writes_class_rows(ctx)?, class) {
                    let added = column
                        .table
                        .columns()
                        .last()
                        .expect("a table that gets a column has a column");
                    let columns = class.columns.with_added(&class.relname, &added.name)?;
                    let number = columns
                        .last_number()
                        .expect("the new column has the last number");
                    depends::emit_dependencies(
                        program,
                        ctx.schema,
                        depends::column_type_dependencies(
                            Oid::Value(class.oid),
                            [(
                                number,
                                added
                                    .value_type()
                                    .expect("the typer gives each column its type")
                                    .ty
                                    .id,
                            )],
                        ),
                    )?;
                    // PostgreSQL stores the default before it makes the
                    // NOT NULL constraint.
                    crate::attrdefs::emit_new_column_default(
                        program,
                        ctx,
                        class.oid,
                        column.namespace,
                        column.table,
                        &columns,
                        number,
                    )?;
                    if let Some(written) =
                        crate::constraints::not_null_of_definition(column.definition)
                    {
                        if let Some(name) = written {
                            refuse_constraint_name_of_table(
                                ctx,
                                column.namespace,
                                column.table,
                                name,
                            )?;
                        }
                        crate::constraints::emit_new_not_null(
                            program,
                            ctx,
                            column.namespace,
                            class,
                            &added.name,
                            number,
                            written,
                        )?;
                    }
                    if let Some(rows) = ClassRowWriter::open(program, ctx)? {
                        rows.changed_table(
                            program,
                            column.namespace,
                            column.name,
                            column.table,
                            &columns,
                        )?;
                    }
                    let oid = class.oid;
                    emit_catalog_apply(program, ColumnsSet { oid, columns }, vec![]);
                }
            }
            // The statement drops the sequences that the column owns
            // itself, each with its class row.
            CatalogCmd::DropColumn(column) => {
                if ctx.database_id != MAIN_DB_ID {
                    return Ok(());
                }
                refuse_changed_view_width(ctx.schema, column.namespace, column.name, column.table)?;
                // An engine table has no class row.
                let class = class_catalog(ctx.schema)
                    .and_then(|classes| classes.get_by_name(column.namespace, column.name));
                if let (true, Some(class)) = (writes_class_rows(ctx)?, class) {
                    emit_dropped_column(program, ctx, column, class)?;
                }
            }
            CatalogCmd::CreateTrigger(_)
            | CatalogCmd::DropTrigger(_)
            | CatalogCmd::CreateVirtualTable(_)
            | CatalogCmd::CreateSchema(_)
            | CatalogCmd::DropSchema(_) => {}
        }
        Ok(())
    }

    fn emit_dialect_statement(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        statement: &ast::DialectStatement,
    ) -> turso_core::Result<CatalogEffect> {
        statement
            .parsed::<CatalogStatement>()
            .expect("the frontend makes each statement for its catalog")
            .emit(program, ctx, statement.sql())
    }

    fn emit_access(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        statement: &AccessStatement<'_>,
    ) -> turso_core::Result<()> {
        match statement {
            AccessStatement::CreateRole { name, options } => {
                crate::roles::translate_create_role(program, ctx.schema, name, options)
            }
            AccessStatement::DropRole { if_exists, roles } => crate::roles::translate_drop_role(
                program,
                ctx.schema,
                ctx.connection,
                *if_exists,
                roles,
            ),
            AccessStatement::GrantRole {
                revoke,
                roles,
                grantees,
            } => crate::auth_members::translate_grant_role(
                program,
                ctx.schema,
                ctx.connection,
                *revoke,
                roles,
                grantees,
            ),
            AccessStatement::GrantSchemas {
                revoke,
                schemas,
                privileges,
                grantees,
            } => {
                let grantees = grantees
                    .iter()
                    .map(|grantee| resolve_grantee(ctx.schema, ctx.connection, grantee))
                    .collect::<turso_core::Result<Vec<_>>>()?;
                emit_grant_schemas(program, ctx, *revoke, schemas, privileges, &grantees)
            }
            // The owner column of a sequence is in the sequence's class row.
            AccessStatement::ChangeOwner {
                owner: NewOwner::Column(_),
                ..
            } if !writes_class_rows(ctx)? => Ok(()),
            _ => translate_access_statement(program, ctx, statement),
        }
    }

    fn load_steps(&self) -> Vec<Box<dyn LoadStep>> {
        crate::schema_state::load_steps()
    }

    fn state_tables(&self) -> &'static [&'static str] {
        crate::schema_state::RECOVERED_TABLES
    }

    fn apply_state_rows(
        &self,
        schema: &mut Schema,
        rows: &[turso_core::dialect::SchemaStateRow],
    ) -> turso_core::Result<()> {
        crate::schema_state::apply_recovered_rows(schema, rows)
    }
}

/// Fails with 42P16 when a new column has a pseudo-type, as `CheckAttributeType` does, and
/// with 0A000 when tursopg cannot read or write values of its type.
fn check_column_types<'a>(
    schema: &Schema,
    columns: impl IntoIterator<Item = &'a turso_core::schema::Column>,
) -> turso_core::Result<()> {
    let typer = crate::sql_functions::schema_typer(schema);
    for column in columns {
        let name = column.name.as_str();
        let ty = column
            .value_type()
            .expect("the typer gives each new column of a PostgreSQL table its type");
        typer.typer().check_attribute_type(name, ty.ty.id.0)?;
    }
    Ok(())
}

/// Fails as PostgreSQL does when table `table` of `namespace` has a constraint
/// named `name`. ALTER TABLE ADD CONSTRAINT checks the name here. As in
/// PostgreSQL, the engine checks the columns and the expression of the
/// constraint before this check. This check also runs when the connection
/// prepares the statement again from its text, without the checks of the
/// session.
pub(crate) fn refuse_constraint_name_of_table(
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    table: &BTreeTable,
    name: &str,
) -> turso_core::Result<()> {
    // pg_constraint lists the constraints of the main database only.
    if ctx.database_id != MAIN_DB_ID {
        return Ok(());
    }
    let schema = ctx.connection.current_schema();
    let table_oid = crate::catalog::stored_relation_oid(&schema, namespace, table.name.as_str());
    let of_table = crate::catalog::constraint_names(&schema, namespace)
        .get(name)
        .is_some_and(|tables| table_oid.is_some_and(|oid| tables.contains(&oid)));
    if of_table {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!(
                "constraint \"{name}\" for relation \"{}\" already exists",
                table.name.as_str()
            ),
            None,
        ));
    }
    Ok(())
}

/// Emits the rows of `pg_attribute` of the keys of the index that `index`
/// creates. `index_oid_reg` holds the oid of the index.
fn emit_new_index_attributes(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    index: &turso_core::dialect::CreateIndex<'_>,
    index_oid_reg: usize,
) -> turso_core::Result<()> {
    let table = ctx
        .schema
        .get_btree_table(index.namespace, index.table)
        .expect("CREATE INDEX has a table");
    // ChooseIndexColumnNames names the keys from the statement.
    let names = turso_pg_parser::stored_index_column_names(index.input)
        .map_err(crate::error::sql_parse_error)?;
    let keys =
        index
            .index
            .columns
            .iter()
            .enumerate()
            .map(|(key, column)| match column.expression() {
                Some(_) => AttributeKey::Expression(
                    index
                        .index
                        .bound_key_expr(key)
                        .expect("the engine bound the expressions of the new index"),
                ),
                None => AttributeKey::Column {
                    position: column.pos_in_table,
                    collation: column.explicit_collation(),
                },
            });
    attributes::emit_new_attributes(
        program,
        ctx.schema,
        index_oid_reg,
        AttrNumber::FIRST,
        &attributes::index_attributes(ctx.schema, &table, keys, names)?,
    )
}

/// The number of columns of a new view or materialized view with the
/// query `select`: its `relnatts`.
fn view_column_count(
    schema: &Schema,
    namespace: NamespaceId,
    select: &ast::Select,
) -> turso_core::Result<usize> {
    let columns = turso_core::schema::view::extract_view_columns(namespace, select, schema)?;
    Ok(columns.columns.len())
}

/// Refuses a column change that would change an existing view's width.
fn refuse_changed_view_width(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
    changed: &BTreeTable,
) -> turso_core::Result<()> {
    let views: Vec<_> = schema
        .namespace_ids()
        .flat_map(|view_namespace| {
            schema.views(view_namespace).filter_map(move |(_, view)| {
                schema
                    .referenced_tables_of(view_namespace, &view.select_stmt)
                    .contains(&(namespace, name.to_string()))
                    .then_some((view_namespace, view))
            })
        })
        .collect();
    if views.is_empty() {
        return Ok(());
    }
    let mut after = schema.try_clone()?;
    let (_, _, table) = after
        .all_tables_mut()
        .find(|(ns, table_name, _)| *ns == namespace && *table_name == name)
        .expect("ALTER TABLE has a table");
    *table = Arc::new(turso_core::schema::Table::BTree(Arc::new(
        changed.try_clone()?,
    )));
    for (view_namespace, view) in views {
        let columns = turso_core::schema::view::extract_view_columns(
            view_namespace,
            &view.select_stmt,
            &after,
        )?;
        if columns.columns.len() != view.columns.len() {
            // FIXME(pg-rewrite): PostgreSQL expands SELECT * when it creates
            // a view. Store a resolved view query to allow this ALTER without
            // changing the view's output columns.
            return Err(sqlstate_error_with_hint(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "cannot alter table \"{name}\" because it would change the number of columns returned by view \"{}\"",
                    view.name
                ),
                format!(
                    "Drop view \"{}\", alter table \"{name}\", and then recreate the view.",
                    view.name
                ),
            ));
        }
    }
    Ok(())
}

/// What a statement tells [`ClassRowWriter::new_relation`] about a new
/// relation.
struct NewRelation<'a> {
    namespace: NamespaceId,
    /// The PostgreSQL name.
    name: &'a str,
    /// The name of the object in the schema, None when there is none.
    engine_name: Option<&'a str>,
    kind: NewRelationKind<'a>,
}

impl<'a> NewRelation<'a> {
    /// A relation that is not an index, named the same in PostgreSQL and in
    /// the schema.
    fn of_relation(namespace: NamespaceId, name: &'a str, kind: NewRelationKind<'a>) -> Self {
        Self {
            namespace,
            name,
            engine_name: Some(name),
            kind,
        }
    }
}

/// The kind of a new relation, with the data that only an index has.
enum NewRelationKind<'a> {
    Table {
        /// The number of columns: `relnatts`.
        natts: usize,
        /// The number of CHECK constraints: `relchecks`.
        checks: usize,
        /// Whether the statement makes an index of a constraint of the
        /// table: `relhasindex`.
        has_index: bool,
    },
    View {
        natts: usize,
    },
    MaterializedView {
        natts: usize,
    },
    Sequence,
    Composite {
        fields: Arc<[attributes::Attribute]>,
    },
    Index {
        /// The table of the index, in the same namespace. Its owner owns
        /// the index.
        table: &'a str,
        indexed_table: IndexedTable,
        /// What the row of the index in `pg_index` says.
        row: NewIndex,
        /// The number of each key column, None for an expression: `indkey`.
        key: Vec<Option<AttrNumber>>,
    },
}

impl NewRelationKind<'_> {
    /// The number of columns of the new relation: `relnatts`.
    fn natts(&self) -> usize {
        match self {
            NewRelationKind::Table { natts, .. }
            | NewRelationKind::View { natts }
            | NewRelationKind::MaterializedView { natts } => *natts,
            NewRelationKind::Composite { fields } => fields.len(),
            // A sequence is read as the row `(last_value, log_cnt, is_called)`.
            NewRelationKind::Sequence => 3,
            NewRelationKind::Index { row, .. } => row.columns.len(),
        }
    }

    /// The kind that the class row of the relation has.
    fn class_kind(&self) -> ClassKind {
        match self {
            Self::Table { .. } => ClassKind::Table,
            Self::View { .. } => ClassKind::View,
            Self::MaterializedView { .. } => ClassKind::MaterializedView,
            Self::Sequence => ClassKind::Sequence,
            Self::Index { .. } => ClassKind::Index,
            Self::Composite { .. } => ClassKind::CompositeType,
        }
    }
}

/// Where the oid of an index's table comes from.
#[derive(Clone, Copy)]
enum IndexedTable {
    Oid(i64),
    /// The register of a table that the same statement creates.
    Register(usize),
}

/// Writes the class row, the rows of the fields and the dependencies of a new composite type, as
/// `DefineCompositeType` does through `DefineRelation`. The row types come with the class row.
pub(crate) fn emit_new_composite_type(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    fields: &[attributes::Attribute],
) -> turso_core::Result<()> {
    let rows = open_class_rows(program, ctx)?;
    let oid_reg = rows
        .new_relation(
            program,
            NewRelation {
                engine_name: None,
                ..NewRelation::of_relation(
                    namespace,
                    name,
                    NewRelationKind::Composite {
                        fields: fields.into(),
                    },
                )
            },
        )?
        .expect("a composite type has a class row");
    let of_types = emit_new_columns(program, ctx.schema, oid_reg, fields)?;
    depends::emit_dependencies(program, ctx.schema, of_types)
}

/// Deletes the rows of the composite type of `class`: its class row, its fields and its row type.
pub(crate) fn emit_drop_composite_type(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    class: &RelationClass,
) -> turso_core::Result<()> {
    let rows = open_class_rows(program, ctx)?;
    rows.dropped_class(program, class, ClassDropped::Oid(class.oid))
}

/// [`ClassRowWriter::open`] for a statement that must write class rows: a composite type has no
/// relation in the schema of the engine to stand for it.
fn open_class_rows<'a>(
    program: &mut ProgramBuilder,
    ctx: &'a CmdContext<'a>,
) -> turso_core::Result<ClassRowWriter<'a>> {
    ClassRowWriter::open(program, ctx)?.ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            format!("the database has no {} table", PgClass::NAME),
            None,
        )
    })
}

/// Inserts the class rows of a table and of the indexes of its PRIMARY KEY
/// and UNIQUE constraints. PostgreSQL and the schema name such an index
/// after its constraint. The primary key of a rowid table has no object in
/// the schema.
fn emit_new_table_rows(
    program: &mut ProgramBuilder,
    rows: &ClassRowWriter<'_>,
    table: &CreateTable<'_>,
) -> turso_core::Result<()> {
    let btree = table.table;
    let kind = NewRelationKind::Table {
        natts: btree.columns().len(),
        checks: btree.check_constraints.len(),
        // The primary key of a rowid table has an index in pg_index and
        // none in the schema.
        has_index: btree.get_rowid_alias_column().is_some() || !table.automatic_indexes.is_empty(),
    };
    let columns = ColumnNumbers::of_new_table(btree.columns().len())?;
    let Some(table_oid_reg) = rows.new_relation(
        program,
        NewRelation {
            name: table.written_name.as_str(),
            ..NewRelation::of_relation(table.namespace, table.name, kind)
        },
    )?
    else {
        return Ok(());
    };
    let of_types = emit_new_columns(
        program,
        rows.schema,
        table_oid_reg,
        &attributes::table_attributes(btree)?,
    )?;
    let table_address = ObjectAddress::relation(Oid::Register(table_oid_reg));
    // PostgreSQL records no dependency on the access method heap, which
    // is pinned.
    let of_namespace = Dependency::on_schema(table_address, table.namespace);
    depends::emit_dependencies(
        program,
        rows.schema,
        std::iter::once(of_namespace).chain(of_types),
    )?;
    // PostgreSQL stores the defaults when it creates the table, before it
    // makes the indexes of the constraints, so they have lower oids.
    crate::attrdefs::emit_new_table_defaults(
        program,
        rows.ctx,
        table_oid_reg,
        table.namespace,
        btree,
        &columns,
    )?;
    let mut chosen_names = vec![table.written_name.as_str().to_string()];
    // pg_constraint lists the constraints of the main database only.
    let constraint_names = if rows.ctx.database_id == MAIN_DB_ID {
        crate::catalog::constraint_names(&rows.connection.current_schema(), table.namespace)
    } else {
        crate::catalog::ConstraintNames::default()
    };
    // PostgreSQL makes the CHECK constraints, then the NOT NULL constraints,
    // then each index with its constraint, then the foreign keys.
    crate::constraints::emit_new_table_checks(program, rows.ctx, table, &columns, table_oid_reg)?;
    let not_null_names = crate::constraints::emit_new_table_not_nulls(
        program,
        rows.ctx,
        table,
        &columns,
        table_oid_reg,
        &constraint_names,
    )?;
    // The name of each PRIMARY KEY and UNIQUE constraint, with its index
    // and the register of the oid of the index.
    let mut constraint_keys = Vec::new();
    let mut new_index = |program: &mut ProgramBuilder,
                         key: ConstraintKey<'_>,
                         has_engine_index: bool,
                         index: NewIndex|
     -> turso_core::Result<()> {
        let name = constraint_index_name(rows.schema, table, key, &chosen_names, &not_null_names)?;
        chosen_names.push(name.clone());
        let index_oid_reg = rows
            .new_relation(
                program,
                NewRelation {
                    namespace: table.namespace,
                    name: &name,
                    // The engine names the index after its constraint.
                    engine_name: has_engine_index.then_some(name.as_str()),
                    kind: NewRelationKind::Index {
                        table: table.name,
                        indexed_table: IndexedTable::Register(table_oid_reg),
                        row: index.clone(),
                        key: columns.key_numbers(&index),
                    },
                },
            )?
            .expect("the index of a constraint of a user table has a class row");
        rows.new_constraint_index_attributes(program, btree, &index, index_oid_reg)?;
        // PostgreSQL makes the constraint of an index after the index.
        crate::constraints::emit_new_key(
            program,
            rows.ctx,
            table.namespace,
            &name,
            table_oid_reg,
            &columns,
            (&index, index_oid_reg),
        )?;
        constraint_keys.push((name, index, index_oid_reg));
        Ok(())
    };
    // Each key, with whether the engine has an index for it.
    let mut keys: Vec<(ConstraintKey<'_>, bool, NewIndex)> = Vec::new();
    if let Some((position, _)) = btree.get_rowid_alias_column() {
        // The index of the primary key of a rowid table is the table
        // itself, in the order of the rowid.
        let index = NewIndex {
            unique: true,
            primary: true,
            columns: vec![NewIndexColumn {
                position: Some(position),
                descending: false,
                nulls_first: false,
                key_type: KeyType::of_column(&btree.columns()[position]),
            }],
            expressions: Arc::default(),
        };
        keys.push((ConstraintKey::PrimaryKey, false, index));
    }
    for set in &btree.unique_sets {
        if btree.get_rowid_alias_column().is_some() && set.is_primary_key {
            continue;
        }
        let key = if crate::catalog::unique_set_is_primary_key(btree, set) {
            ConstraintKey::PrimaryKey
        } else {
            ConstraintKey::Unique(set)
        };
        keys.push((key, true, new_index_of_unique_set(btree, set)));
    }
    // PostgreSQL makes the primary key index first and then the other
    // indexes in the order of their constraints (transformIndexConstraints).
    // So the primary key index has the lowest oid and gets its name first.
    // A foreign key uses the index with the lowest oid that matches.
    keys.sort_by_key(|(key, _, _)| !matches!(key, ConstraintKey::PrimaryKey));
    for (key, has_engine_index, index) in keys {
        new_index(program, key, has_engine_index, index)?;
    }
    crate::constraints::emit_new_table_foreign_keys(
        program,
        rows.ctx,
        table,
        &columns,
        table_oid_reg,
        &constraint_keys,
        &not_null_names,
    )
}

/// Writes the rows of `pg_attribute` of the columns of the new relation whose oid is in `oid_reg`,
/// and returns the dependencies of the columns on their types.
fn emit_new_columns(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid_reg: usize,
    columns: &[attributes::Attribute],
) -> turso_core::Result<Vec<Dependency>> {
    attributes::emit_new_attributes(program, schema, oid_reg, AttrNumber::FIRST, columns)?;
    let numbers = ColumnNumbers::of_new_table(columns.len())?;
    Ok(depends::column_type_dependencies(
        Oid::Register(oid_reg),
        numbers
            .numbers()
            .zip(columns.iter().map(|column| column.ty.ty.id)),
    ))
}

/// What `pg_index` says about the index of the constraint `set` of `table`.
/// Core checks the key columns of a constraint before the catalog command,
/// so each column of `set` is a column of `table`.
fn new_index_of_unique_set(table: &BTreeTable, set: &UniqueSet) -> NewIndex {
    let columns = set
        .columns
        .iter()
        .map(|column| {
            let (position, table_column) = table.get_column(&column.name).unwrap_or_else(|| {
                panic!(
                    "the constraint column \"{}\" is a column of \"{}\"",
                    column.name,
                    table.name.as_str()
                )
            });
            new_index_column(
                Some(position),
                KeyType::of_column(table_column),
                Some(column.sort_order),
                column.nulls_order,
            )
        })
        .collect();
    NewIndex {
        unique: true,
        primary: crate::catalog::unique_set_is_primary_key(table, set),
        columns,
        expressions: Arc::default(),
    }
}

/// What the keys and then the predicate of a new index with the
/// expressions `expressions` use, as PostgreSQL's index_create records them:
/// each in a list of its own.
fn index_uses(expressions: &IndexExpressions) -> Vec<ExpressionUses> {
    let mut keys_uses = ExpressionUses::default();
    for key in &expressions.keys {
        keys_uses.extend(ExpressionUses::of(key));
    }
    std::iter::once(keys_uses)
        .chain(expressions.predicate.as_ref().map(ExpressionUses::of))
        .collect()
}

/// The stored form of the expressions of the new index `index`: of each key
/// that is an expression, and of the predicate. `table_columns` has the
/// numbers of the columns of the table of the index.
fn index_expressions(
    ctx: &CmdContext<'_>,
    index: &CreateIndex<'_>,
    table_columns: &ColumnNumbers,
) -> turso_core::Result<IndexExpressions> {
    let table = Table::BTree(
        ctx.schema
            .get_btree_table(index.namespace, index.table)
            .expect("the engine resolved the table of the index"),
    );
    let stored = |what, expr| {
        let analyzed = ctx.analyze_new_expression(index.namespace, what, expr)?;
        NodeTree::of_analyzed(analyzed, table.columns(), table_columns)
    };
    let keys = index
        .index
        .columns
        .iter()
        .filter_map(|column| column.expression())
        .map(|key| stored(AnalyzedExpression::IndexKey(&table), key))
        .collect::<turso_core::Result<_>>()?;
    let predicate = index
        .index
        .where_clause
        .as_deref()
        .map(|predicate| stored(AnalyzedExpression::IndexPredicate(&table), predicate))
        .transpose()?;
    Ok(IndexExpressions { keys, predicate })
}

/// What `pg_index` says about the index that the `CREATE INDEX` statement
/// of `index` creates. The engine has resolved the statement: a key that is
/// only a column reference, such as `(t.a)`, is that column.
/// Each key has the type and the collation of its term in the statement, as in
/// PostgreSQL's ComputeIndexAttrs. Example: the key `s COLLATE "C"` has the
/// collation "C". `table_columns` has the numbers of the columns of the table.
fn new_index_of_statement(
    ctx: &CmdContext<'_>,
    index: &CreateIndex<'_>,
    table_columns: &ColumnNumbers,
) -> turso_core::Result<NewIndex> {
    let resolved = index.index;
    let table = Table::BTree(
        ctx.schema
            .get_btree_table(index.namespace, index.table)
            .expect("the engine resolved the table of the index"),
    );
    let ast::Stmt::CreateIndex { columns: terms, .. } = index.statement else {
        unreachable!("the statement of a new index is CREATE INDEX");
    };
    let columns = resolved
        .columns
        .iter()
        .zip(terms)
        .map(|(column, term)| {
            let analyzed = ctx.analyze_new_expression(
                index.namespace,
                AnalyzedExpression::IndexKey(&table),
                &term.expr,
            )?;
            // The typer types each key that CREATE INDEX accepts, so this
            // refuses only a bound form that has no PostgreSQL type.
            let ty = crate::ruleutils::bound_value_type(&analyzed, Some(&table))
                .ok_or_else(|| not_supported("an index key of this expression"))?;
            let position = column.expression().is_none().then_some(column.pos_in_table);
            Ok(new_index_column(
                position,
                KeyType::of_value_type(ty),
                Some(column.order),
                column.nulls_order,
            ))
        })
        .collect::<turso_core::Result<_>>()?;
    Ok(NewIndex {
        unique: resolved.unique,
        primary: false,
        columns,
        expressions: Arc::new(index_expressions(ctx, index, table_columns)?),
    })
}

/// A key column of a new index with the order that the statement wrote.
/// PostgreSQL puts NULLs last in ascending order and first in descending
/// order when the statement does not say where they go.
fn new_index_column(
    position: Option<usize>,
    key_type: KeyType,
    order: Option<ast::SortOrder>,
    nulls: Option<ast::NullsOrder>,
) -> NewIndexColumn {
    let descending = order == Some(ast::SortOrder::Desc);
    NewIndexColumn {
        position,
        descending,
        nulls_first: nulls.map_or(descending, |nulls| nulls == ast::NullsOrder::First),
        key_type,
    }
}

/// A PRIMARY KEY or UNIQUE constraint of a table.
#[derive(Clone, Copy)]
enum ConstraintKey<'a> {
    PrimaryKey,
    Unique(&'a UniqueSet),
}

/// The name of the index of the constraint `key` of the new table `table`:
/// the name of the constraint. The translator gives a name to each PRIMARY
/// KEY and UNIQUE constraint that the statement does not name, and that name
/// is free. This function refuses a name that is not free, as PostgreSQL does
/// for a name that the statement gives.
fn constraint_index_name(
    schema: &Schema,
    table: &CreateTable<'_>,
    key: ConstraintKey<'_>,
    chosen_names: &[String],
    not_null_names: &[String],
) -> turso_core::Result<String> {
    let table_name = table.written_name.as_str();
    let name = match key {
        ConstraintKey::PrimaryKey => table.table.primary_key_constraint_name.clone(),
        ConstraintKey::Unique(set) => set.constraint_name.clone(),
    }
    .expect("the PostgreSQL translator names each PRIMARY KEY and UNIQUE constraint");
    refuse_engine_index_name(&name)?;
    let is_taken = |name: &str| {
        chosen_names.iter().any(|chosen| chosen == name)
            || class_catalog(schema)
                .is_some_and(|catalog| catalog.name_is_taken(table.namespace, name))
    };
    // PostgreSQL adds the CHECK and NOT NULL constraints of a new table
    // first, then the keys, then the foreign keys. So a default key name
    // avoids the name of a CHECK or NOT NULL constraint of the statement. A
    // key name that the statement wrote fails on such a name, and a foreign
    // key fails on the name of a key.
    let is_check = |name: &str| {
        table
            .table
            .check_constraints
            .iter()
            .any(|check| check.name.as_deref() == Some(name))
            || not_null_names.iter().any(|not_null| not_null == name)
    };
    let is_foreign_key = |name: &str| {
        let foreign_keys = &table.table.foreign_keys;
        foreign_keys
            .iter()
            .any(|key| key.constraint_name.as_deref() == Some(name))
    };
    if is_taken(&name) {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_TABLE,
            format!("relation \"{name}\" already exists"),
            None,
        ));
    }
    if is_check(&name) || is_foreign_key(&name) {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("constraint \"{name}\" for relation \"{table_name}\" already exists"),
            None,
        ));
    }
    Ok(name)
}

/// Refuses `name` as the name of the index of a constraint when the engine
/// keeps the name for its own indexes.
// FIXME(pg-storage-names): the engine knows its own indexes by the prefix
// `__turso_internal_` of their names, and the index of a constraint has the
// name of the constraint. PostgreSQL accepts
// `CREATE TABLE t (a int CONSTRAINT __turso_internal_x UNIQUE)`. An engine
// that does not tell its indexes by their names would replace this check.
fn refuse_engine_index_name(name: &str) -> turso_core::Result<()> {
    if is_user_relation_name(RelationKind::Index, name) {
        return Ok(());
    }
    Err(crate::refusal::refusal_error(
        turso_core::dialect::Refusal::ReservedObjectName { name },
    ))
}

/// Writes the rows of pg_depend of the `_RETURN` rule of the new view
/// `view`, whose oid is in `view_oid_reg`: the rule is part of the view,
/// and depends on each table and view that the view reads.
fn emit_view_rule_dependencies(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &turso_core::CreateView<'_>,
    view_oid_reg: usize,
) -> turso_core::Result<()> {
    // FIXME(pg-rewrite): pg_rewrite is not a stored catalog, so a rule has
    // no oid of its own. Its oid is the oid of its view plus a constant.
    let rule_oid_reg = program.alloc_register();
    program.emit_insn(Insn::Copy {
        src_reg: view_oid_reg,
        dst_reg: rule_oid_reg,
        extra_amount: 0,
    });
    program.emit_insn(Insn::AddImm {
        register: rule_oid_reg,
        value: crate::catalog::VIEW_RULE_OID_OFFSET,
    });
    let rule = ObjectAddress::rule(Oid::Register(rule_oid_reg));
    let part_of_view = Dependency {
        dependent: rule,
        referenced: ObjectAddress::relation(Oid::Register(view_oid_reg)),
        kind: DependencyKind::Internal,
    };
    let reads = crate::catalog::relations_read_by_view(ctx.schema, view.namespace, view.select)
        .into_iter()
        .map(|read_oid| Dependency {
            dependent: rule,
            referenced: ObjectAddress::relation(Oid::Value(read_oid)),
            kind: DependencyKind::Normal,
        });
    depends::emit_dependencies(
        program,
        ctx.schema,
        std::iter::once(part_of_view).chain(reads),
    )
}

/// Emits the changes of the catalogs for a column that the table `class`
/// loses. The row of the column stays in `pg_attribute`, marked as
/// dropped, so the other columns keep their numbers and `relnatts` does not
/// change. The rows of the other catalogs that name the column go away.
fn emit_dropped_column(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &DropColumn<'_>,
    class: &RelationClass,
) -> turso_core::Result<()> {
    let schema = ctx.schema;
    let number = class.columns.number(column.column_index);
    emit_delete_comments(program, schema, class.oid, Dropped::Column(number))?;
    emit_dropped_column_privileges(program, column, class);
    crate::attrdefs::emit_dropped_column_default(program, schema, class.oid, number)?;
    crate::constraints::emit_dropped_column(program, schema, class.oid, number, column.table)?;
    depends::emit_dropped_column(program, schema, class.oid, number)?;
    let old_table = schema
        .get_btree_table(column.namespace, column.name)
        .expect("the table of a class row is in the schema");
    let dropped = &old_table.columns()[column.column_index];
    attributes::emit_dropped_column(program, schema, class.oid, number, dropped)?;
    let columns = class.columns.without(number);
    if let Some(rows) = ClassRowWriter::open(program, ctx)? {
        rows.changed_table(
            program,
            column.namespace,
            column.name,
            column.table,
            &columns,
        )?;
    }
    let oid = class.oid;
    emit_catalog_apply(program, ColumnsSet { oid, columns }, vec![]);
    Ok(())
}

/// Removes the privileges on the column that the table `class` loses from
/// the schema state. The row of the column in `pg_attribute` loses its
/// `attacl`, as in PostgreSQL.
fn emit_dropped_column_privileges(
    program: &mut ProgramBuilder,
    column: &DropColumn<'_>,
    class: &RelationClass,
) {
    let mut column_acls = class.attacls.clone();
    for (name, _) in class.attacls.iter() {
        if column.table.get_column(name).is_none() {
            column_acls.drop_column(name);
        }
    }
    if column_acls != class.attacls {
        emit_acls_set(
            program,
            (column.namespace, column.name),
            class.relacl.as_ref(),
            &column_acls,
        );
    }
}

/// Stores the new name of column `old_name` of `table` in the rows of
/// `pg_attribute` of the column. The privileges on the column stay
/// in its row, and the schema state has them under the new name. A column
/// that keeps its name changes no row. The row of an owned sequence in
/// pg_depend has the number of the column that owns it, which a new name
/// does not change. The rows of a trigger of `UPDATE OF` in pg_trigger and
/// pg_depend also have the numbers of its columns.
fn rename_column_in_class_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    table: &str,
    old_name: &str,
    new_name: &str,
) -> turso_core::Result<()> {
    if old_name == new_name {
        return Ok(());
    }
    if !writes_class_rows(ctx)? {
        return Ok(());
    }
    // An engine table has no class row and no attributes.
    let (Some(class), Some(btree)) = (
        class_catalog(ctx.schema).and_then(|catalog| catalog.get_by_name(namespace, table)),
        ctx.schema.get_btree_table(namespace, table),
    ) else {
        return Ok(());
    };
    let (position, _) = btree
        .get_column(old_name)
        .expect("the statement renames a column of the table");
    class
        .columns
        .refuse_name_of_dropped_column(&class.relname, new_name)?;
    attributes::emit_update_attributes(
        program,
        ctx.schema,
        class.oid,
        vec![attributes::renamed(
            ColumnRef::Number(class.columns.number(position)),
            new_name,
        )],
    )?;
    // As in PostgreSQL, the key of an index that is the column keeps its
    // name: renameatt changes only the row of the column of the table.
    if class.attacls.get(old_name).is_some() {
        let mut column_acls = class.attacls.clone();
        column_acls.rename_column(old_name, new_name);
        emit_acls_set(
            program,
            (namespace, table),
            class.relacl.as_ref(),
            &column_acls,
        );
    }
    Ok(())
}

/// Writes the class rows that one statement changes, with a writer that it
/// opens once.
struct ClassRowWriter<'a> {
    ctx: &'a CmdContext<'a>,
    schema: &'a Schema,
    connection: &'a Arc<Connection>,
    writer: CatalogWriter,
}

impl<'a> ClassRowWriter<'a> {
    /// Opens the stored table of `pg_class` for the statement of `ctx`. None when the
    /// relations of the statement have no class rows, see
    /// [`writes_class_rows`], or the database has no such table.
    fn open(
        program: &mut ProgramBuilder,
        ctx: &'a CmdContext<'a>,
    ) -> turso_core::Result<Option<Self>> {
        if !writes_class_rows(ctx)? {
            return Ok(None);
        }
        let writer = open_class_table_for_writing(program, ctx.schema)?;
        Ok(writer.map(|writer| Self {
            ctx,
            schema: ctx.schema,
            connection: ctx.connection,
            writer,
        }))
    }

    /// Inserts the class row of a relation that the statement creates, and
    /// returns the register that holds its oid, or None for an engine
    /// relation, which has no row. `name` is the relation's PostgreSQL name
    /// and `engine_name` the name its object has in the schema.
    /// The owner of the table of an index owns the index. Anything else is
    /// owned by the current role, which is what PostgreSQL's `GetUserId()`
    /// gives after `SET ROLE`.
    fn new_relation(
        &self,
        program: &mut ProgramBuilder,
        new: NewRelation<'_>,
    ) -> turso_core::Result<Option<usize>> {
        // Relation names are unique per schema across kinds.
        if new.kind.class_kind().is_user_name(new.name)
            && class_catalog(self.schema)
                .is_some_and(|catalog| catalog.name_is_taken(new.namespace, new.name))
        {
            return Err(sqlstate_error(
                ERRCODE_DUPLICATE_TABLE,
                format!("relation \"{}\" already exists", new.name),
                None,
            ));
        }
        let owner = match &new.kind {
            NewRelationKind::Index { table, .. } => {
                relation_owner(self.schema, new.namespace, table)
            }
            _ => None,
        }
        .unwrap_or_else(|| self.connection.current_role());
        let indexed_table = match &new.kind {
            NewRelationKind::Index {
                indexed_table: IndexedTable::Oid(table_oid),
                ..
            } => Some(*table_oid),
            _ => None,
        };
        let oid_reg = emit_class_row_insert(program, self.ctx, &self.writer, new, owner)?;
        // PostgreSQL sets `relhasindex` of a table when it makes an index
        // on it, and DROP INDEX leaves it set. A table with an index has
        // it set already.
        let table = class_catalog(self.schema)
            .zip(indexed_table.filter(|_| oid_reg.is_some()))
            .and_then(|(catalog, table_oid)| {
                catalog
                    .get_by_oid(table_oid)
                    .filter(|table| catalog.indexes_of(table.oid).next().is_none())
            });
        if let Some(table) = table {
            emit_class_row_update(
                program,
                &self.writer,
                table,
                vec![class_change!(relhasindex: true)],
            );
        }
        Ok(oid_reg)
    }

    /// The oid of the class row of the relation that the schema calls
    /// `name`, 0 when it has none.
    fn oid_of(&self, namespace: NamespaceId, name: &str) -> i64 {
        class_catalog(self.schema)
            .and_then(|catalog| catalog.get_by_name(namespace, name))
            .map_or(0, |class| class.oid)
    }

    /// Deletes the class row of a relation that the statement drops.
    fn dropped_relation(
        &self,
        program: &mut ProgramBuilder,
        namespace: NamespaceId,
        name: &str,
    ) -> turso_core::Result<()> {
        // An engine relation has no row and nothing to do.
        let Some(class) =
            class_catalog(self.schema).and_then(|catalog| catalog.get_by_name(namespace, name))
        else {
            return Ok(());
        };
        let dropped = ClassDropped::EngineName {
            namespace,
            name: name.to_string(),
        };
        self.dropped_class(program, class, dropped)
    }

    /// Emits the deletion of the rows of `class`, a relation that the statement drops.
    fn dropped_class(
        &self,
        program: &mut ProgramBuilder,
        class: &RelationClass,
        dropped: ClassDropped,
    ) -> turso_core::Result<()> {
        emit_delete_comments(program, self.schema, class.oid, Dropped::Relation)?;
        attributes::emit_drop_attributes(program, self.schema, class.oid)?;
        if class.relkind == ClassKind::Sequence {
            crate::sequence_rows::emit_delete_sequence_row(program, self.schema, class.oid)?;
        }
        if class.relkind == ClassKind::Index {
            crate::indexes::emit_drop_index(program, self.schema, class.oid)?;
        }
        // PostgreSQL drops the policies and the triggers of a table with the
        // table, without a NOTICE.
        for (policy, _) in class.relpolicies.iter() {
            policies::emit_drop_policy(program, self.schema, policy.oid)?;
        }
        let trigger_oids: Vec<i64> = class.reltriggers.iter().map(|(_, data)| data.oid).collect();
        triggers::emit_delete_triggers(program, self.schema, &trigger_oids)?;
        // The defaults of the columns of a table go away with the table.
        crate::attrdefs::emit_drop_table_defaults(program, self.schema, class.oid)?;
        // The rows of pg_depend of the relation: those of a table, an index
        // or a sequence, and those of the rule of a view.
        match class.relkind {
            ClassKind::Table
            | ClassKind::Index
            | ClassKind::Sequence
            | ClassKind::CompositeType => {
                depends::emit_delete_dependencies_of(
                    program,
                    self.schema,
                    PG_CLASS_OID,
                    &[class.oid],
                )?;
            }
            ClassKind::View => {
                depends::emit_delete_dependencies_of(
                    program,
                    self.schema,
                    i64::from(PgRewrite::OID),
                    &[class.oid + crate::catalog::VIEW_RULE_OID_OFFSET],
                )?;
            }
            ClassKind::MaterializedView => {}
        }
        crate::user_types::emit_drop_row_type(program, self.schema, class.oid)?;
        emit_class_row_delete(program, &self.writer, class, dropped)
    }

    /// Deletes the class row of the primary key index of the rowid table
    /// with oid `table_oid`, which the schema has no object for.
    fn dropped_rowid_primary_key_index(
        &self,
        program: &mut ProgramBuilder,
        table_oid: i64,
    ) -> turso_core::Result<()> {
        let Some(class) = class_catalog(self.schema).and_then(|catalog| {
            catalog
                .indexes_of(table_oid)
                .find(|class| class.engine_name.is_none())
        }) else {
            return Ok(());
        };
        emit_delete_comments(program, self.schema, class.oid, Dropped::Relation)?;
        attributes::emit_drop_attributes(program, self.schema, class.oid)?;
        crate::indexes::emit_drop_index(program, self.schema, class.oid)?;
        depends::emit_delete_dependencies_of(program, self.schema, PG_CLASS_OID, &[class.oid])?;
        emit_class_row_delete(
            program,
            &self.writer,
            class,
            ClassDropped::RowidPrimaryKeyIndexOf { table_oid },
        )
    }

    /// Stores the new name of a relation. Its row keeps its oid and owner.
    fn renamed_relation(
        &self,
        program: &mut ProgramBuilder,
        namespace: NamespaceId,
        old_name: &str,
        new_name: &str,
    ) -> turso_core::Result<()> {
        let class =
            class_catalog(self.schema).and_then(|catalog| catalog.get_by_name(namespace, old_name));
        if let Some(class) = class {
            if class_catalog(self.schema)
                .is_some_and(|catalog| catalog.name_is_taken(namespace, new_name))
            {
                return Err(sqlstate_error(
                    ERRCODE_DUPLICATE_TABLE,
                    format!("relation \"{new_name}\" already exists"),
                    None,
                ));
            }
            emit_class_row_update(
                program,
                &self.writer,
                class,
                vec![class_change!(relname: new_name.to_string())],
            );
            ClassRenamed {
                namespace,
                old_name: old_name.to_string(),
                new_name: new_name.to_string(),
            }
            .emit(program);
            // The row type has the relation's name.
            crate::user_types::emit_rename_row_type(
                program,
                self.schema,
                class.oid,
                namespace,
                new_name,
            )?;
        }
        Ok(())
    }

    /// Writes the rows of `pg_attribute` of the index of a PRIMARY KEY or
    /// UNIQUE constraint of `table`. `index` says which columns are its
    /// keys, and `index_oid_reg` holds its oid.
    fn new_constraint_index_attributes(
        &self,
        program: &mut ProgramBuilder,
        table: &BTreeTable,
        index: &NewIndex,
        index_oid_reg: usize,
    ) -> turso_core::Result<()> {
        let positions: Vec<usize> = index
            .columns
            .iter()
            .map(|column| {
                column
                    .position
                    .expect("each key of the index of a constraint is a column")
            })
            .collect();
        let names = attributes::unique_key_names(
            positions
                .iter()
                .map(|position| table.columns()[*position].name.clone()),
        );
        attributes::emit_new_attributes(
            program,
            self.schema,
            index_oid_reg,
            AttrNumber::FIRST,
            &attributes::index_attributes(
                self.schema,
                table,
                positions.into_iter().map(|position| AttributeKey::Column {
                    position,
                    collation: None,
                }),
                names,
            )?,
        )
    }

    /// The numbers of the columns of the table that the schema calls
    /// `name`. An engine table has no class row, and here no columns.
    fn columns_of(&self, namespace: NamespaceId, name: &str) -> ColumnNumbers {
        class_catalog(self.schema)
            .and_then(|catalog| catalog.get_by_name(namespace, name))
            .map_or_else(ColumnNumbers::default, |class| class.columns.clone())
    }

    /// Writes `relnatts` and `relchecks` of the row of the table that the
    /// schema calls `name` in `namespace`, when the statement changes them,
    /// and the rows of `pg_attribute` of the columns that a statement
    /// changes or adds. `table` is the table after the statement, and
    /// `columns` has the numbers of its columns. A statement that drops a
    /// column writes the rows of `pg_attribute` itself.
    fn changed_table(
        &self,
        program: &mut ProgramBuilder,
        namespace: NamespaceId,
        name: &str,
        table: &BTreeTable,
        columns: &ColumnNumbers,
    ) -> turso_core::Result<()> {
        // An engine table has no class row.
        let (Some(class), Some(old_table)) = (
            class_catalog(self.schema).and_then(|catalog| catalog.get_by_name(namespace, name)),
            self.schema.get_btree_table(namespace, name),
        ) else {
            return Ok(());
        };
        if table.columns().len() >= old_table.columns().len() {
            attributes::emit_changed_table(
                program,
                self.schema,
                class.oid,
                &old_table,
                table,
                columns,
            )?;
        }
        let mut changes = Vec::new();
        // A dropped column keeps its number, so it counts in relnatts.
        if class.columns.last_number() != columns.last_number() {
            let natts = AttrNumber::stored_or_zero(columns.last_number());
            changes.push(class_change!(
                relnatts: i16::try_from(natts).expect("the number of a column fits an int2")
            ));
        }
        let old_checks = old_table.check_constraints.len();
        let checks = table.check_constraints.len();
        if old_checks != checks {
            changes.push(class_change!(relchecks: int2_count(checks)));
        }
        if !changes.is_empty() {
            emit_class_row_update(program, &self.writer, class, changes);
        }
        Ok(())
    }
}

/// Whether the relations of the statement get class rows. Only the
/// relations a user creates in the main database do. A statement of the
/// engine copies or replays a database whose class rows are stored as data
/// already, and the temp database has no stored `pg_class`.
fn writes_class_rows(ctx: &CmdContext<'_>) -> turso_core::Result<bool> {
    if ctx.origin == CmdOrigin::Engine {
        return Ok(false);
    }
    turso_core::turso_assert!(
        !turso_core::is_attached_db(ctx.database_id),
        "a PostgreSQL connection has no attached database"
    );
    Ok(ctx.database_id == MAIN_DB_ID)
}

/// Emits the bytecode of the [`AccessStatement`]s that change a class row.
/// `ALTER ... OWNER TO` sets the owner, with PostgreSQL's errors for a
/// missing role (42704) and a catalog relation (42501). A sequence a serial column owns changes owner with its table
/// only, as in PostgreSQL: on its own it fails with `cannot change owner of
/// sequence` (0A000). `GRANT` adds to the access control list when the owner
/// or a superuser runs it; anyone else grants nothing, as in PostgreSQL,
/// which only warns. `ALTER TABLE ... ENABLE ROW LEVEL SECURITY` sets
/// `relrowsecurity` of the table's row, which a catalog table does not have
/// (42501).
fn translate_access_statement(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    statement: &AccessStatement<'_>,
) -> turso_core::Result<()> {
    let (schema, connection) = (ctx.schema, ctx.connection);
    let Some(writer) = open_class_table_for_writing(program, schema)? else {
        return match statement {
            AccessStatement::ChangeOwner {
                owner: NewOwner::Column(_),
                ..
            } => Ok(()),
            AccessStatement::Grant { relations: [], .. } => Ok(()),
            _ => Err(sqlstate_error(
                ERRCODE_READ_ONLY_SQL_TRANSACTION,
                "the database has no relation catalog",
                None,
            )),
        };
    };
    match statement {
        AccessStatement::ChangeOwner {
            namespace,
            name,
            owner: NewOwner::Column(owner),
        } => {
            // An engine relation has no class row and no owner.
            let Some(sequence) =
                class_catalog(schema).and_then(|catalog| catalog.get_by_name(*namespace, name))
            else {
                return Ok(());
            };
            let owner = owner
                .as_ref()
                .map(|owner| sequence_owner(schema, *namespace, owner))
                .transpose()?;
            let address = ObjectAddress::relation(Oid::Value(sequence.oid));
            let mut dependencies = Vec::new();
            if sequence.relownedby.is_some() {
                // This deletes the row of the schema with the row of the owner.
                depends::emit_delete_dependencies_of(
                    program,
                    schema,
                    PG_CLASS_OID,
                    &[sequence.oid],
                )?;
                dependencies.push(Dependency::on_schema(address, *namespace));
            }
            dependencies.extend(owner.map(|owner| Dependency {
                dependent: address,
                referenced: ObjectAddress::column(Oid::Value(owner.table_oid), owner.column_number),
                kind: owner.kind,
            }));
            depends::emit_dependencies(program, schema, dependencies)?;
            OwnerColumnSet {
                namespace: *namespace,
                name: name.to_string(),
                owner,
            }
            .emit(program);
        }
        AccessStatement::ChangeOwner {
            namespace,
            name,
            owner: NewOwner::Role(new_owner),
        } => {
            let owner = resolve_new_owner(schema, connection, *namespace, name, new_owner)?;
            let Some(class) =
                class_catalog(schema).and_then(|catalog| catalog.get_by_name(*namespace, name))
            else {
                return Ok(());
            };
            // As in PostgreSQL: nothing changes when the owner stays, an
            // index's owner is its table's, and a serial column's
            // sequence changes owner with its table only.
            if class.relowner == owner || class.relkind == ClassKind::Index {
                return Ok(());
            }
            if class.relownedby.is_some() {
                return Err(sqlstate_error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!("cannot change owner of sequence \"{name}\""),
                    None,
                ));
            }
            // A table's indexes and what it owns, such as the sequences
            // of its serial columns, go with it.
            let catalog = class_catalog(schema).expect("the relation has a class catalog");
            let with_it = std::iter::once(class)
                .chain(catalog.owned_by(class.oid))
                .chain(catalog.indexes_of(class.oid));
            for other in with_it {
                // The new owner takes the old one's place in the lists.
                let (old_owner, new_owner) = (role_oid(other.relowner), role_oid(owner));
                let acl = other.relacl.clone().map(|mut acl| {
                    acl.change_owner(old_owner, new_owner);
                    acl
                });
                let mut column_acls = other.attacls.clone();
                column_acls.change_owner(old_owner, new_owner);
                emit_class_row_set_owner(
                    program,
                    schema,
                    &writer,
                    other,
                    owner,
                    acl.as_ref(),
                    &column_acls,
                )?;
            }
            // The row type has the relation's owner.
            crate::user_types::emit_row_type_owner(program, schema, class.oid, owner)?;
        }
        AccessStatement::Grant {
            revoke,
            relations,
            privileges,
            grantees: statement_grantees,
        } => {
            let statement = if *revoke { "REVOKE" } else { "GRANT" };
            // As ExecuteGrantStmt of PostgreSQL does: a privilege without
            // columns is on the whole of each relation, and the others are
            // on the columns that they name.
            let (relation_privileges, column_privileges): (Vec<_>, Vec<_>) = privileges
                .iter()
                .partition(|privilege| privilege.columns.is_empty());
            let relation_privileges: Vec<ast::Privilege> = relation_privileges
                .iter()
                .map(|privilege| privilege.privilege)
                .collect();
            let grantees = statement_grantees
                .iter()
                .map(|grantee| resolve_grantee(schema, connection, grantee))
                .collect::<turso_core::Result<Vec<_>>>()?;
            for RelationName { namespace, name } in *relations {
                // A relation without a class row has no list to store the
                // privileges in. Only a superuser uses the engine's own
                // tables, so a GRANT or REVOKE on one would claim a change it
                // does not make, and is refused. Every role reads the catalog
                // relations, such as pg_class, so a GRANT on one changes nothing,
                // but a REVOKE would leave every role reading it, and is
                // refused too.
                let Some(class) = class_catalog(schema)
                    .and_then(|catalog| catalog.get_by_name(*namespace, name))
                    .filter(|class| !class.relnamespace.is_root())
                else {
                    // Public catalogs already grant SELECT to every role,
                    // whether their rows are stored or virtual.
                    if namespace.is_root()
                        && (crate::catalog_table::is_catalog_table(name)
                            || name.eq_ignore_ascii_case("pg_class"))
                    {
                        if !revoke
                            && column_privileges.is_empty()
                            && relation_privileges
                                .iter()
                                .all(|p| *p == ast::Privilege::Select)
                        {
                            continue;
                        }
                        return Err(not_supported(format!(
                            "{statement} on system catalog {name}"
                        )));
                    }
                    if schema.get_btree_table(*namespace, name).is_some() {
                        return Err(not_supported(format!(
                            "{statement} on internal table {name}"
                        )));
                    }
                    if *revoke {
                        return Err(not_supported(format!(
                            "REVOKE on system catalog {}",
                            catalog_view_name(name)
                        )));
                    }
                    continue;
                };
                // `ON TABLE` may name a sequence, so USAGE is refused here,
                // for a relation that is not one, as in PostgreSQL.
                if class.relkind != ClassKind::Sequence
                    && relation_privileges.contains(&ast::Privilege::Usage)
                {
                    return Err(sqlstate_error(
                        ERRCODE_INVALID_GRANT_OPERATION,
                        "invalid privilege type USAGE for table",
                        None,
                    ));
                }
                let owner = role_oid(class.relowner);
                let default_acl = || Acl::default_for(class.relkind, owner);
                // Only the owner may grant or revoke, and a superuser or a
                // role with the owner's privileges does so as the owner. As
                // in PostgreSQL, anyone else is refused when the lists give
                // it nothing on the relation or the column, and changes
                // nothing otherwise, for want of a grant option.
                let roles = schema_roles(schema);
                let current = connection.current_role();
                let is_owner = roles.has_privileges_of(current, class.relowner);
                let current_oids = roles.oids_of_roles_used_by(current);
                let relation_acl = class.relacl.clone().unwrap_or_else(default_acl);
                // The privileges that a predefined role gives on every
                // relation count, as in PostgreSQL's `pg_class_aclmask`.
                let on_all_relations = privileges_on_all_relations(roles, current);
                let has_something_on_relation =
                    relation_acl.gives_anything_to(&current_oids) || !on_all_relations.is_empty();
                if !relation_privileges.is_empty() && !is_owner && !has_something_on_relation {
                    return Err(LimboError::PermissionDenied(Box::new(
                        PermissionDenied::privilege(Action::Read, relation_object(class)),
                    )));
                }
                let column_grants = resolve_column_grants(schema, class, &column_privileges)?;
                let mut acl = class.relacl.clone();
                let mut column_acls = class.attacls.clone();
                // As in PostgreSQL, a statement that names no privilege of
                // the relation, such as INSERT on a sequence, leaves its list
                // as it is, even when it has none yet. Otherwise a relation
                // without a list gets the owner's default one first, so a
                // REVOKE that takes nothing away still stores it.
                let named = Privileges::named_on(class.relkind, &relation_privileges);
                if !named.is_empty() {
                    let acl = acl.get_or_insert_with(default_acl);
                    // A role without the privileges of the owner changes
                    // nothing, but the default list is stored, as in
                    // PostgreSQL.
                    let grantees: &[i64] = if is_owner { &grantees } else { &[] };
                    for grantee in grantees {
                        if *revoke {
                            acl.revoke(*grantee, named, owner);
                            // As in PostgreSQL, a REVOKE on the relation
                            // takes the same privileges away from each of
                            // its columns. A GRANT on the relation leaves
                            // the columns as they are, because a check
                            // reads both lists.
                            column_acls.revoke_on_all_columns(
                                *grantee,
                                named & Privileges::COLUMN,
                                owner,
                            );
                        } else {
                            acl.grant(*grantee, named, owner);
                        }
                    }
                }
                for (column_named, columns) in &column_grants {
                    for column in columns {
                        if !is_owner {
                            // A privilege on the relation counts only when
                            // a column can have it too.
                            let has_something = relation_acl
                                .gives_any_of(&current_oids, Privileges::COLUMN)
                                || on_all_relations.intersects(Privileges::COLUMN)
                                || class
                                    .attacls
                                    .get(column)
                                    .is_some_and(|acl| acl.gives_anything_to(&current_oids));
                            if has_something {
                                continue;
                            }
                            return Err(sqlstate_error(
                                ERRCODE_INSUFFICIENT_PRIVILEGE,
                                format!(
                                    "permission denied for column \"{column}\" of relation \"{}\"",
                                    class.relname
                                ),
                                None,
                            ));
                        }
                        for grantee in &grantees {
                            if *revoke {
                                column_acls.revoke(column, *grantee, *column_named, owner);
                            } else {
                                column_acls.grant(column, *grantee, *column_named, owner);
                            }
                        }
                    }
                }
                if acl == class.relacl && column_acls == class.attacls {
                    continue;
                }
                emit_class_row_set_acls(
                    program,
                    schema,
                    &writer,
                    class,
                    (*namespace, name),
                    acl.as_ref(),
                    &column_acls,
                )?;
            }
        }
        AccessStatement::SetRowSecurity {
            namespace,
            name,
            enabled,
        } => {
            let class = user_relation_class(schema, *namespace, name)?;
            if class.relrowsecurity == *enabled {
                return Ok(());
            }
            emit_class_row_update(
                program,
                &writer,
                class,
                vec![class_change!(relrowsecurity: *enabled)],
            );
            RowSecuritySet {
                namespace: *namespace,
                name: name.to_string(),
                enabled: *enabled,
            }
            .emit(program);
        }
        AccessStatement::CreatePolicy {
            namespace,
            name,
            policy,
        } => {
            let class = user_relation_class(schema, *namespace, name)?;
            let policy_name = policy.policy_name.as_str();
            if class.relpolicies.oid_of(policy_name).is_some() {
                return Err(sqlstate_error(
                    ERRCODE_DUPLICATE_OBJECT,
                    format!("policy \"{policy_name}\" for table \"{name}\" already exists"),
                    None,
                ));
            }
            let roles = policy
                .roles
                .iter()
                .map(|role| resolve_policy_role(schema, connection, role))
                .collect::<turso_core::Result<Vec<_>>>()?;
            let mut row_policy = RowPolicy {
                name: policy_name.to_string(),
                permissive: policy.permissive,
                command: policy.command,
                roles: policies::policy_roles(roles),
                using_expr: policy.using_expr.as_deref().cloned(),
                check_expr: policy.check_expr.as_deref().cloned(),
            };
            let table = schema
                .get_table(*namespace, name)
                .expect("a user relation class has its table");
            let oid_reg = policies::emit_create_policy(
                program,
                ctx,
                class.oid,
                &mut row_policy,
                policy.using_sql.as_deref(),
                policy.check_sql.as_deref(),
            )?;
            policies::emit_new_policy_dependencies(
                program,
                ctx,
                &table,
                class,
                &row_policy,
                oid_reg,
            )?;
            PolicyCreated {
                namespace: *namespace,
                name: name.to_string(),
                policy: row_policy,
                using_sql: policy.using_sql.clone(),
                check_sql: policy.check_sql.clone(),
            }
            .emit(program, oid_reg);
        }
        AccessStatement::DropPolicy {
            namespace,
            name,
            policy_name,
            if_exists,
        } => {
            let class = class_catalog(schema)
                .and_then(|catalog| catalog.get_by_name(*namespace, name))
                .ok_or_else(|| system_catalog_permission_denied(name))?;
            let Some(policy_oid) = class.relpolicies.oid_of(policy_name) else {
                if *if_exists {
                    return Ok(());
                }
                return Err(sqlstate_error(
                    ERRCODE_UNDEFINED_OBJECT,
                    format!("policy \"{policy_name}\" for table \"{name}\" does not exist"),
                    None,
                ));
            };
            user_relation_class(schema, *namespace, name)?;
            policies::emit_drop_policy(program, schema, policy_oid)?;
            PolicyDropped {
                namespace: *namespace,
                name: name.to_string(),
                policy_name: policy_name.to_string(),
            }
            .emit(program);
        }
        AccessStatement::CreateRole { .. }
        | AccessStatement::DropRole { .. }
        | AccessStatement::GrantRole { .. }
        | AccessStatement::GrantSchemas { .. } => {
            unreachable!("statements about roles and schemas do not change a class row")
        }
    }
    Ok(())
}

/// The privileges that each of `column_privileges` names, with the columns
/// of `class` that it names them on. As in PostgreSQL, a privilege that a
/// column cannot have, such as DELETE, is refused (0LP01), and so is a
/// column that the relation does not have (42703). `ALL` is every privilege
/// that a column can have.
fn resolve_column_grants(
    schema: &Schema,
    class: &RelationClass,
    column_privileges: &[&GrantedPrivilege],
) -> turso_core::Result<Vec<(Privileges, Vec<String>)>> {
    if column_privileges.is_empty() {
        return Ok(Vec::new());
    }
    // PostgreSQL has column privileges on views, materialized views and
    // sequences too. tursopg checks them for the columns of tables only, so
    // a GRANT on a column of another relation would give nothing.
    let table = match class.relkind {
        ClassKind::Table => schema.get_btree_table(class.relnamespace, &class.relname),
        _ => None,
    };
    let Some(table) = table else {
        return Err(not_supported(format!(
            "a column privilege on \"{}\", which is not a table,",
            class.relname
        )));
    };
    column_privileges
        .iter()
        .map(|grant| {
            let named = Privileges::named_of(Privileges::COLUMN, &[grant.privilege]);
            if named.is_empty() {
                return Err(sqlstate_error(
                    ERRCODE_INVALID_GRANT_OPERATION,
                    format!("invalid privilege type {} for column", grant.privilege),
                    None,
                ));
            }
            // The lists have the name of each column as the table has it.
            let columns = grant
                .columns
                .iter()
                .map(|column| {
                    table
                        .get_column(column)
                        .map(|(_, column)| column.name.clone())
                        .ok_or_else(|| {
                            sqlstate_error(
                                ERRCODE_UNDEFINED_COLUMN,
                                format!(
                                    "column \"{column}\" of relation \"{}\" does not exist",
                                    class.relname
                                ),
                                None,
                            )
                        })
                })
                .collect::<turso_core::Result<Vec<_>>>()?;
            Ok((named, columns))
        })
        .collect()
}

/// What `pg_depend` says of a sequence that the column `owner` of
/// `namespace` owns.
fn sequence_owner(
    schema: &Schema,
    namespace: NamespaceId,
    owner: &OwnerColumn,
) -> turso_core::Result<SequenceOwner> {
    let undefined_table = || {
        sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", owner.table),
            None,
        )
    };
    let catalog = class_catalog(schema).ok_or_else(undefined_table)?;
    let class = catalog
        .get_by_name(namespace, &owner.table)
        .ok_or_else(undefined_table)?;
    let table_oid = class.oid;
    let table = schema
        .get_btree_table(namespace, &owner.table)
        .ok_or_else(undefined_table)?;
    let (position, column) = table.get_column(&owner.column).ok_or_else(|| {
        sqlstate_error(
            ERRCODE_UNDEFINED_COLUMN,
            format!(
                "column \"{}\" of relation \"{}\" does not exist",
                owner.column, owner.table
            ),
            None,
        )
    })?;
    let column_number = class.columns.number(position);
    // PostgreSQL makes the sequence of an identity column an internal part
    // of the column, and records an automatic dependency for a sequence
    // that ALTER SEQUENCE ... OWNED BY gives to a column.
    // FIXME(pg-depend): The statement of the engine does not say which of
    // the two it is. The statement that makes an identity column gives the
    // column its first sequence, so that one is the internal part. An
    // ALTER SEQUENCE ... OWNED BY statement that says so replaces this rule.
    let owns_a_sequence = catalog.owned_by(table_oid).any(|owned| {
        owned
            .relownedby
            .is_some_and(|owner| owner.column_number == column_number)
    });
    Ok(SequenceOwner {
        table_oid,
        column_number,
        kind: if column.identity.is_some() && !owns_a_sequence {
            DependencyKind::Internal
        } else {
            DependencyKind::Auto
        },
    })
}

/// The name a catalog view has in PostgreSQL: the engine names
/// `information_schema.schemata` `pg_information_schema_schemata`.
fn catalog_view_name(name: &str) -> String {
    match name.strip_prefix("pg_information_schema_") {
        Some(view) => format!("information_schema.{view}"),
        None => name.to_string(),
    }
}

/// The class row of a user relation that access-control statements may change.
fn user_relation_class<'a>(
    schema: &'a Schema,
    namespace: NamespaceId,
    name: &str,
) -> turso_core::Result<&'a RelationClass> {
    class_catalog(schema)
        .and_then(|catalog| catalog.get_by_name(namespace, name))
        .filter(|class| !class.relnamespace.is_root())
        .ok_or_else(|| system_catalog_permission_denied(name))
}

/// PostgreSQL's error for a statement that changes system catalog `name`.
fn system_catalog_permission_denied(name: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied: \"{name}\" is a system catalog"),
        None,
    )
}

/// The role a policy's TO clause names.
pub(crate) fn resolve_policy_role(
    schema: &Schema,
    connection: &Arc<Connection>,
    role: &ast::Grantee,
) -> turso_core::Result<RoleId> {
    match role {
        ast::Grantee::Public => Ok(RoleId::PUBLIC),
        ast::Grantee::Role(role) => resolve_role(schema, connection, role),
    }
}

/// The relation of `class` as a permission error names it.
fn relation_object(class: &RelationClass) -> Object {
    match class.relkind {
        ClassKind::View | ClassKind::MaterializedView => Object::View(class.relname.clone()),
        ClassKind::Sequence => Object::Sequence(class.relname.clone()),
        ClassKind::Table | ClassKind::Index | ClassKind::CompositeType => {
            Object::Table(class.relname.clone())
        }
    }
}

/// The role oid a `GRANT` stores for `grantee`, [`PUBLIC_OID`] for
/// everyone. A named role must exist.
fn resolve_grantee(
    schema: &Schema,
    connection: &Arc<Connection>,
    grantee: &ast::Grantee,
) -> turso_core::Result<i64> {
    Ok(match grantee {
        ast::Grantee::Public => PUBLIC_OID,
        ast::Grantee::Role(ast::RoleSpec::CurrentRole) => role_oid(connection.current_role()),
        ast::Grantee::Role(ast::RoleSpec::SessionUser) => role_oid(connection.session_role()),
        ast::Grantee::Role(ast::RoleSpec::Name(name)) => {
            role_oid_by_name(schema_roles(schema), name).ok_or_else(|| role_does_not_exist(name))?
        }
    })
}

/// The role `ALTER ... OWNER TO new_owner` gives relation `name` of
/// `namespace` to. A relation without a class row is the engine's.
fn resolve_new_owner(
    schema: &Schema,
    connection: &Arc<Connection>,
    namespace: NamespaceId,
    name: &str,
    new_owner: &ast::RoleSpec,
) -> turso_core::Result<RoleId> {
    user_relation_class(schema, namespace, name)?;
    resolve_role(schema, connection, new_owner)
}

/// The role that `role` names. A named role must exist.
fn resolve_role(
    schema: &Schema,
    connection: &Arc<Connection>,
    role: &ast::RoleSpec,
) -> turso_core::Result<RoleId> {
    Ok(match role {
        ast::RoleSpec::CurrentRole => connection.current_role(),
        ast::RoleSpec::SessionUser => connection.session_role(),
        ast::RoleSpec::Name(name) => engine_role_by_name(schema_roles(schema), name)
            .ok_or_else(|| role_does_not_exist(name))?,
    })
}

/// Opens the stored table of `pg_class` of the main database for writing,
/// or returns None when the database has no such table, which only happens
/// outside the frontend's own open path, such as a core-level open for
/// tests.
fn open_class_table_for_writing(
    program: &mut ProgramBuilder,
    schema: &Schema,
) -> turso_core::Result<Option<CatalogWriter>> {
    CatalogWriter::open(program, schema, catalog::<PgClass>())
}

/// Inserts the class row of a new relation under the next oid, owned by
/// `owner`, and returns the register of the oid. Engine relations get no
/// row, and no register.
fn emit_class_row_insert(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    writer: &CatalogWriter,
    new: NewRelation<'_>,
    owner: RoleId,
) -> turso_core::Result<Option<usize>> {
    let kind = new.kind.class_kind();
    if !kind.is_user_name(new.engine_name.unwrap_or(new.name)) {
        return Ok(None);
    }
    let row = writer.alloc_row_with_oid(program, ctx)?;
    let oid_reg = row.rowid;
    let values = stored_class_values(&new_class_row(&new, owner));
    for (column, value) in values.into_iter().enumerate() {
        emit_stored_value(program, value, row.column(column));
    }
    // As in heap_create_with_catalog, the row type gets its oid after the
    // relation, and reltype names it.
    if let Some(type_oid_reg) = crate::user_types::emit_new_row_type(
        program,
        ctx,
        kind,
        new.namespace,
        new.name,
        owner,
        oid_reg,
    )? {
        program.emit_insn(Insn::Copy {
            src_reg: type_oid_reg,
            dst_reg: row.column(COLUMN_RELTYPE),
            extra_amount: 0,
        });
    }
    writer.insert(program, &row);

    let index_expressions = match &new.kind {
        NewRelationKind::Index { row, .. } => row.expressions.clone(),
        _ => Arc::default(),
    };
    // The oid of the table of an index, 0 for a relation that is not an
    // index. An index, and only an index, has a row in pg_index.
    let indexed_table_reg = match &new.kind {
        NewRelationKind::Index {
            indexed_table,
            row,
            key,
            ..
        } => {
            let register = match *indexed_table {
                IndexedTable::Register(register) => register,
                IndexedTable::Oid(oid) => {
                    let register = program.alloc_register();
                    program.emit_int(oid, register);
                    register
                }
            };
            crate::indexes::emit_new_index(program, ctx.schema, oid_reg, register, row, key)?;
            register
        }
        _ => {
            let register = program.alloc_register();
            program.emit_int(0, register);
            register
        }
    };

    let engine_owner_reg = program.alloc_register();
    program.emit_insn(Insn::Integer {
        value: owner.get(),
        dest: engine_owner_reg,
    });
    ClassCreated {
        namespace: new.namespace,
        name: new.name.to_string(),
        engine_name: new.engine_name.map(str::to_string),
        kind,
        columns: ColumnNumbers::of_new_relation(new.kind.natts()),
        fields: match &new.kind {
            NewRelationKind::Composite { fields } => fields.clone(),
            _ => Arc::default(),
        },
        index_expressions,
    }
    .emit(program, oid_reg, engine_owner_reg, indexed_table_reg);
    Ok(Some(oid_reg))
}

/// The row of `pg_class` of a new relation. No GRANT has touched a new
/// relation, so `relacl` is NULL, and it has no row-level security and no
/// policies. `oid` and `reltype` are 0 here: the caller has the oid in a
/// register, and it writes the oid of the row type.
fn new_class_row(new: &NewRelation<'_>, owner: RoleId) -> PgClass<String> {
    let kind = new.kind.class_kind();
    // Views have no storage and use PostgreSQL's unknown row estimate (-1).
    // FIXME(pg-statistics): Stored relations use PostgreSQL's initial estimates.
    // Collected planner statistics should replace the estimates for stored relations.
    let (relam, relreplident, relpages, reltuples) = match kind {
        ClassKind::Table | ClassKind::MaterializedView => (2, 'd', 0, -1.0),
        ClassKind::Index => (403, 'n', 1, 0.0),
        ClassKind::Sequence => (0, 'n', 1, 1.0),
        ClassKind::View | ClassKind::CompositeType => (0, 'n', 0, -1.0),
    };
    let natts = new.kind.natts();
    let (checks, has_index) = match &new.kind {
        NewRelationKind::Table {
            checks, has_index, ..
        } => (*checks, *has_index),
        _ => (0, false),
    };
    PgClass {
        relname: new.name.to_string(),
        relnamespace: u32::try_from(namespace_oid(new.namespace))
            .expect("the oid of a schema fits an oid"),
        relowner: owner_oid(owner),
        relam,
        relpages,
        reltuples,
        relhasindex: has_index,
        relpersistence: 'p',
        relkind: relkind_letter(kind),
        relnatts: int2_count(natts),
        relchecks: int2_count(checks),
        // FIXME(pg-rewrite): A view has an INSTEAD SELECT _RETURN rule in
        // PostgreSQL. A stored rule catalog should supply relhasrules.
        relhasrules: kind == ClassKind::View,
        relispopulated: true,
        relreplident,
        ..UNSET_CLASS
    }
}

/// A row of `pg_class` with 0, false and NULL in each column, and no
/// name. Each column that [`new_class_row`] does not set has the value of
/// a relation that a statement can create: such a relation has no
/// tablespace, no TOAST table, no triggers and no partitions, and it is
/// not shared.
const UNSET_CLASS: PgClass<String> = PgClass {
    oid: 0,
    relname: String::new(),
    relnamespace: 0,
    reltype: 0,
    reloftype: 0,
    relowner: 0,
    relam: 0,
    relfilenode: 0,
    reltablespace: 0,
    relpages: 0,
    reltuples: 0.0,
    relallvisible: 0,
    relallfrozen: 0,
    reltoastrelid: 0,
    relhasindex: false,
    relisshared: false,
    relpersistence: '\0',
    relkind: '\0',
    relnatts: 0,
    relchecks: 0,
    relhasrules: false,
    relhastriggers: false,
    relhassubclass: false,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relispopulated: false,
    relreplident: '\0',
    relispartition: false,
    relrewrite: 0,
    relfrozenxid: 0,
    relminmxid: 0,
    relacl: None,
    reloptions: None,
    relpartbound: None,
};

/// `count`, a number of columns or of constraints of a relation, as the
/// int2 that `relnatts` and `relchecks` hold.
fn int2_count(count: usize) -> i16 {
    i16::try_from(count).expect("the number of columns and of constraints fits an int2")
}

/// The values of `row` in column order, in the form of the stored table.
/// The types of the fields of the row decide the form. The oid is the
/// rowid, so the record keeps NULL for it, as SQLite does for an INTEGER
/// PRIMARY KEY column.
fn stored_class_values(row: &PgClass<String>) -> Vec<Value> {
    let mut values = Vec::new();
    row.write_values(&mut PrintedRow(&mut values));
    values[COLUMN_OID] = Value::Null;
    values
}

/// A new value for one column of a class row: the position of the column
/// in `pg_class`, and the value in the form of the stored table.
/// [`class_change`] makes it from a field of [`PgClass`].
type ClassChange = (usize, Value);

/// Deletes the class row of `class`. `dropped` says which class the
/// schema state loses.
fn emit_class_row_delete(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    class: &RelationClass,
    dropped: ClassDropped,
) -> turso_core::Result<()> {
    let row = emit_find_class_row(program, writer, class);
    writer.delete(program, &row);
    dropped.emit(program);
    Ok(())
}

/// Sets `relhastriggers` of the class row of `table`, as PostgreSQL does at
/// CREATE TRIGGER.
pub(crate) fn emit_set_has_triggers(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table: &RelationClass,
) -> turso_core::Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgClass>())?;
    emit_class_row_update(
        program,
        &writer,
        table,
        vec![class_change!(relhastriggers: true)],
    );
    Ok(())
}

/// Gives the columns of `changes` of the class row of `class` their new
/// values.
fn emit_class_row_update(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    class: &RelationClass,
    changes: Vec<ClassChange>,
) {
    let row = emit_find_class_row(program, writer, class);
    let changed: Vec<usize> = changes.iter().map(|(column, _)| *column).collect();
    writer.update(program, &row, &changed, |program| {
        for (column, value) in changes {
            emit_stored_value(program, value, row.column(column));
        }
    });
}

/// Moves the cursor of `writer` to the class row of `class` and reads the
/// row. The oid of a relation is the rowid of its row. The statement fails
/// when the table has no such row.
fn emit_find_class_row(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    class: &RelationClass,
) -> RowRegs {
    let oid_reg = program.alloc_register();
    program.emit_int(class.oid, oid_reg);
    writer.seek_row(
        program,
        oid_reg,
        format!(
            "{} has no row for the relation \"{}\"",
            PgClass::NAME,
            class.relname
        ),
    )
}

/// Sets the owner of the class row of `class` to `owner`, its access
/// control list to `acl`, and the lists of its columns to `column_acls`.
fn emit_class_row_set_owner(
    program: &mut ProgramBuilder,
    schema: &Schema,
    writer: &CatalogWriter,
    class: &RelationClass,
    owner: RoleId,
    acl: Option<&Acl>,
    column_acls: &ColumnAcls,
) -> turso_core::Result<()> {
    let owner_reg = program.alloc_register();
    program.emit_insn(Insn::Integer {
        value: owner.get(),
        dest: owner_reg,
    });
    emit_class_row_update(
        program,
        writer,
        class,
        vec![
            class_change!(relowner: owner_oid(owner)),
            acl_change(displayed_acl(schema, acl)),
        ],
    );
    emit_column_acl_rows(program, schema, class, column_acls)?;
    let acl_reg = emit_acl(program, acl);
    let column_acls_reg = emit_column_acls(program, column_acls);
    OwnerSet { oid: class.oid }.emit(program, owner_reg, acl_reg, column_acls_reg);
    Ok(())
}

/// Sets the access control list of the class row of `class`, the relation
/// that the schema calls `name` in `namespace`, to `acl`, and the lists of
/// its columns to `column_acls`.
fn emit_class_row_set_acls(
    program: &mut ProgramBuilder,
    schema: &Schema,
    writer: &CatalogWriter,
    class: &RelationClass,
    (namespace, name): (NamespaceId, &str),
    acl: Option<&Acl>,
    column_acls: &ColumnAcls,
) -> turso_core::Result<()> {
    if acl != class.relacl.as_ref() {
        emit_class_row_update(
            program,
            writer,
            class,
            vec![acl_change(displayed_acl(schema, acl))],
        );
    }
    emit_column_acl_rows(program, schema, class, column_acls)?;
    emit_acls_set(program, (namespace, name), acl, column_acls);
    Ok(())
}

/// Gives the schema state the access control list `acl` and the lists
/// `column_acls` of the columns of the relation that the schema calls
/// `name` in `namespace`.
fn emit_acls_set(
    program: &mut ProgramBuilder,
    (namespace, name): (NamespaceId, &str),
    acl: Option<&Acl>,
    column_acls: &ColumnAcls,
) {
    let acl_reg = emit_acl(program, acl);
    let column_acls_reg = emit_column_acls(program, column_acls);
    AclsSet {
        namespace,
        name: name.to_string(),
    }
    .emit(program, acl_reg, column_acls_reg);
}

/// The change that gives `relacl` the text `acl`, or NULL for no list.
fn acl_change(acl: Option<String>) -> ClassChange {
    // The struct of the catalog holds only the lists of the built-in rows,
    // so the text of the list is the value.
    (COLUMN_RELACL, acl.map_or(Value::Null, Value::build_text))
}

/// `relowner` of a relation that `owner` owns.
fn owner_oid(owner: RoleId) -> u32 {
    u32::try_from(role_oid(owner)).expect("the oid of a role fits an oid")
}

/// `acl` as `relacl` stores it, which is the text that it shows: the
/// catalog shows the stored rows as they are, so the list has role names.
/// A role cannot be renamed, and a role that a list names cannot be
/// dropped, so a name always names the same role. NULL for no list.
fn displayed_acl(schema: &Schema, acl: Option<&Acl>) -> Option<String> {
    acl.map(|acl| {
        acl.display_text(&|oid| {
            crate::catalog::role_name_by_oid(schema_roles(schema), oid)
                .unwrap_or_else(|| oid.to_string())
        })
    })
}

/// Writes `attacl` of the rows of `pg_attribute` of the columns of
/// `class` whose list in `column_acls` is not the one that the column has.
/// `attacl` has role names, as `relacl` has, see [`displayed_acl`].
fn emit_column_acl_rows(
    program: &mut ProgramBuilder,
    schema: &Schema,
    class: &RelationClass,
    column_acls: &ColumnAcls,
) -> turso_core::Result<()> {
    let columns: BTreeSet<&str> = class
        .attacls
        .iter()
        .chain(column_acls.iter())
        .map(|(column, _)| column)
        .collect();
    let changes = columns
        .into_iter()
        .filter(|column| class.attacls.get(column) != column_acls.get(column))
        .map(|column| attributes::acl_set(column, displayed_acl(schema, column_acls.get(column))))
        .collect();
    attributes::emit_update_attributes(program, schema, class.oid, changes)
}

/// A class row that the statement inserted.
#[derive(Debug)]
struct ClassCreated {
    namespace: NamespaceId,
    name: String,
    engine_name: Option<String>,
    kind: ClassKind,
    /// The numbers of the columns of the new relation.
    columns: ColumnNumbers,
    /// The fields of a new composite type.
    fields: Arc<[attributes::Attribute]>,
    /// The expressions of a new index.
    index_expressions: Arc<IndexExpressions>,
}

impl ClassCreated {
    /// `oid_reg` holds the oid the row was stored under, `owner_reg` its
    /// `relowner` and `indexed_table_reg` its `relindrelid`.
    fn emit(
        self,
        program: &mut ProgramBuilder,
        oid_reg: usize,
        owner_reg: usize,
        indexed_table_reg: usize,
    ) {
        emit_catalog_apply(program, self, vec![oid_reg, owner_reg, indexed_table_reg]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, values: &[Value]) -> turso_core::Result<()> {
        let [oid, owner, indexed_table] = values else {
            return Err(LimboError::InternalError(
                "a created relation carries its oid, owner and indexed table".to_string(),
            ));
        };
        classes.add(RelationClass {
            oid: read_back_integer(oid)?,
            relname: self.name.clone(),
            engine_name: self.engine_name.clone(),
            relindrelid: read_back_integer(indexed_table)?,
            index_expressions: self.index_expressions.clone(),
            columns: self.columns.clone(),
            fields: self.fields.clone(),
            relnamespace: self.namespace,
            relkind: self.kind,
            relowner: read_back_role(owner)?,
            relownedby: None,
            relacl: None,
            attacls: ColumnAcls::default(),
            relrowsecurity: false,
            relpolicies: TablePolicies::default(),
            reltriggers: TableTriggers::default(),
            relhastriggers: false,
        });
        Ok(())
    }
}

/// A class row that the statement deleted.
#[derive(Debug)]
enum ClassDropped {
    EngineName {
        namespace: NamespaceId,
        name: String,
    },
    Oid(i64),
    RowidPrimaryKeyIndexOf {
        table_oid: i64,
    },
}

impl ClassDropped {
    fn emit(self, program: &mut ProgramBuilder) {
        emit_catalog_apply(program, self, vec![]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, _values: &[Value]) -> turso_core::Result<()> {
        match self {
            Self::EngineName { namespace, name } => {
                classes.remove(*namespace, name);
            }
            Self::Oid(oid) => {
                classes.remove_by_oid(*oid);
            }
            Self::RowidPrimaryKeyIndexOf { table_oid } => {
                let oid = classes
                    .indexes_of(*table_oid)
                    .find(|class| class.engine_name.is_none())
                    .map(|class| class.oid);
                if let Some(oid) = oid {
                    classes.remove_by_oid(oid);
                }
            }
        }
        Ok(())
    }
}

/// A class row whose `relname` and engine name the statement changed.
#[derive(Debug)]
struct ClassRenamed {
    namespace: NamespaceId,
    old_name: String,
    new_name: String,
}

impl ClassRenamed {
    fn emit(self, program: &mut ProgramBuilder) {
        emit_catalog_apply(program, self, vec![]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, _values: &[Value]) -> turso_core::Result<()> {
        if let Some(mut class) = classes.remove(self.namespace, &self.old_name) {
            class.relname.clone_from(&self.new_name);
            class.engine_name = Some(self.new_name.clone());
            class.reltriggers = class.reltriggers.renamed_table(&self.new_name);
            classes.add(class);
        }
        Ok(())
    }
}

/// A sequence whose row in `pg_depend` the statement set to `owner`, or
/// deleted for no column.
#[derive(Debug)]
struct OwnerColumnSet {
    namespace: NamespaceId,
    name: String,
    owner: Option<SequenceOwner>,
}

impl OwnerColumnSet {
    fn emit(self, program: &mut ProgramBuilder) {
        emit_catalog_apply(program, self, vec![]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, _values: &[Value]) -> turso_core::Result<()> {
        if let Some(class) = classes.get_mut_by_name(self.namespace, &self.name) {
            class.relownedby = self.owner;
        }
        Ok(())
    }
}

/// The numbers of the columns of the table with the oid `oid` after the
/// statement, which adds or drops a column.
#[derive(Debug)]
struct ColumnsSet {
    oid: i64,
    columns: ColumnNumbers,
}

impl ColumnsSet {
    fn apply_to(&self, classes: &mut ClassCatalog, _values: &[Value]) -> turso_core::Result<()> {
        if let Some(class) = classes.by_oid.get_mut(&self.oid) {
            class.columns = self.columns.clone();
        }
        Ok(())
    }
}

/// A class row whose `relowner`, `relacl` and column lists the statement
/// set.
#[derive(Debug)]
struct OwnerSet {
    oid: i64,
}

impl OwnerSet {
    /// `owner_reg` holds the new `relowner`, `acl_reg` the new `relacl` and
    /// `column_acls_reg` the new lists of the columns.
    fn emit(
        self,
        program: &mut ProgramBuilder,
        owner_reg: usize,
        acl_reg: usize,
        column_acls_reg: usize,
    ) {
        emit_catalog_apply(program, self, vec![owner_reg, acl_reg, column_acls_reg]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, values: &[Value]) -> turso_core::Result<()> {
        let [owner, acl, column_acls] = values else {
            return Err(LimboError::InternalError(
                "an owner change carries the new owner and the lists it leaves".to_string(),
            ));
        };
        if let Some(class) = classes.by_oid.get_mut(&self.oid) {
            class.relowner = read_back_role(owner)?;
            class.relacl = read_back_acl(acl)?;
            class.attacls = read_back_column_acls(column_acls)?;
        }
        Ok(())
    }
}

/// A class row whose `relacl` and column lists the statement set.
#[derive(Debug)]
struct AclsSet {
    namespace: NamespaceId,
    name: String,
}

impl AclsSet {
    /// `acl_reg` holds the new `relacl`, and `column_acls_reg` the new
    /// lists of the columns.
    fn emit(self, program: &mut ProgramBuilder, acl_reg: usize, column_acls_reg: usize) {
        emit_catalog_apply(program, self, vec![acl_reg, column_acls_reg]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, values: &[Value]) -> turso_core::Result<()> {
        let [acl, column_acls] = values else {
            return Err(LimboError::InternalError(
                "a grant carries the lists it leaves".to_string(),
            ));
        };
        if let Some(class) = classes.get_mut_by_name(self.namespace, &self.name) {
            class.relacl = read_back_acl(acl)?;
            class.attacls = read_back_column_acls(column_acls)?;
        }
        Ok(())
    }
}

/// A class row whose `relrowsecurity` the statement set to `enabled`.
#[derive(Debug)]
struct RowSecuritySet {
    namespace: NamespaceId,
    name: String,
    enabled: bool,
}

impl RowSecuritySet {
    fn emit(self, program: &mut ProgramBuilder) {
        emit_catalog_apply(program, self, vec![]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, _values: &[Value]) -> turso_core::Result<()> {
        if let Some(class) = classes.get_mut_by_name(self.namespace, &self.name) {
            class.relrowsecurity = self.enabled;
        }
        Ok(())
    }
}

/// A policy that the statement created on the table `name` of `namespace`.
#[derive(Debug)]
struct PolicyCreated {
    namespace: NamespaceId,
    name: String,
    policy: RowPolicy,
    using_sql: Option<String>,
    check_sql: Option<String>,
}

impl PolicyCreated {
    /// `oid_reg` holds the oid that the row of the policy was stored under.
    fn emit(self, program: &mut ProgramBuilder, oid_reg: usize) {
        emit_catalog_apply(program, self, vec![oid_reg]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, values: &[Value]) -> turso_core::Result<()> {
        let [oid] = values else {
            return Err(LimboError::InternalError(
                "a created policy carries its oid".to_string(),
            ));
        };
        let oid = read_back_integer(oid)?;
        if let Some(class) = classes.get_mut_by_name(self.namespace, &self.name) {
            class.relpolicies.push(
                PolicyDetails {
                    oid,
                    using_sql: self.using_sql.clone(),
                    check_sql: self.check_sql.clone(),
                },
                self.policy.clone(),
            );
        }
        Ok(())
    }
}

/// A policy of the table `name` of `namespace` that the statement dropped.
#[derive(Debug)]
struct PolicyDropped {
    namespace: NamespaceId,
    name: String,
    policy_name: String,
}

impl PolicyDropped {
    fn emit(self, program: &mut ProgramBuilder) {
        emit_catalog_apply(program, self, vec![]);
    }

    fn apply_to(&self, classes: &mut ClassCatalog, _values: &[Value]) -> turso_core::Result<()> {
        if let Some(class) = classes.get_mut_by_name(self.namespace, &self.name) {
            class.relpolicies.remove(&self.policy_name);
        }
        Ok(())
    }
}

macro_rules! apply_to_class_catalog {
    ($($change:ty),* $(,)?) => {
        $(
            impl CatalogApply for $change {
                fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
                    change_schema_state(schema, |state| {
                        self.apply_to(Arc::make_mut(&mut state.classes), values)
                    })
                }
            }
        )*
    };
}

apply_to_class_catalog!(
    ClassCreated,
    ClassDropped,
    ClassRenamed,
    OwnerColumnSet,
    ColumnsSet,
    OwnerSet,
    AclsSet,
    RowSecuritySet,
    PolicyCreated,
    PolicyDropped,
);

/// A role id that the emitted instruction read back from a register.
fn read_back_role(value: &Value) -> turso_core::Result<RoleId> {
    let id = read_back_integer(value)?;
    stored_role_id(id).ok_or_else(|| {
        LimboError::InternalError(format!(
            "the relation change read back {id} where a role id was written"
        ))
    })
}

/// An integer the emitted instruction read back from a register.
fn read_back_integer(value: &Value) -> turso_core::Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(value)) => Ok(*value),
        other => Err(LimboError::InternalError(format!(
            "the relation change read back {other:?} where an integer was written"
        ))),
    }
}

/// An access control list, or NULL, that the emitted instruction read back
/// from a register.
fn read_back_acl(value: &Value) -> turso_core::Result<Option<Acl>> {
    match value {
        Value::Null => Ok(None),
        Value::Text(text) => Acl::parse(text.as_str()).map(Some).ok_or_else(|| {
            LimboError::InternalError(format!(
                "the relation change read back an invalid access control list {text:?}"
            ))
        }),
        other => Err(LimboError::InternalError(format!(
            "the relation change read back {other:?} where an access control list was written"
        ))),
    }
}

/// The access control lists of the columns of a relation, or NULL for
/// none, that the emitted instruction read back from a register.
fn read_back_column_acls(value: &Value) -> turso_core::Result<ColumnAcls> {
    match value {
        Value::Null => Ok(ColumnAcls::default()),
        Value::Text(text) => ColumnAcls::parse(text.as_str()).ok_or_else(|| {
            LimboError::InternalError(format!(
                "the relation change read back invalid column access control lists {text:?}"
            ))
        }),
        other => Err(LimboError::InternalError(format!(
            "the relation change read back {other:?} where column access control lists were \
             written"
        ))),
    }
}

/// Puts `acl` in the form with role oids, or NULL for none, in a new
/// register. The change of the schema state reads it back.
fn emit_acl(program: &mut ProgramBuilder, acl: Option<&Acl>) -> usize {
    match acl {
        Some(acl) => program.emit_string8_new_reg(acl.stored_text()),
        None => {
            let acl_reg = program.alloc_register();
            program.emit_insn(Insn::Null {
                dest: acl_reg,
                dest_end: None,
            });
            acl_reg
        }
    }
}

/// Puts `column_acls` in their stored form, or NULL when no column has a
/// list, in a new register. The change of the schema state reads it back.
fn emit_column_acls(program: &mut ProgramBuilder, column_acls: &ColumnAcls) -> usize {
    if column_acls.is_empty() {
        let acls_reg = program.alloc_register();
        program.emit_insn(Insn::Null {
            dest: acls_reg,
            dest_end: None,
        });
        return acls_reg;
    }
    program.emit_string8_new_reg(column_acls.stored_text())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE_OID: i64 = FIRST_NORMAL_OBJECT_ID;
    const SEQUENCE_OID: i64 = FIRST_NORMAL_OBJECT_ID + 1;
    const ALICE: i64 = 7;
    const BOB: i64 = 8;

    #[test]
    fn class_created_adds_a_row_with_the_oid_and_owner_it_reads_back() {
        let classes = table_and_sequence();

        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert_eq!(table.oid, TABLE_OID);
        assert_eq!(table.relkind, ClassKind::Table);
        assert_eq!(table.relowner, RoleId::from_stored(ALICE));
        assert_eq!(table.relownedby, None);
        assert_eq!(table.relacl, None);
        assert!(!table.relrowsecurity);
    }

    #[test]
    fn class_created_refuses_values_that_are_not_an_oid_an_owner_and_a_table() {
        let created = ClassCreated {
            namespace: NamespaceId::ROOT,
            name: "t".to_string(),
            engine_name: Some("t".to_string()),
            kind: ClassKind::Table,
            columns: ColumnNumbers::of_new_relation(2),
            fields: Arc::default(),
            index_expressions: Arc::default(),
        };
        let mut classes = ClassCatalog::default();

        let missing_owner = created.apply_to(&mut classes, &[Value::from_i64(TABLE_OID)]);
        let text_oid = created.apply_to(
            &mut classes,
            &[
                Value::build_text("t"),
                Value::from_i64(ALICE),
                Value::from_i64(0),
            ],
        );

        assert!(matches!(missing_owner, Err(LimboError::InternalError(_))));
        assert!(matches!(text_oid, Err(LimboError::InternalError(_))));
        assert_eq!(classes.classes().count(), 0);
    }

    #[test]
    fn class_renamed_keeps_the_oid_under_the_new_name() {
        let mut classes = table_and_sequence();

        ClassRenamed {
            namespace: NamespaceId::ROOT,
            old_name: "t".to_string(),
            new_name: "u".to_string(),
        }
        .apply_to(&mut classes, &[])
        .unwrap();

        assert!(classes.get_by_name(NamespaceId::ROOT, "t").is_none());
        let renamed = classes.get_by_name(NamespaceId::ROOT, "u").unwrap();
        assert_eq!(renamed.oid, TABLE_OID);
        assert_eq!(renamed.relname, "u");
    }

    #[test]
    fn class_dropped_removes_the_row() {
        let mut classes = table_and_sequence();

        ClassDropped::EngineName {
            namespace: NamespaceId::ROOT,
            name: "t".to_string(),
        }
        .apply_to(&mut classes, &[])
        .unwrap();

        assert!(classes.get_by_name(NamespaceId::ROOT, "t").is_none());
        assert!(classes.get_by_name(NamespaceId::ROOT, "s").is_some());
    }

    #[test]
    fn owner_column_changes_follow_the_statements() {
        let mut classes = table_and_sequence();
        let owned_by = |owner| OwnerColumnSet {
            namespace: NamespaceId::ROOT,
            name: "s".to_string(),
            owner,
        };
        let owner = |column_number| SequenceOwner {
            table_oid: TABLE_OID,
            column_number: AttrNumber::from_stored(column_number).unwrap(),
            kind: DependencyKind::Auto,
        };
        let owner_of_sequence = |classes: &ClassCatalog| {
            let sequence = classes.get_by_name(NamespaceId::ROOT, "s").unwrap();
            sequence.relownedby
        };

        owned_by(Some(owner(3)))
            .apply_to(&mut classes, &[])
            .unwrap();
        assert_eq!(owner_of_sequence(&classes), Some(owner(3)));
        let owned: Vec<&str> = classes
            .owned_by(TABLE_OID)
            .map(|class| class.relname.as_str())
            .collect();
        assert_eq!(owned, ["s"]);

        owned_by(None).apply_to(&mut classes, &[]).unwrap();
        assert_eq!(owner_of_sequence(&classes), None);
        assert_eq!(classes.owned_by(TABLE_OID).count(), 0);
    }

    #[test]
    fn owner_set_reads_back_the_owner_and_the_access_control_list() {
        let mut classes = table_and_sequence();
        let acl = Acl::default_for(ClassKind::Table, role_oid(RoleId::from_stored(BOB)));
        let owner_set = OwnerSet { oid: TABLE_OID };

        let mut column_acls = ColumnAcls::default();
        column_acls.grant(
            "a",
            PUBLIC_OID,
            Privileges::SELECT,
            role_oid(RoleId::from_stored(BOB)),
        );

        owner_set
            .apply_to(
                &mut classes,
                &[
                    Value::from_i64(BOB),
                    Value::build_text(acl.stored_text()),
                    Value::build_text(column_acls.stored_text()),
                ],
            )
            .unwrap();
        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert_eq!(table.relowner, RoleId::from_stored(BOB));
        assert_eq!(table.relacl.as_ref(), Some(&acl));
        assert_eq!(table.attacls, column_acls);

        owner_set
            .apply_to(
                &mut classes,
                &[Value::from_i64(ALICE), Value::Null, Value::Null],
            )
            .unwrap();
        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert_eq!(table.relowner, RoleId::from_stored(ALICE));
        assert_eq!(table.relacl, None);
        assert!(table.attacls.is_empty());

        let only_owner = owner_set.apply_to(&mut classes, &[Value::from_i64(BOB)]);
        assert!(matches!(only_owner, Err(LimboError::InternalError(_))));
    }

    #[test]
    fn acls_set_reads_back_the_access_control_lists() {
        let mut classes = table_and_sequence();
        let owner = role_oid(RoleId::from_stored(ALICE));
        let acl = Acl::default_for(ClassKind::Table, owner);
        let mut column_acls = ColumnAcls::default();
        column_acls.grant("a", PUBLIC_OID, Privileges::SELECT, owner);
        let acl_set = AclsSet {
            namespace: NamespaceId::ROOT,
            name: "t".to_string(),
        };

        acl_set
            .apply_to(
                &mut classes,
                &[
                    Value::build_text(acl.stored_text()),
                    Value::build_text(column_acls.stored_text()),
                ],
            )
            .unwrap();
        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert_eq!(table.relacl.as_ref(), Some(&acl));
        assert_eq!(table.attacls, column_acls);

        acl_set
            .apply_to(&mut classes, &[Value::Null, Value::Null])
            .unwrap();
        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert_eq!(table.relacl, None);
        assert!(table.attacls.is_empty());

        let not_a_list = acl_set.apply_to(&mut classes, &[Value::from_i64(1), Value::Null]);
        assert!(matches!(not_a_list, Err(LimboError::InternalError(_))));
    }

    #[test]
    fn row_security_set_changes_only_the_named_table() {
        let mut classes = table_and_sequence();

        RowSecuritySet {
            namespace: NamespaceId::ROOT,
            name: "t".to_string(),
            enabled: true,
        }
        .apply_to(&mut classes, &[])
        .unwrap();

        assert!(
            classes
                .get_by_name(NamespaceId::ROOT, "t")
                .unwrap()
                .relrowsecurity
        );
        assert!(
            !classes
                .get_by_name(NamespaceId::ROOT, "s")
                .unwrap()
                .relrowsecurity
        );
    }

    #[test]
    fn a_created_policy_has_the_oid_it_reads_back_and_a_dropped_one_is_gone() {
        let mut classes = table_and_sequence();
        let created = PolicyCreated {
            namespace: NamespaceId::ROOT,
            name: "t".to_string(),
            policy: RowPolicy {
                name: "p".to_string(),
                permissive: true,
                command: ast::PolicyCommand::All,
                roles: vec![RoleId::PUBLIC],
                using_expr: None,
                check_expr: None,
            },
            using_sql: None,
            check_sql: None,
        };

        created
            .apply_to(&mut classes, &[Value::from_i64(20000)])
            .unwrap();
        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert_eq!(table.relpolicies.oid_of("p"), Some(20000));

        let not_an_oid = created.apply_to(&mut classes, &[Value::build_text("?")]);
        let no_value = created.apply_to(&mut classes, &[]);
        assert!(matches!(not_an_oid, Err(LimboError::InternalError(_))));
        assert!(matches!(no_value, Err(LimboError::InternalError(_))));

        PolicyDropped {
            namespace: NamespaceId::ROOT,
            name: "t".to_string(),
            policy_name: "p".to_string(),
        }
        .apply_to(&mut classes, &[])
        .unwrap();
        let table = classes.get_by_name(NamespaceId::ROOT, "t").unwrap();
        assert!(table.relpolicies.is_empty());
    }

    #[test]
    fn a_change_to_a_relation_without_a_row_does_nothing() {
        let mut classes = table_and_sequence();

        RowSecuritySet {
            namespace: NamespaceId::ROOT,
            name: "missing".to_string(),
            enabled: true,
        }
        .apply_to(&mut classes, &[])
        .unwrap();
        AclsSet {
            namespace: NamespaceId::ROOT,
            name: "missing".to_string(),
        }
        .apply_to(&mut classes, &[Value::Null, Value::Null])
        .unwrap();

        assert_eq!(classes.classes().count(), 2);
    }

    /// Table `t` and sequence `s`, both owned by `ALICE`.
    fn table_and_sequence() -> ClassCatalog {
        let mut classes = ClassCatalog::default();
        for (name, kind, oid) in [
            ("t", ClassKind::Table, TABLE_OID),
            ("s", ClassKind::Sequence, SEQUENCE_OID),
        ] {
            ClassCreated {
                namespace: NamespaceId::ROOT,
                name: name.to_string(),
                engine_name: Some(name.to_string()),
                kind,
                columns: ColumnNumbers::default(),
                fields: Arc::default(),
                index_expressions: Arc::default(),
            }
            .apply_to(
                &mut classes,
                &[
                    Value::from_i64(oid),
                    Value::from_i64(ALICE),
                    Value::from_i64(0),
                ],
            )
            .unwrap();
        }
        classes
    }
}
