//! The types that users make: the rows of `pg_type` and `pg_enum` that
//! CREATE TYPE ... AS ENUM writes and DROP TYPE deletes.
//!
//! The rows are in the stored tables of the catalogs (see
//! [`crate::catalog_table`]). The engine gives the frontend the source text
//! of the statement ([`turso_core::DialectCatalog`]), and the frontend
//! reads the statement again here, checks it, and emits the bytecode that
//! writes the rows. [`TypeCatalog`] holds the same rows in memory, in the
//! schema state of [`crate::schema_state`], so that the typer and the
//! functions of the types find them. It is loaded from the stored rows,
//! and each statement that writes rows changes it with a
//! [`CatalogApply`], so a rollback undoes it with the rows.
//!
//! An enum is written as `DefineEnum` of PostgreSQL's `typecmds.c` writes
//! it: the oid of the array type first, then the oid of the type, then an
//! even oid for each label (`EnumValuesCreate` of `pg_enum.c`). The row of
//! the type comes before the rows of the labels, and the row of the array
//! type last.
//!
//! CREATE DOMAIN writes the rows of the domain and its array type as
//! `DefineDomain` does, and a row of [`DOMAIN_CONSTRAINTS_TABLE`] for each
//! NOT NULL and CHECK constraint, in the order of the statement. pg_constraint
//! shows these rows. A CHECK constraint is stored as PostgreSQL text, which
//! only the PostgreSQL parser reads ([`domain_constraints`]).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::functions::{EnumType, Session as _};
use crate::typing::{Builtins, Catalog as _, Oid, TypeRow, Typer};
use turso_core::dialect::SchemaStateRow;
use turso_core::namespace::NamespaceId;
use turso_core::schema::{is_user_relation_name, RelationKind, Schema, Table};
use turso_core::security::roles::RoleId;
use turso_core::{
    CatalogApply, CmdContext, Connection, Insn, LimboError, Numeric, ProgramBuilder, Value,
    MAIN_DB_ID,
};
use turso_pg_catalog::errcodes::{
    ERRCODE_DATATYPE_MISMATCH, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, ERRCODE_DUPLICATE_OBJECT,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_NAME,
    ERRCODE_INVALID_OBJECT_DEFINITION, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_READ_ONLY_SQL_TRANSACTION, ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_catalog::{CatalogTable, PgEnum, PgType, PG_CATALOG_NAMESPACE, PG_PROC};
use turso_pg_parser::type_stmt::{parse_type_statement, PgDomainElement, PgTypeName, PgTypeStmt};

use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, RowRegs};
use crate::classes::{ClassCatalog, FIRST_NORMAL_OBJECT_ID};
use crate::error::{sql_parse_error, sqlstate_error};
use crate::namespace::acl::lookup_explicit_namespace;
use crate::namespace::namespace_oid;
use crate::oids::emit_allocate_oid;
use crate::schema_init::TableInit;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state, SchemaState};

/// `NAMEDATALEN - 1`: the most bytes of a name, and of an enum label.
const MAX_NAME_BYTES: usize = 63;

/// The columns of pg_type that [`schema_state_types_query`] reads: all
/// but the last three, which hold NULL for each type that a statement can
/// make.
const STORED_TYPE_COLUMNS: usize = 29;

/// The names of the [`STORED_TYPE_COLUMNS`] columns, in the order of the
/// table.
const STORED_TYPE_COLUMN_NAMES: &str = "oid, typname, typnamespace, typowner, typlen, \
    typbyval, typtype, typcategory, typispreferred, typisdefined, typdelim, typrelid, \
    typsubscript, typelem, typarray, typinput, typoutput, typreceive, typsend, typmodin, \
    typmodout, typanalyze, typalign, typstorage, typnotnull, typbasetype, typtypmod, \
    typndims, typcollation";

/// The positions of the columns of pg_type and pg_enum that the code
/// writes from registers. `oid` is at 0 in both.
const TYPNAME_COLUMN: usize = 1;
const TYPOWNER_COLUMN: usize = 3;
const TYPRELID_COLUMN: usize = 11;
const TYPELEM_COLUMN: usize = 13;
const TYPARRAY_COLUMN: usize = 14;
const ENUMTYPID_COLUMN: usize = 1;
const ENUMSORTORDER_COLUMN: usize = 2;
const ENUMLABEL_COLUMN: usize = 3;

/// The table of the NOT NULL and CHECK constraints of domains: the rows of
/// pg_constraint whose `contypid` is a domain. `contype` is `n` or `c`, and
/// `consrc` is the text of the condition of a CHECK constraint (see
/// [`turso_pg_parser::type_stmt::domain_check`]). The namespace of a
/// constraint is the namespace of its domain.
// FIXME(pg-catalog): pg_constraint is computed from the tables of the
// engine, and holds no stored rows. A stored pg_constraint, with the
// expression tree of each check in conbin, would replace this table.
pub(crate) const DOMAIN_CONSTRAINTS_TABLE: &str = "__turso_internal_pg_domain_constraints";

pub(crate) const TABLE_INIT: TableInit = TableInit {
    table: DOMAIN_CONSTRAINTS_TABLE,
    statements: &["CREATE TABLE __turso_internal_pg_domain_constraints (\
         oid INTEGER PRIMARY KEY, contypid INTEGER NOT NULL, conname TEXT NOT NULL, \
         contype TEXT NOT NULL, consrc TEXT)"],
};

/// The positions of the columns of [`DOMAIN_CONSTRAINTS_TABLE`] that the
/// code writes. `oid` is at 0.
const CONTYPID_COLUMN: usize = 1;
const CONNAME_COLUMN: usize = 2;
const CONTYPE_COLUMN: usize = 3;
const CONSRC_COLUMN: usize = 4;

/// The query that reads the rows of [`DOMAIN_CONSTRAINTS_TABLE`] for the
/// frontend's schema state, or None when the database does not have it.
pub(crate) fn schema_state_domain_constraints_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, DOMAIN_CONSTRAINTS_TABLE)
        .then(|| {
            format!(
                "SELECT oid, contypid, conname, contype, consrc FROM {DOMAIN_CONSTRAINTS_TABLE}"
            )
        })
}

/// The query that reads the rows of pg_type for the frontend's schema
/// state, or None when the database has no stored pg_type.
pub(crate) fn schema_state_types_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgType::NAME)
        .then(|| format!("SELECT {STORED_TYPE_COLUMN_NAMES} FROM {}", PgType::NAME))
}

/// The query that reads the rows of pg_enum for the frontend's schema
/// state, or None when the database has no stored pg_enum.
pub(crate) fn schema_state_enums_query(schema: &Schema) -> Option<String> {
    schema.has_table(NamespaceId::ROOT, PgEnum::NAME).then(|| {
        format!(
            "SELECT oid, enumtypid, enumsortorder, enumlabel FROM {}",
            PgEnum::NAME
        )
    })
}

/// The types of users of a database, with the labels of each enum.
#[derive(Debug, Clone, Default)]
pub(crate) struct TypeCatalog {
    by_oid: BTreeMap<Oid, StoredType>,
    oids_by_name: HashMap<(Oid, String), Oid>,
    /// The row type of each relation that has one, by `typrelid`.
    oids_by_relation: HashMap<Oid, Oid>,
    /// The labels of each enum, in the order of `enumsortorder`.
    labels: HashMap<Oid, Vec<EnumLabel>>,
    /// The enum of each label oid.
    label_types: HashMap<Oid, Oid>,
    /// The constraints of each domain, in the order of their names.
    domain_constraints: HashMap<Oid, Vec<DomainConstraint>>,
}

/// A NOT NULL or CHECK constraint of a domain: a row of
/// [`DOMAIN_CONSTRAINTS_TABLE`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DomainConstraint {
    pub(crate) oid: Oid,
    pub(crate) name: String,
    /// The text of the condition of a CHECK constraint. None for the NOT
    /// NULL constraint.
    pub(crate) check: Option<String>,
}

/// A row of pg_enum.
#[derive(Debug, Clone, PartialEq)]
struct EnumLabel {
    oid: Oid,
    sort_order: f32,
    label: String,
}

impl TypeCatalog {
    /// The catalog of the rows that [`schema_state_types_query`],
    /// [`schema_state_enums_query`] and
    /// [`schema_state_domain_constraints_query`] read. Stored rows are input
    /// from disk, so an invalid row is corruption.
    pub(crate) fn new(
        types: &[Vec<Value>],
        labels: &[Vec<Value>],
        constraints: &[Vec<Value>],
    ) -> turso_core::Result<Self> {
        let mut catalog = Self::default();
        for row in types {
            catalog.add_type(StoredType::from_row(row)?)?;
        }
        for row in labels {
            let (type_oid, label) = label_from_row(row)?;
            catalog.add_label(type_oid, label)?;
        }
        for row in constraints {
            let (domain, constraint) = domain_constraint_from_row(row)?;
            catalog.add_domain_constraint(domain, constraint)?;
        }
        Ok(catalog)
    }

    /// The catalog with the changes of `rows`: the rows of pg_type, of
    /// pg_enum and of [`DOMAIN_CONSTRAINTS_TABLE`] that a transaction of the
    /// logical log wrote or deleted, in the order of the transaction. A row
    /// of another table changes nothing. The rows are input from disk, so
    /// an invalid row is corruption.
    pub(crate) fn with_changed_rows(&self, rows: &[SchemaStateRow]) -> turso_core::Result<Self> {
        let mut types = self.by_oid.clone();
        let mut labels = BTreeMap::new();
        for (type_oid, labels_of_type) in &self.labels {
            for label in labels_of_type {
                labels.insert(label.oid, (*type_oid, label.clone()));
            }
        }
        let mut constraints = BTreeMap::new();
        for (domain, constraints_of_domain) in &self.domain_constraints {
            for constraint in constraints_of_domain {
                constraints.insert(constraint.oid, (*domain, constraint.clone()));
            }
        }
        for row in rows {
            if ![PgType::NAME, PgEnum::NAME, DOMAIN_CONSTRAINTS_TABLE].contains(&row.table) {
                continue;
            }
            let oid = Oid::try_from(row.rowid).map_err(|_| {
                LimboError::Corrupt(format!("the logical log has an invalid row: {row:?}"))
            })?;
            // The stored record has NULL for `oid`: the row id holds it.
            let values = row.values.as_ref().map(|values| {
                let mut values = values.clone();
                if let Some(first) = values.first_mut() {
                    *first = Value::from_i64(row.rowid);
                }
                values
            });
            match row.table {
                PgType::NAME => {
                    types.remove(&oid);
                    if let Some(mut values) = values {
                        values.truncate(STORED_TYPE_COLUMNS);
                        types.insert(oid, StoredType::from_row(&values)?);
                    }
                }
                PgEnum::NAME => {
                    labels.remove(&oid);
                    if let Some(values) = values {
                        labels.insert(oid, label_from_row(&values)?);
                    }
                }
                _ => {
                    constraints.remove(&oid);
                    if let Some(values) = values {
                        constraints.insert(oid, domain_constraint_from_row(&values)?);
                    }
                }
            }
        }
        let mut catalog = Self::default();
        for stored in types.into_values() {
            catalog.add_type(stored)?;
        }
        for (type_oid, label) in labels.into_values() {
            catalog.add_label(type_oid, label)?;
        }
        for (domain, constraint) in constraints.into_values() {
            catalog.add_domain_constraint(domain, constraint)?;
        }
        Ok(catalog)
    }

    /// The constraints of the domain `domain`, in the order of their names.
    fn domain_constraints(&self, domain: Oid) -> &[DomainConstraint] {
        self.domain_constraints
            .get(&domain)
            .map_or(&[], Vec::as_slice)
    }

    /// Each domain with its constraints.
    pub(crate) fn domains_with_constraints(
        &self,
    ) -> impl Iterator<Item = (&StoredType, &[DomainConstraint])> {
        self.by_oid
            .values()
            .filter(|stored| stored.typtype == 'd')
            .map(|stored| (stored, self.domain_constraints(stored.oid)))
    }

    fn add_domain_constraint(
        &mut self,
        domain: Oid,
        constraint: DomainConstraint,
    ) -> turso_core::Result<()> {
        let is_domain = self
            .by_oid
            .get(&domain)
            .is_some_and(|stored| stored.typtype == 'd');
        let constraints = self.domain_constraints.entry(domain).or_default();
        if !is_domain
            || constraints
                .iter()
                .any(|other| other.name == constraint.name || other.oid == constraint.oid)
        {
            return Err(LimboError::Corrupt(format!(
                "{DOMAIN_CONSTRAINTS_TABLE} has an invalid row for type {domain}: {constraint:?}"
            )));
        }
        let position = constraints.partition_point(|other| other.name < constraint.name);
        constraints.insert(position, constraint);
        Ok(())
    }

    /// The type of a user with the oid `oid`.
    pub(crate) fn by_oid(&self, oid: Oid) -> Option<&StoredType> {
        self.by_oid.get(&oid)
    }

    /// Checks the row types against `classes`, the class rows of the same
    /// database: each relation of a user that has a row type in PostgreSQL
    /// has one here, and each row type is the type of such a relation. The
    /// rows are input from disk, so a difference is corruption.
    pub(crate) fn check_row_types(&self, classes: &ClassCatalog) -> turso_core::Result<()> {
        let relations: Vec<Oid> = classes
            .classes()
            .filter(|class| class.oid >= FIRST_NORMAL_OBJECT_ID && has_row_type(class.relkind))
            .map(|class| Oid::try_from(class.oid).expect("the oid of a class row is an oid"))
            .collect();
        if relations.len() != self.oids_by_relation.len()
            || relations
                .iter()
                .any(|relation| !self.oids_by_relation.contains_key(relation))
        {
            return Err(LimboError::Corrupt(format!(
                "the row types of {} are not those of the relations: {:?} and {relations:?}",
                PgType::NAME,
                self.oids_by_relation
            )));
        }
        Ok(())
    }

    /// The row type of the relation with the pg_class oid `relation`: the
    /// type whose `typrelid` it is. An index and a sequence have none.
    fn row_type_of(&self, relation: Oid) -> Option<&StoredType> {
        self.oids_by_relation
            .get(&relation)
            .and_then(|oid| self.by_oid.get(oid))
    }

    /// The names of the types of the schema with the pg_namespace oid
    /// `namespace` that DROP TYPE drops: without the array types that a
    /// type of the schema made, which go with that type, and without the
    /// row types of relations, which go with their relations. The domains
    /// come first, because a domain depends on its base type, which can be
    /// a type of the same schema.
    pub(crate) fn names_in_schema(&self, namespace: Oid) -> Vec<String> {
        let mut names: Vec<(bool, String)> = self
            .by_oid
            .values()
            .filter(|stored| stored.typnamespace == namespace && stored.typrelid == 0)
            .filter(|stored| {
                self.by_oid
                    .get(&stored.typelem)
                    .is_none_or(|element| element.typarray != stored.oid)
            })
            .map(|stored| (stored.typtype != 'd', stored.typname.clone()))
            .collect();
        names.sort();
        names.into_iter().map(|(_, name)| name).collect()
    }

    /// The type `name` of the schema with the pg_namespace oid `namespace`.
    pub(crate) fn by_name(&self, namespace: Oid, name: &str) -> Option<&StoredType> {
        self.oids_by_name
            .get(&(namespace, name.to_string()))
            .and_then(|oid| self.by_oid.get(oid))
    }

    /// The labels of the enum `type_oid`, in the order of their sort
    /// orders. Empty for an enum without labels.
    fn labels(&self, type_oid: Oid) -> &[EnumLabel] {
        self.labels.get(&type_oid).map_or(&[], Vec::as_slice)
    }

    /// The enum that has the label with the pg_enum oid `oid`.
    fn type_of_label(&self, oid: Oid) -> Option<Oid> {
        self.label_types.get(&oid).copied()
    }

    fn add_type(&mut self, stored: StoredType) -> turso_core::Result<()> {
        let key = (stored.typnamespace, stored.typname.clone());
        if self.by_oid.contains_key(&stored.oid)
            || self.oids_by_name.contains_key(&key)
            || self.oids_by_relation.contains_key(&stored.typrelid)
        {
            return Err(LimboError::Corrupt(format!(
                "{} has a duplicate type: {stored:?}",
                PgType::NAME
            )));
        }
        if stored.typrelid != 0 {
            self.oids_by_relation.insert(stored.typrelid, stored.oid);
        }
        self.oids_by_name.insert(key, stored.oid);
        self.by_oid.insert(stored.oid, stored);
        Ok(())
    }

    fn add_label(&mut self, type_oid: Oid, label: EnumLabel) -> turso_core::Result<()> {
        let is_enum = self
            .by_oid
            .get(&type_oid)
            .is_some_and(|stored| stored.typtype == 'e');
        let labels = self.labels.entry(type_oid).or_default();
        if !is_enum
            || self.label_types.contains_key(&label.oid)
            || labels
                .iter()
                .any(|other| other.label == label.label || other.sort_order == label.sort_order)
        {
            return Err(LimboError::Corrupt(format!(
                "{} has an invalid row for type {type_oid}: {label:?}",
                PgEnum::NAME
            )));
        }
        self.label_types.insert(label.oid, type_oid);
        let position = labels.partition_point(|other| other.sort_order < label.sort_order);
        labels.insert(position, label);
        Ok(())
    }

    fn rename_label(&mut self, type_oid: Oid, label_oid: Oid, new: &str) {
        let label = self
            .labels
            .get_mut(&type_oid)
            .and_then(|labels| labels.iter_mut().find(|label| label.oid == label_oid))
            .expect("a renamed label is in the catalog");
        label.label = new.to_string();
    }

    fn remove_type(&mut self, oid: Oid) {
        let stored = self
            .by_oid
            .remove(&oid)
            .expect("a dropped type is in the catalog");
        self.oids_by_name
            .remove(&(stored.typnamespace, stored.typname));
        self.oids_by_relation.remove(&stored.typrelid);
        for label in self.labels.remove(&oid).unwrap_or_default() {
            self.label_types.remove(&label.oid);
        }
        self.domain_constraints.remove(&oid);
    }
}

/// The constraint of a row read with
/// [`schema_state_domain_constraints_query`], with the oid of its domain.
fn domain_constraint_from_row(row: &[Value]) -> turso_core::Result<(Oid, DomainConstraint)> {
    let corrupt = || {
        LimboError::Corrupt(format!(
            "{DOMAIN_CONSTRAINTS_TABLE} has an invalid row: {row:?}"
        ))
    };
    let [Value::Numeric(Numeric::Integer(oid)), Value::Numeric(Numeric::Integer(domain)), Value::Text(name), Value::Text(contype), check] =
        row
    else {
        return Err(corrupt());
    };
    let check = match (contype.as_str(), check) {
        ("n", Value::Null) => None,
        ("c", Value::Text(check)) => Some(check.as_str().to_string()),
        _ => return Err(corrupt()),
    };
    Ok((
        Oid::try_from(*domain).map_err(|_| corrupt())?,
        DomainConstraint {
            oid: Oid::try_from(*oid).map_err(|_| corrupt())?,
            name: name.as_str().to_string(),
            check,
        },
    ))
}

/// The label of a row read with [`schema_state_enums_query`], with the oid
/// of its enum.
fn label_from_row(row: &[Value]) -> turso_core::Result<(Oid, EnumLabel)> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgEnum::NAME));
    let [Value::Numeric(Numeric::Integer(oid)), Value::Numeric(Numeric::Integer(type_oid)), Value::Numeric(sort_order), Value::Text(label)] =
        row
    else {
        return Err(corrupt());
    };
    let oid = Oid::try_from(*oid).map_err(|_| corrupt())?;
    let type_oid = Oid::try_from(*type_oid).map_err(|_| corrupt())?;
    let sort_order = match sort_order {
        Numeric::Float(value) => f64::from(*value) as f32,
        Numeric::Integer(_) => return Err(corrupt()),
    };
    Ok((
        type_oid,
        EnumLabel {
            oid,
            sort_order,
            label: label.as_str().to_string(),
        },
    ))
}

/// A row of pg_type of a user: its first [`STORED_TYPE_COLUMNS`] columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredType {
    pub(crate) oid: Oid,
    pub(crate) typname: String,
    pub(crate) typnamespace: Oid,
    typowner: RoleId,
    pub(crate) typlen: i16,
    typbyval: bool,
    pub(crate) typtype: char,
    typcategory: char,
    typispreferred: bool,
    typisdefined: bool,
    typdelim: char,
    typrelid: Oid,
    typsubscript: Oid,
    pub(crate) typelem: Oid,
    typarray: Oid,
    typinput: Oid,
    typoutput: Oid,
    typreceive: Oid,
    typsend: Oid,
    typmodin: Oid,
    typmodout: Oid,
    typanalyze: Oid,
    typalign: char,
    typstorage: char,
    pub(crate) typnotnull: bool,
    pub(crate) typbasetype: Oid,
    pub(crate) typtypmod: i32,
    typndims: i32,
    typcollation: Oid,
}

impl StoredType {
    /// typlen, typbyval, typalign and typstorage, which a column of the
    /// type copies into pg_attribute.
    pub(crate) fn attribute_shape(&self) -> (i16, bool, char, char) {
        (self.typlen, self.typbyval, self.typalign, self.typstorage)
    }

    /// The row of an enum before it has its oid and the oid of its array
    /// type, as `DefineEnum` makes it.
    fn new_enum(name: &str, namespace: Oid, owner: RoleId) -> Self {
        Self {
            oid: 0,
            typname: name.to_string(),
            typnamespace: namespace,
            typowner: owner,
            typlen: 4,
            typbyval: true,
            typtype: 'e',
            typcategory: 'E',
            typispreferred: false,
            typisdefined: true,
            typdelim: ',',
            typrelid: 0,
            typsubscript: 0,
            typelem: 0,
            typarray: 0,
            typinput: builtin_proc("enum_in"),
            typoutput: builtin_proc("enum_out"),
            typreceive: builtin_proc("enum_recv"),
            typsend: builtin_proc("enum_send"),
            typmodin: 0,
            typmodout: 0,
            typanalyze: 0,
            typalign: 'i',
            typstorage: 'p',
            typnotnull: false,
            typbasetype: 0,
            typtypmod: -1,
            typndims: 0,
            typcollation: 0,
        }
    }

    /// The row of a domain over `base` before it has its oid and the oid of
    /// its array type, as `DefineDomain` makes it. `typmod` is the modifier
    /// of the base type.
    fn new_domain(
        name: &str,
        namespace: Oid,
        owner: RoleId,
        base: &StoredType,
        typmod: i32,
        not_null: bool,
    ) -> Self {
        Self {
            oid: 0,
            typname: name.to_string(),
            typnamespace: namespace,
            typowner: owner,
            typlen: base.typlen,
            typbyval: base.typbyval,
            typtype: 'd',
            typcategory: base.typcategory,
            // A domain is never a preferred type.
            typispreferred: false,
            typisdefined: true,
            typdelim: base.typdelim,
            typrelid: 0,
            typsubscript: 0,
            typelem: 0,
            typarray: 0,
            typinput: builtin_proc("domain_in"),
            typoutput: base.typoutput,
            typreceive: builtin_proc("domain_recv"),
            typsend: base.typsend,
            typmodin: 0,
            typmodout: 0,
            typanalyze: base.typanalyze,
            typalign: base.typalign,
            typstorage: base.typstorage,
            typnotnull: not_null,
            typbasetype: base.oid,
            typtypmod: typmod,
            typndims: 0,
            typcollation: base.typcollation,
        }
    }

    /// The row of the built-in type `row`, as a base type of a domain reads
    /// it.
    fn of_builtin(row: &PgType) -> Self {
        Self {
            oid: row.oid,
            typname: row.typname.to_string(),
            typnamespace: row.typnamespace,
            typowner: RoleId::from_stored(i64::from(row.typowner)),
            typlen: row.typlen,
            typbyval: row.typbyval,
            typtype: row.typtype,
            typcategory: row.typcategory,
            typispreferred: row.typispreferred,
            typisdefined: row.typisdefined,
            typdelim: row.typdelim,
            typrelid: row.typrelid,
            typsubscript: row.typsubscript,
            typelem: row.typelem,
            typarray: row.typarray,
            typinput: row.typinput,
            typoutput: row.typoutput,
            typreceive: row.typreceive,
            typsend: row.typsend,
            typmodin: row.typmodin,
            typmodout: row.typmodout,
            typanalyze: row.typanalyze,
            typalign: row.typalign,
            typstorage: row.typstorage,
            typnotnull: row.typnotnull,
            typbasetype: row.typbasetype,
            typtypmod: row.typtypmod,
            typndims: row.typndims,
            typcollation: row.typcollation,
        }
    }

    /// The row of the row type of a new relation before it has its oid, the
    /// oid of its array type and the oid of the relation, as
    /// `AddNewRelationType` of `heap.c` makes it.
    fn new_row_type(name: &str, namespace: Oid, owner: RoleId) -> Self {
        Self {
            oid: 0,
            typname: name.to_string(),
            typnamespace: namespace,
            typowner: owner,
            typlen: -1,
            typbyval: false,
            typtype: 'c',
            typcategory: 'C',
            typispreferred: false,
            typisdefined: true,
            typdelim: ',',
            typrelid: 0,
            typsubscript: 0,
            typelem: 0,
            typarray: 0,
            typinput: builtin_proc("record_in"),
            typoutput: builtin_proc("record_out"),
            typreceive: builtin_proc("record_recv"),
            typsend: builtin_proc("record_send"),
            typmodin: 0,
            typmodout: 0,
            typanalyze: 0,
            typalign: 'd',
            typstorage: 'x',
            typnotnull: false,
            typbasetype: 0,
            typtypmod: -1,
            typndims: 0,
            typcollation: 0,
        }
    }

    /// The row of the array type of `element` before it has its oid and
    /// the oid of its element, as `DefineEnum` and `heap_create_with_catalog`
    /// make it.
    fn new_array(element: &StoredType, name: String) -> Self {
        Self {
            oid: 0,
            typname: name,
            typnamespace: element.typnamespace,
            typowner: element.typowner,
            typlen: -1,
            typbyval: false,
            typtype: 'b',
            typcategory: 'A',
            typispreferred: false,
            typisdefined: true,
            typdelim: element.typdelim,
            typrelid: 0,
            typsubscript: builtin_proc("array_subscript_handler"),
            typelem: 0,
            typarray: 0,
            typinput: builtin_proc("array_in"),
            typoutput: builtin_proc("array_out"),
            typreceive: builtin_proc("array_recv"),
            typsend: builtin_proc("array_send"),
            typmodin: 0,
            typmodout: 0,
            typanalyze: builtin_proc("array_typanalyze"),
            // An array of an element aligned on 4 bytes or less is aligned
            // on 4 bytes, and an array of an element aligned on 8 bytes on 8
            // bytes (`DefineEnum` and `DefineDomain`).
            typalign: if element.typalign == 'd' { 'd' } else { 'i' },
            typstorage: 'x',
            typnotnull: false,
            typbasetype: 0,
            typtypmod: -1,
            typndims: 0,
            typcollation: element.typcollation,
        }
    }

    /// The I/O functions of the type: `typinput`, `typoutput`,
    /// `typreceive` and `typsend`.
    pub(crate) fn io_functions(&self) -> [Oid; 4] {
        [self.typinput, self.typoutput, self.typreceive, self.typsend]
    }

    /// The row as the typer reads it.
    pub(crate) fn type_row(&self) -> TypeRow {
        TypeRow {
            oid: self.oid,
            typname: self.typname.clone().into(),
            typnamespace: self.typnamespace,
            typlen: self.typlen,
            typbyval: self.typbyval,
            typtype: self.typtype,
            typcategory: self.typcategory,
            typispreferred: self.typispreferred,
            typisdefined: self.typisdefined,
            typdelim: self.typdelim,
            typrelid: self.typrelid,
            typsubscript: self.typsubscript,
            typelem: self.typelem,
            typarray: self.typarray,
            typinput: self.typinput,
            typoutput: self.typoutput,
            typreceive: self.typreceive,
            typsend: self.typsend,
            typmodin: self.typmodin,
            typmodout: self.typmodout,
            typstorage: self.typstorage,
            typalign: self.typalign,
            typnotnull: self.typnotnull,
            typbasetype: self.typbasetype,
            typtypmod: self.typtypmod,
            typcollation: self.typcollation,
        }
    }

    /// The values of the row as the stored table holds them, in the order
    /// of its columns. `oid` is NULL: the rowid holds it.
    fn stored_values(&self) -> [Value; STORED_TYPE_COLUMNS] {
        let oid = |oid: Oid| Value::from_i64(i64::from(oid));
        let char = |c: char| Value::from_text(c.to_string());
        let bool = |b: bool| Value::from_i64(i64::from(b));
        [
            Value::Null,
            Value::from_text(self.typname.clone()),
            oid(self.typnamespace),
            // pg_type holds the oid of the role, as pg_roles gives it.
            Value::from_i64(crate::catalog::role_oid(self.typowner)),
            Value::from_i64(i64::from(self.typlen)),
            bool(self.typbyval),
            char(self.typtype),
            char(self.typcategory),
            bool(self.typispreferred),
            bool(self.typisdefined),
            char(self.typdelim),
            oid(self.typrelid),
            oid(self.typsubscript),
            oid(self.typelem),
            oid(self.typarray),
            oid(self.typinput),
            oid(self.typoutput),
            oid(self.typreceive),
            oid(self.typsend),
            oid(self.typmodin),
            oid(self.typmodout),
            oid(self.typanalyze),
            char(self.typalign),
            char(self.typstorage),
            bool(self.typnotnull),
            oid(self.typbasetype),
            Value::from_i64(i64::from(self.typtypmod)),
            Value::from_i64(i64::from(self.typndims)),
            oid(self.typcollation),
        ]
    }

    /// The type of a row read with [`schema_state_types_query`].
    fn from_row(row: &[Value]) -> turso_core::Result<Self> {
        let corrupt =
            || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgType::NAME));
        if row.len() != STORED_TYPE_COLUMNS {
            return Err(corrupt());
        }
        let int = |position: usize| match &row[position] {
            Value::Numeric(Numeric::Integer(value)) => Ok(*value),
            _ => Err(corrupt()),
        };
        let oid = |position: usize| Oid::try_from(int(position)?).map_err(|_| corrupt());
        let bool = |position: usize| match int(position)? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(corrupt()),
        };
        let text = |position: usize| match &row[position] {
            Value::Text(text) => Ok(text.as_str().to_string()),
            _ => Err(corrupt()),
        };
        let char = |position: usize| {
            let text = text(position)?;
            let mut chars = text.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => Ok(c),
                _ => Err(corrupt()),
            }
        };
        let stored = Self {
            oid: oid(0)?,
            typname: text(1)?,
            typnamespace: oid(2)?,
            typowner: match crate::catalog::role_id_from_oid(int(3)?) {
                Some(owner) if owner != RoleId::PUBLIC => owner,
                _ => return Err(corrupt()),
            },
            typlen: i16::try_from(int(4)?).map_err(|_| corrupt())?,
            typbyval: bool(5)?,
            typtype: char(6)?,
            typcategory: char(7)?,
            typispreferred: bool(8)?,
            typisdefined: bool(9)?,
            typdelim: char(10)?,
            typrelid: oid(11)?,
            typsubscript: oid(12)?,
            typelem: oid(13)?,
            typarray: oid(14)?,
            typinput: oid(15)?,
            typoutput: oid(16)?,
            typreceive: oid(17)?,
            typsend: oid(18)?,
            typmodin: oid(19)?,
            typmodout: oid(20)?,
            typanalyze: oid(21)?,
            typalign: char(22)?,
            typstorage: char(23)?,
            typnotnull: bool(24)?,
            typbasetype: oid(25)?,
            typtypmod: i32::try_from(int(26)?).map_err(|_| corrupt())?,
            typndims: i32::try_from(int(27)?).map_err(|_| corrupt())?,
            typcollation: oid(28)?,
        };
        if i64::from(stored.oid) < crate::oids::FIRST_NORMAL_OBJECT_ID {
            return Err(corrupt());
        }
        Ok(stored)
    }
}

/// The oid of the function `name` of pg_catalog, which the rows of a type
/// name as its I/O functions. `DefineEnum` names them by their `F_`
/// constants, which are these oids.
fn builtin_proc(name: &str) -> Oid {
    let mut functions = PG_PROC.iter().filter(|function| {
        function.pronamespace == PG_CATALOG_NAMESPACE && function.proname == name
    });
    let function = functions
        .next()
        .unwrap_or_else(|| panic!("pg_proc has the function {name}"));
    assert!(
        functions.next().is_none(),
        "pg_proc has one function {name}"
    );
    function.oid
}

/// `makeArrayTypeName`: the name of the array type of the type `name`, an
/// underscore and as much of the name as fits in a name.
fn array_type_name(name: &str) -> String {
    let mut end = name.len().min(MAX_NAME_BYTES - 1);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    format!("_{}", &name[..end])
}

/// Emits the bytecode of a statement about a type of a user: `sql` is its
/// source text, which the frontend accepted with
/// [`turso_pg_parser::type_stmt::try_extract_type_statement`].
pub(crate) fn emit_type_statement(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    sql: &str,
) -> turso_core::Result<()> {
    assert_eq!(
        ctx.database_id, MAIN_DB_ID,
        "a statement about a type changes the main database"
    );
    let state = schema_state(ctx.schema).ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            "the database has no catalog of types",
            None,
        )
    })?;
    match parse_type_statement(sql).map_err(sql_parse_error)? {
        PgTypeStmt::CreateEnum { name, labels } => {
            emit_create_enum(program, ctx, state, &name, &labels)
        }
        PgTypeStmt::DropType {
            names,
            if_exists,
            cascade,
            domain,
        } => emit_drop_types(program, ctx, state, &names, if_exists, cascade, domain),
        PgTypeStmt::CreateDomain {
            name,
            base,
            base_text,
            collate,
            elements,
        } => emit_create_domain(
            program, ctx, state, &name, &base, &base_text, collate, &elements,
        ),
        PgTypeStmt::AddEnumValue {
            name,
            label,
            neighbor,
            if_not_exists,
        } => emit_add_enum_value(
            program,
            ctx,
            state,
            &name,
            &label,
            neighbor
                .as_ref()
                .map(|(label, after)| (label.as_str(), *after)),
            if_not_exists,
        ),
        PgTypeStmt::RenameEnumValue { name, old, new } => {
            emit_rename_enum_value(program, ctx, state, &name, &old, &new)
        }
    }
}

/// `DefineEnum`.
fn emit_create_enum(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    labels: &[String],
) -> turso_core::Result<()> {
    let namespace =
        crate::sql_functions::creation_namespace(ctx.connection, name.schema.as_deref(), "a type")?
            .1;
    let typnamespace = pg_namespace_oid(namespace);
    let type_name = name.name.as_str();
    let array_name = check_new_type_name(state, namespace, type_name, "an enum", None)?;
    // `EnumValuesCreate` checks the lengths before it takes an oid.
    if let Some(label) = labels.iter().find(|label| label.len() > MAX_NAME_BYTES) {
        return Err(dialect_error(
            ERRCODE_INVALID_NAME,
            format!("invalid enum label \"{label}\""),
            Some(format!("Labels must be {MAX_NAME_BYTES} bytes or less.")),
            None,
        ));
    }
    let types = open_writer::<PgType>(program, ctx.schema)?;
    let enums = open_writer::<PgEnum>(program, ctx.schema)?;

    let array_oid_reg = emit_allocate_oid(program, ctx)?;
    let type_oid_reg = emit_allocate_oid(program, ctx)?;
    let label_oid_regs = labels
        .iter()
        .map(|_| emit_allocate_even_oid(program, ctx))
        .collect::<turso_core::Result<Vec<_>>>()?;

    let enum_type = StoredType::new_enum(type_name, typnamespace, ctx.connection.current_role());
    let array_type = StoredType::new_array(&enum_type, array_name);

    let row = emit_type_row(program, &types, &enum_type, type_oid_reg);
    copy(program, array_oid_reg, row.column(TYPARRAY_COLUMN));
    types.insert(program, &row);

    for (position, (label, &oid_reg)) in labels.iter().zip(&label_oid_regs).enumerate() {
        let row = enums.alloc_row(program);
        copy(program, oid_reg, row.rowid);
        copy(program, type_oid_reg, row.column(ENUMTYPID_COLUMN));
        program.emit_insn(Insn::Real {
            value: f64::from(sort_order(position)),
            dest: row.column(ENUMSORTORDER_COLUMN),
        });
        program.emit_insn(Insn::String8 {
            value: label.clone(),
            dest: row.column(ENUMLABEL_COLUMN),
        });
        enums.insert(program, &row);
    }

    let row = emit_type_row(program, &types, &array_type, array_oid_reg);
    copy(program, type_oid_reg, row.column(TYPELEM_COLUMN));
    types.insert(program, &row);

    emit_catalog_apply(
        program,
        EnumCreated {
            enum_type,
            array_type,
            labels: labels.to_vec(),
        },
        [array_oid_reg, type_oid_reg]
            .into_iter()
            .chain(label_oid_regs)
            .collect(),
    );
    Ok(())
}

/// Fails when `namespace` has a type named `type_name`, or a type with the
/// name of its array type (`TypeCreate`, `heap_create_with_catalog`,
/// `RenameTypeInternal` and `makeArrayTypeName`). Returns the name of the
/// array type. `kind` names the new object in the message of a refusal, and
/// `hint` is the HINT that PostgreSQL gives when a type has the name.
fn check_new_type_name(
    state: &SchemaState,
    namespace: NamespaceId,
    type_name: &str,
    kind: &str,
    hint: Option<&str>,
) -> turso_core::Result<String> {
    let typnamespace = pg_namespace_oid(namespace);
    if let Some(stored) = state.types.by_name(typnamespace, type_name) {
        if is_array_of_its_element(state, stored) {
            // FIXME(pg-user-types): PostgreSQL gives the array type another
            // name (`moveArrayTypeName`, through `RenameTypeInternal`) and
            // makes the new object. A statement that renames the row of the
            // array type would replace this refusal.
            return Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("{kind} with the name of the array type \"{type_name}\" is not supported"),
                None,
            ));
        }
        return Err(dialect_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("type \"{type_name}\" already exists"),
            None,
            hint.map(str::to_string),
        ));
    }
    let array_name = array_type_name(type_name);
    if state.types.by_name(typnamespace, &array_name).is_some() {
        // FIXME(pg-user-types): `makeArrayTypeName` adds an underscore and
        // a number to the name, as `_mood_1` and then `_mood_2`, when a type
        // has the name `_mood`. A port of that loop would replace this
        // refusal.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "{kind} whose array type name \"{array_name}\" is the name of another type is not supported"
            ),
            None,
        ));
    }
    Ok(array_name)
}

/// The `enumsortorder` of the label at `position` of CREATE TYPE.
fn sort_order(position: usize) -> f32 {
    (position + 1) as f32
}

/// The error with SQLSTATE `code`, and the DETAIL and HINT that PostgreSQL
/// gives with it.
fn dialect_error(
    code: &'static str,
    message: String,
    detail: Option<String>,
    hint: Option<String>,
) -> LimboError {
    LimboError::Dialect(Box::new(turso_core::DialectError {
        code,
        message,
        detail,
        hint,
    }))
}

/// The HINT of PostgreSQL for a new relation with the name of a type
/// (`heap_create_with_catalog`).
const RELATION_TYPE_NAME_HINT: &str = "A relation has an associated type of the same name, \
     so you must use a name that doesn't conflict with any existing type.";

/// Whether PostgreSQL makes a row type for a relation of kind `kind`
/// (`heap_create_with_catalog`): it does for each relation but an index and
/// a sequence.
fn has_row_type(kind: RelationKind) -> bool {
    match kind {
        RelationKind::Table | RelationKind::View | RelationKind::MaterializedView => true,
        RelationKind::Index | RelationKind::Sequence => false,
    }
}

/// The part of `heap_create_with_catalog` that makes the row type of the
/// new relation `name` of `namespace` and the array type of that type. It
/// takes the oid of the array type and then the oid of the row type, after
/// the oid of the relation, which `relation_oid_reg` holds. Nothing is
/// written for a relation of a kind that has no row type.
pub(crate) fn emit_new_row_type(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    kind: RelationKind,
    namespace: NamespaceId,
    name: &str,
    owner: RoleId,
    relation_oid_reg: usize,
) -> turso_core::Result<()> {
    if !has_row_type(kind) {
        return Ok(());
    }
    let state = schema_state(ctx.schema).ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            "the database has no catalog of types",
            None,
        )
    })?;
    let array_name = check_new_type_name(
        state,
        namespace,
        name,
        "a relation",
        Some(RELATION_TYPE_NAME_HINT),
    )?;
    let types = open_writer::<PgType>(program, ctx.schema)?;
    let array_oid_reg = emit_allocate_oid(program, ctx)?;
    let type_oid_reg = emit_allocate_oid(program, ctx)?;

    let row_type = StoredType::new_row_type(name, pg_namespace_oid(namespace), owner);
    let array_type = StoredType::new_array(&row_type, array_name);

    let row = emit_type_row(program, &types, &row_type, type_oid_reg);
    copy(program, relation_oid_reg, row.column(TYPRELID_COLUMN));
    copy(program, array_oid_reg, row.column(TYPARRAY_COLUMN));
    types.insert(program, &row);

    let row = emit_type_row(program, &types, &array_type, array_oid_reg);
    copy(program, type_oid_reg, row.column(TYPELEM_COLUMN));
    types.insert(program, &row);

    emit_catalog_apply(
        program,
        RowTypeCreated {
            row_type,
            array_type,
        },
        vec![relation_oid_reg, array_oid_reg, type_oid_reg],
    );
    Ok(())
}

/// Deletes the row type of the relation with the pg_class oid `relation`
/// and its array type, which go away with the relation. Nothing is deleted
/// for a relation that has no row type.
pub(crate) fn emit_drop_row_type(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation: i64,
) -> turso_core::Result<()> {
    let Some(stored) = row_type_of(schema, relation) else {
        return Ok(());
    };
    let types = open_writer::<PgType>(program, schema)?;
    for oid in [stored.oid, stored.typarray] {
        let row = emit_seek(program, &types, oid);
        types.delete(program, &row);
    }
    emit_catalog_apply(program, TypeDropped { oid: stored.oid }, vec![]);
    Ok(())
}

/// `RenameTypeInternal` for the row type of the relation with the pg_class
/// oid `relation`, which a statement renames to `new_name`: the row type
/// takes the name of the relation, and its array type the name that
/// `makeArrayTypeName` gives for it.
pub(crate) fn emit_rename_row_type(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation: i64,
    namespace: NamespaceId,
    new_name: &str,
) -> turso_core::Result<()> {
    let (Some(state), Some(stored)) = (schema_state(schema), row_type_of(schema, relation)) else {
        return Ok(());
    };
    let array_name = check_new_type_name(state, namespace, new_name, "a relation", None)?;
    let types = open_writer::<PgType>(program, schema)?;
    for (oid, name) in [(stored.oid, new_name), (stored.typarray, &array_name)] {
        let row = emit_seek(program, &types, oid);
        types.update(
            program,
            &row,
            &[TYPNAME_COLUMN],
            crate::catalog_writer::Duplicates::Refuse,
            |program| {
                program.emit_insn(Insn::String8 {
                    value: name.to_string(),
                    dest: row.column(TYPNAME_COLUMN),
                })
            },
        );
    }
    emit_catalog_apply(
        program,
        RowTypeChanged {
            oid: stored.oid,
            change: RowTypeChange::Name {
                name: new_name.to_string(),
                array_name,
            },
        },
        vec![],
    );
    Ok(())
}

/// `AlterTypeOwnerInternal` for the row type of the relation with the
/// pg_class oid `relation`, whose owner a statement changes to `owner`: the
/// row type and its array type have the owner of the relation.
pub(crate) fn emit_row_type_owner(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation: i64,
    owner: RoleId,
) -> turso_core::Result<()> {
    let Some(stored) = row_type_of(schema, relation) else {
        return Ok(());
    };
    let types = open_writer::<PgType>(program, schema)?;
    for oid in [stored.oid, stored.typarray] {
        let row = emit_seek(program, &types, oid);
        types.update(
            program,
            &row,
            &[TYPOWNER_COLUMN],
            crate::catalog_writer::Duplicates::Refuse,
            |program| {
                program.emit_int(crate::catalog::role_oid(owner), row.column(TYPOWNER_COLUMN))
            },
        );
    }
    emit_catalog_apply(
        program,
        RowTypeChanged {
            oid: stored.oid,
            change: RowTypeChange::Owner(owner),
        },
        vec![],
    );
    Ok(())
}

/// Whether `row`, a stored row of pg_type, is the row type of a relation
/// that the schema does not have yet, or the array type of that type.
/// CREATE TABLE AS writes the catalog rows of its table before it runs its
/// query, and a scan of that query must not return them: in PostgreSQL a
/// scan does not see the rows that its own command wrote. pg_class leaves
/// out the row of such a relation in the same way
/// ([`crate::classes::ClassCatalog::rows`]).
pub(crate) fn is_type_of_unpublished_relation(schema: &Schema, row: &[Value]) -> bool {
    let Some(state) = schema_state(schema) else {
        return false;
    };
    let oid_at = |position: usize| match row.get(position) {
        Some(Value::Numeric(Numeric::Integer(oid))) => Oid::try_from(*oid).unwrap_or(0),
        _ => 0,
    };
    let relation = match oid_at(TYPRELID_COLUMN) {
        0 => state
            .types
            .by_oid(oid_at(TYPELEM_COLUMN))
            .map_or(0, |element| element.typrelid),
        relation => relation,
    };
    relation != 0 && !state.classes.schema_has(schema, i64::from(relation))
}

/// The row type of the relation with the pg_class oid `relation`, see
/// [`TypeCatalog::row_type_of`].
pub(crate) fn row_type_of(schema: &Schema, relation: i64) -> Option<&StoredType> {
    let relation = Oid::try_from(relation).ok()?;
    schema_state(schema)?.types.row_type_of(relation)
}

/// Whether `stored` is the array type of a type of a user, which CREATE
/// TYPE made with it.
fn is_array_of_its_element(state: &SchemaState, stored: &StoredType) -> bool {
    stored.typelem != 0
        && state
            .types
            .by_oid(stored.typelem)
            .is_some_and(|element| element.typarray == stored.oid)
}

/// Emits a row of pg_type with the values of `stored` and the oid in
/// `oid_reg`. The caller writes the oids of other types and inserts it.
fn emit_type_row(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    stored: &StoredType,
    oid_reg: usize,
) -> RowRegs {
    let row = writer.alloc_row(program);
    copy(program, oid_reg, row.rowid);
    for (position, value) in stored.stored_values().into_iter().enumerate() {
        match value {
            Value::Null => {}
            Value::Numeric(Numeric::Integer(value)) => {
                program.emit_int(value, row.column(position))
            }
            Value::Text(text) => program.emit_insn(Insn::String8 {
                value: text.as_str().to_string(),
                dest: row.column(position),
            }),
            other => unreachable!("a pg_type row of a user holds {other:?}"),
        }
    }
    row
}

/// `GetNewOid` in the loop of `EnumValuesCreate`, which takes oids until
/// it gets an even one. An even oid lets `enum_cmp` compare two labels
/// that were made in order by their oids.
fn emit_allocate_even_oid(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
) -> turso_core::Result<usize> {
    emit_allocate_oid_of_parity(program, ctx, false)
}

fn copy(program: &mut ProgramBuilder, src_reg: usize, dst_reg: usize) {
    program.emit_insn(Insn::Copy {
        src_reg,
        dst_reg,
        extra_amount: 0,
    });
}

fn open_writer<C: CatalogTable>(
    program: &mut ProgramBuilder,
    schema: &Schema,
) -> turso_core::Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<C>())?.ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            format!("the database has no {} table", C::NAME),
            None,
        )
    })
}

/// The oid of the pg_namespace row of `namespace`.
fn pg_namespace_oid(namespace: NamespaceId) -> Oid {
    Oid::try_from(namespace_oid(namespace)).expect("the oid of a schema is an oid")
}

/// `DefineDomain`: CREATE DOMAIN.
#[expect(clippy::too_many_arguments)]
fn emit_create_domain(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    base: &turso_core::ast::Type,
    base_text: &str,
    collate: bool,
    elements: &[PgDomainElement],
) -> turso_core::Result<()> {
    let namespace =
        crate::sql_functions::creation_namespace(ctx.connection, name.schema.as_deref(), "a type")?
            .1;
    let typnamespace = pg_namespace_oid(namespace);
    let domain_name = name.name.as_str();
    let base_type = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(ctx.connection))
        .column_type(base, None)
        .map_err(crate::environment::engine_error)?;
    let (base_oid, base_typmod) = (base_type.ty.id.0, base_type.ty.modifier.0);
    let base_row = match state.types.by_oid(base_oid) {
        Some(stored) => stored.clone(),
        None => StoredType::of_builtin(
            PgType::by_oid(base_oid).expect("the typer found the base type in pg_type"),
        ),
    };
    match base_row.typtype {
        'b' | 'e' | 'd' | 'c' | 'r' | 'm' => {}
        _ => {
            return Err(sqlstate_error(
                ERRCODE_DATATYPE_MISMATCH,
                format!("\"{base_text}\" is not a valid base type for a domain"),
                None,
            ))
        }
    }
    // FIXME(pg-domains): PostgreSQL accepts a domain over a domain, an
    // array, a composite type or a range. The checks of a domain over a
    // domain run the checks of the base domain first, an array of a domain
    // checks each element (ArrayCoerceExpr over CoerceToDomain), and the
    // engine has no rows of composite types and no range types. Code for
    // each would replace these refusals.
    let refused_base = match base_row.typtype {
        'd' => Some("another domain"),
        'c' => Some("a composite type"),
        'r' | 'm' => Some("a range type"),
        _ if base_row.typelem != 0 && base_row.typlen == -1 => Some("an array type"),
        _ => None,
    };
    if let Some(refused_base) = refused_base {
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("a domain over {refused_base} is not supported"),
            None,
        ));
    }
    if collate {
        // FIXME(pg-domains): a domain with its own collation gives it to
        // each value of the domain. The typer reads the collation of a type
        // from typcollation, which this would set. A test of the collation
        // of the values of such a domain would replace this refusal.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "CREATE DOMAIN with COLLATE is not supported",
            None,
        ));
    }
    // The first loop of DefineDomain, over the elements in the order of the
    // statement.
    let mut saw_default = false;
    let mut null_defined = false;
    let mut not_null = false;
    for element in elements {
        match element {
            PgDomainElement::Default if saw_default => {
                return Err(sqlstate_error(
                    ERRCODE_SYNTAX_ERROR,
                    "multiple default expressions",
                    None,
                ))
            }
            PgDomainElement::Default => saw_default = true,
            PgDomainElement::NotNull { no_inherit, .. } => {
                if null_defined && !not_null {
                    return Err(conflicting_null_constraints());
                }
                if null_defined {
                    return Err(sqlstate_error(
                        ERRCODE_INVALID_OBJECT_DEFINITION,
                        "redundant NOT NULL constraint definition",
                        None,
                    ));
                }
                if *no_inherit {
                    return Err(sqlstate_error(
                        ERRCODE_INVALID_OBJECT_DEFINITION,
                        "not-null constraints for domains cannot be marked NO INHERIT",
                        None,
                    ));
                }
                (null_defined, not_null) = (true, true);
            }
            PgDomainElement::Null => {
                if null_defined && not_null {
                    return Err(conflicting_null_constraints());
                }
                (null_defined, not_null) = (true, false);
            }
            PgDomainElement::Check {
                no_inherit: true, ..
            } => {
                return Err(sqlstate_error(
                    ERRCODE_INVALID_OBJECT_DEFINITION,
                    "check constraints for domains cannot be marked NO INHERIT",
                    None,
                ))
            }
            PgDomainElement::Check { .. } => {}
            PgDomainElement::Refused { sqlstate, message } => {
                return Err(sqlstate_error(sqlstate, *message, None))
            }
        }
    }
    if saw_default {
        // FIXME(pg-domains): PostgreSQL stores the default in
        // pg_type.typdefaultbin, and a column of the domain with no DEFAULT
        // of its own takes it (build_column_default). The engine asks no
        // dialect for the default of a type. A hook that gives it would
        // replace this refusal.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "CREATE DOMAIN with DEFAULT is not supported",
            None,
        ));
    }
    let array_name = check_new_type_name(state, namespace, domain_name, "a domain", None)?;
    let domain = StoredType::new_domain(
        domain_name,
        typnamespace,
        ctx.connection.current_role(),
        &base_row,
        base_typmod,
        not_null,
    );
    // The second loop of DefineDomain: domainAddNotNullConstraint and
    // domainAddCheckConstraint, in the order of the statement.
    let constraint_names = std::cell::OnceCell::new();
    let mut constraints: Vec<DomainConstraint> = Vec::new();
    for element in elements {
        let (written_name, check, label) = match element {
            PgDomainElement::NotNull { name, .. } => (name, None, "not_null"),
            PgDomainElement::Check {
                name, condition, ..
            } => (name, Some(condition), "check"),
            _ => continue,
        };
        let constraint_name = match written_name {
            Some(written) => {
                if constraints.iter().any(|other| other.name == *written) {
                    return Err(sqlstate_error(
                        ERRCODE_DUPLICATE_OBJECT,
                        format!(
                            "constraint \"{written}\" for domain \"{domain_name}\" already exists"
                        ),
                        None,
                    ));
                }
                written.clone()
            }
            // ChooseConstraintName: a name that no constraint of the
            // schema has.
            None => turso_pg_parser::translator::available_object_name(
                domain_name,
                None,
                label,
                |candidate| -> turso_core::Result<bool> {
                    Ok(constraints.iter().any(|other| other.name == candidate)
                        || constraint_names
                            .get_or_init(|| {
                                crate::catalog::constraint_names(
                                    &ctx.connection.current_schema(),
                                    namespace,
                                )
                            })
                            .contains_key(candidate))
                },
            )?,
        };
        let check = match check {
            Some(condition) => {
                let condition = qualified_domain_check(ctx.connection, condition)?;
                ctx.check_domain_constraint(domain_check_expr(&condition, &domain)?)?;
                Some(condition)
            }
            None => None,
        };
        constraints.push(DomainConstraint {
            oid: 0,
            name: constraint_name,
            check,
        });
    }
    let array_type = StoredType::new_array(&domain, array_name);

    let types = open_writer::<PgType>(program, ctx.schema)?;
    let constraint_writer =
        CatalogWriter::open_table(program, ctx.schema, DOMAIN_CONSTRAINTS_TABLE, 0)?.ok_or_else(
            || {
                sqlstate_error(
                    ERRCODE_READ_ONLY_SQL_TRANSACTION,
                    format!("the database has no {DOMAIN_CONSTRAINTS_TABLE} table"),
                    None,
                )
            },
        )?;
    let array_oid_reg = emit_allocate_oid(program, ctx)?;
    let type_oid_reg = emit_allocate_oid(program, ctx)?;
    let constraint_oid_regs = constraints
        .iter()
        .map(|_| emit_allocate_oid(program, ctx))
        .collect::<turso_core::Result<Vec<_>>>()?;

    let row = emit_type_row(program, &types, &domain, type_oid_reg);
    copy(program, array_oid_reg, row.column(TYPARRAY_COLUMN));
    types.insert(program, &row);

    let row = emit_type_row(program, &types, &array_type, array_oid_reg);
    copy(program, type_oid_reg, row.column(TYPELEM_COLUMN));
    types.insert(program, &row);

    for (constraint, &oid_reg) in constraints.iter().zip(&constraint_oid_regs) {
        let row = constraint_writer.alloc_row(program);
        copy(program, oid_reg, row.rowid);
        copy(program, type_oid_reg, row.column(CONTYPID_COLUMN));
        program.emit_insn(Insn::String8 {
            value: constraint.name.clone(),
            dest: row.column(CONNAME_COLUMN),
        });
        let contype = if constraint.check.is_some() { "c" } else { "n" };
        program.emit_insn(Insn::String8 {
            value: contype.to_string(),
            dest: row.column(CONTYPE_COLUMN),
        });
        if let Some(check) = &constraint.check {
            program.emit_insn(Insn::String8 {
                value: check.clone(),
                dest: row.column(CONSRC_COLUMN),
            });
        }
        constraint_writer.insert(program, &row);
    }

    emit_catalog_apply(
        program,
        DomainCreated {
            domain,
            array_type,
            constraints,
        },
        [array_oid_reg, type_oid_reg]
            .into_iter()
            .chain(constraint_oid_regs)
            .collect(),
    );
    Ok(())
}

fn conflicting_null_constraints() -> LimboError {
    sqlstate_error(
        ERRCODE_SYNTAX_ERROR,
        "conflicting NULL/NOT NULL constraints",
        None,
    )
}

/// The text `condition` of a CHECK constraint of a domain, with the schema
/// before each type name that the search path of the session finds outside
/// pg_catalog, as the stored text of a table has it
/// ([`qualify_stored_type_names`]).
fn qualified_domain_check(conn: &Connection, condition: &str) -> turso_core::Result<String> {
    let sql = format!("SELECT {condition}");
    let parse_result = turso_pg_parser::parse(&sql).map_err(sql_parse_error)?;
    let Some(qualified) = qualify_stored_type_names(conn, &sql, &parse_result)? else {
        return Ok(condition.to_string());
    };
    Ok(qualified
        .strip_prefix("SELECT ")
        .expect("the qualified text starts as the text did")
        .to_string())
}

/// [`turso_core::dialect::DialectTyper::domain_constraints`] for the
/// PostgreSQL frontend: the constraints of the domain `domain` of `types`.
/// The checks are in the order of their names, as the type cache of
/// PostgreSQL sorts them (load_domaintype_info).
pub(crate) fn domain_constraints(
    types: &TypeCatalog,
    domain: Oid,
) -> turso_core::Result<turso_core::dialect::DomainConstraints> {
    if let Some(builtin) = PgType::by_oid(domain) {
        return builtin_domain_constraints(builtin);
    }
    let stored = types
        .by_oid(domain)
        .filter(|stored| stored.typtype == 'd')
        .unwrap_or_else(|| panic!("a CoerceToDomain node names the domain {domain}"));
    assert!(
        types
            .by_oid(stored.typbasetype)
            .is_none_or(|base| base.typtype != 'd'),
        "CREATE DOMAIN refuses a domain over a domain"
    );
    // FIXME(pg-catalog): PostgreSQL stores a check as an expression tree
    // that names each function and type by its oid (pg_constraint.conbin).
    // Here each statement reads the text again, and the binder resolves the
    // names again: a function or a type of a user has its schema in the
    // text, and a built-in one is in pg_catalog, which the search path
    // searches first. A stored expression tree would replace the text.
    let checks = types
        .domain_constraints(domain)
        .iter()
        .filter_map(|constraint| {
            let condition = constraint.check.as_deref()?;
            Some(domain_check_expr(condition, stored).map(|expr| {
                turso_core::dialect::DomainCheck {
                    name: constraint.name.clone(),
                    expr,
                }
            }))
        })
        .collect::<turso_core::Result<_>>()?;
    Ok(turso_core::dialect::DomainConstraints {
        not_null: stored.typnotnull,
        checks,
    })
}

/// The constraints of the built-in domain `domain`, a domain of
/// information_schema.
fn builtin_domain_constraints(
    domain: &PgType,
) -> turso_core::Result<turso_core::dialect::DomainConstraints> {
    assert_eq!(domain.typtype, 'd', "a CoerceToDomain node names a domain");
    // FIXME(pg-catalog): the built-in pg_constraint holds the CHECK of a
    // built-in domain (cardinal_number, yes_or_no) as a node tree in conbin,
    // which nothing here reads. A reader of conbin would replace this
    // refusal.
    if turso_pg_catalog::PG_CONSTRAINT
        .iter()
        .any(|constraint| constraint.contypid == domain.oid)
    {
        return Err(LimboError::NotSupported(format!(
            "a value of the domain {} is not supported",
            domain.typname
        )));
    }
    Ok(turso_core::dialect::DomainConstraints {
        not_null: domain.typnotnull,
        checks: Vec::new(),
    })
}

/// The condition `condition` of a CHECK constraint of the domain `domain`,
/// not bound, with each `VALUE` as the value that the domain checks
/// (CoerceToDomainValue, of the base type with its modifier).
pub(crate) fn domain_check_expr(
    condition: &str,
    domain: &StoredType,
) -> turso_core::Result<turso_core::ast::Expr> {
    use turso_core::ast;
    let mut expr = turso_pg_parser::type_stmt::domain_check(condition).map_err(sql_parse_error)?;
    let value = ast::Typed::CoerceToDomainValue {
        ty: ast::DialectType {
            id: ast::TypeId(domain.typbasetype),
            modifier: ast::TypeMod(domain.typtypmod),
        },
        collation: ast::CollationId(domain.typcollation),
    };
    turso_core::walk_expr_mut(&mut expr, &mut |node: &mut ast::Expr| {
        if matches!(node, ast::Expr::Id(name) if name.as_str() == "value") {
            *node = ast::Expr::Typed(Box::new(value.clone()));
        }
        Ok(turso_core::WalkControl::Continue)
    })?;
    Ok(expr)
}

/// `RemoveObjects` for DROP TYPE: looks each type up, checks that the
/// current role owns it and that nothing depends on it, and emits the
/// bytecode that deletes its rows.
fn emit_drop_types(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    names: &[PgTypeName],
    if_exists: bool,
    cascade: bool,
    domain: bool,
) -> turso_core::Result<()> {
    let mut dropped: Vec<&StoredType> = Vec::new();
    for name in names {
        let Some(found) = find_type(ctx.connection, state, name, if_exists)? else {
            continue;
        };
        let is_domain = matches!(found, FoundType::User(stored) if stored.typtype == 'd');
        if domain && !is_domain {
            // get_object_address_type: TypeNameToString of the written name.
            let written = match &name.schema {
                Some(schema) => format!("{schema}.{}", name.name),
                None => name.name.clone(),
            };
            return Err(sqlstate_error(
                ERRCODE_WRONG_OBJECT_TYPE,
                format!("\"{written}\" is not a domain"),
                None,
            ));
        }
        let stored = match found {
            FoundType::User(stored) => stored,
            FoundType::Builtin(oid) => {
                return Err(sqlstate_error(
                    ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
                    format!(
                        "cannot drop type {} because it is required by the database system",
                        format_type(ctx.connection, state, oid)?
                    ),
                    None,
                ))
            }
        };
        check_owner(ctx.connection, ctx.schema, state, stored)?;
        if is_array_of_its_element(state, stored) {
            let element = format_type(ctx.connection, state, stored.typelem)?;
            return Err(dialect_error(
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
                format!(
                    "cannot drop type {} because type {element} requires it",
                    format_type(ctx.connection, state, stored.oid)?
                ),
                None,
                Some(format!("You can drop type {element} instead.")),
            ));
        }
        if stored.typrelid != 0 {
            // The row type is a part of its relation (an internal
            // dependency in pg_depend), so only the relation drops it.
            let relation = relation_description(ctx.connection, state, stored.typrelid)?;
            return Err(dialect_error(
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
                format!(
                    "cannot drop type {} because {relation} requires it",
                    format_type(ctx.connection, state, stored.oid)?
                ),
                None,
                Some(format!("You can drop {relation} instead.")),
            ));
        }
        if !dropped.iter().any(|other| other.oid == stored.oid) {
            dropped.push(stored);
        }
    }
    for stored in &dropped {
        check_no_dependents(ctx.connection, ctx.schema, state, stored, cascade)?;
    }
    if dropped.is_empty() {
        return Ok(());
    }
    let types = open_writer::<PgType>(program, ctx.schema)?;
    let enums = open_writer::<PgEnum>(program, ctx.schema)?;
    let constraints = match dropped.iter().any(|stored| stored.typtype == 'd') {
        true => Some(
            CatalogWriter::open_table(program, ctx.schema, DOMAIN_CONSTRAINTS_TABLE, 0)?
                .ok_or_else(|| {
                    LimboError::Corrupt(format!(
                        "a database with a domain has no {DOMAIN_CONSTRAINTS_TABLE} table"
                    ))
                })?,
        ),
        false => None,
    };
    for stored in dropped {
        // `RemoveTypeById` deletes the rows of the labels with the type, and
        // the drop of the dependent objects deletes the constraints of a
        // domain.
        for label in state.types.labels(stored.oid) {
            let row = emit_seek(program, &enums, label.oid);
            enums.delete(program, &row);
        }
        for constraint in state.types.domain_constraints(stored.oid) {
            let writer = constraints
                .as_ref()
                .expect("the writer is open for a domain");
            let row = emit_seek(program, writer, constraint.oid);
            writer.delete(program, &row);
        }
        for oid in [stored.oid, stored.typarray] {
            let row = emit_seek(program, &types, oid);
            types.delete(program, &row);
        }
        emit_catalog_apply(program, TypeDropped { oid: stored.oid }, vec![]);
    }
    Ok(())
}

/// `AlterEnum` with `AddEnumLabel` of `pg_enum.c`: ALTER TYPE ... ADD VALUE.
fn emit_add_enum_value(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    label: &str,
    neighbor: Option<(&str, bool)>,
    if_not_exists: bool,
) -> turso_core::Result<()> {
    let stored = find_enum_to_alter(ctx, state, name)?;
    check_label_length(label)?;
    let labels = state.types.labels(stored.oid);
    if labels.iter().any(|existing| existing.label == label) {
        // FIXME(pg-notice): PostgreSQL sends the NOTICE `enum label "x"
        // already exists, skipping`. The frontend sends no notices yet.
        if if_not_exists {
            return Ok(());
        }
        return Err(label_exists(label));
    }
    let sort_order = new_label_sort_order(labels, neighbor)?;
    // The new oid is larger than the oid of each label, so it sorts in
    // the right place by its oid unless an even label sorts after it. Then
    // `AddEnumLabel` takes an odd oid, which makes enum_cmp compare by
    // the sort orders.
    let misorders = labels
        .iter()
        .any(|existing| existing.oid & 1 == 0 && existing.sort_order >= sort_order);
    if misorders || labels.iter().any(|existing| existing.oid & 1 == 1) {
        check_no_index_key_of_enum(ctx, state, stored, misorders)?;
    }
    let enums = open_writer::<PgEnum>(program, ctx.schema)?;
    let oid_reg = emit_allocate_oid_of_parity(program, ctx, misorders)?;
    let row = enums.alloc_row(program);
    copy(program, oid_reg, row.rowid);
    program.emit_int(i64::from(stored.oid), row.column(ENUMTYPID_COLUMN));
    program.emit_insn(Insn::Real {
        value: f64::from(sort_order),
        dest: row.column(ENUMSORTORDER_COLUMN),
    });
    program.emit_insn(Insn::String8 {
        value: label.to_string(),
        dest: row.column(ENUMLABEL_COLUMN),
    });
    enums.insert(program, &row);
    emit_catalog_apply(
        program,
        EnumLabelAdded {
            type_oid: stored.oid,
            sort_order,
            label: label.to_string(),
        },
        vec![oid_reg],
    );
    Ok(())
}

/// Workaround for the catalog that the comparison of the keys of a stored
/// index reads. Fails when a column of the enum `stored`, or of a domain
/// over it, is a key of an index. ALTER TYPE ... ADD VALUE calls it when the
/// new label gets an odd oid (`new_label_is_odd`) or the type has a label
/// with an odd oid.
///
/// enum_cmp compares two even oids as numbers, and reads the sort orders of
/// the catalog when one oid is odd. The comparison code of an index key
/// holds the catalog of the schema that built it, and the MVCC store keeps
/// keys with that code after the schema changes. Such a key would not find
/// the new label, and the comparison of the store cannot fail
/// ([crate::typer::comparison_cannot_fail]). With this check, the labels of
/// a type that has an odd label do not change while an index has a key of
/// the type, and each other type with such an index has only even labels.
// FIXME(pg-opfamily): PostgreSQL adds the label, and its type cache reads
// pg_enum again when a comparison does not find a label
// (compare_values_of_enum). An index whose comparison can fail and reads
// the catalog of its statement would replace this refusal.
fn check_no_index_key_of_enum(
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    stored: &StoredType,
    new_label_is_odd: bool,
) -> turso_core::Result<()> {
    // `getBaseType`: the type under the domains of `oid`.
    let base_type = |mut oid: Oid| {
        while let Some(domain) = state.types.by_oid(oid).filter(|ty| ty.typtype == 'd') {
            oid = domain.typbasetype;
        }
        oid
    };
    let schema = ctx.schema;
    for namespace in schema.namespace_ids() {
        for table in schema.tables(namespace) {
            let Table::BTree(btree) = table.as_ref() else {
                continue;
            };
            for index in schema.get_indices(namespace, btree.name.as_str()) {
                let key_of_enum = index.columns.iter().find(|key| {
                    key.expression().is_none()
                        && btree.columns()[key.pos_in_table]
                            .value_type()
                            .is_some_and(|ty| base_type(ty.ty.id.0) == stored.oid)
                });
                if let Some(key) = key_of_enum {
                    let type_name = format_type(ctx.connection, state, stored.oid)?;
                    return Err(sqlstate_error(
                        ERRCODE_FEATURE_NOT_SUPPORTED,
                        if new_label_is_odd {
                            format!(
                                "ALTER TYPE ... ADD VALUE of a label that is not the last label of {type_name}, which is the type of a key of an index, is not supported"
                            )
                        } else {
                            format!(
                                "ALTER TYPE ... ADD VALUE for {type_name}, which has a label that was not its last label when it was added and is the type of a key of an index, is not supported"
                            )
                        },
                        Some(format!(
                            "Column \"{}\" of table \"{}\" is a key of index \"{}\".",
                            key.name,
                            btree.name.as_str(),
                            index.name.as_str()
                        )),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// `GetNewOid` in a loop that takes oids until it gets an odd one when
/// `odd`, else an even one.
fn emit_allocate_oid_of_parity(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    odd: bool,
) -> turso_core::Result<usize> {
    let oid_reg = emit_allocate_oid(program, ctx)?;
    let one_reg = program.alloc_register();
    program.emit_int(1, one_reg);
    let odd_reg = program.alloc_register();
    program.emit_insn(Insn::BitAnd {
        lhs: oid_reg,
        rhs: one_reg,
        dest: odd_reg,
    });
    let done = program.allocate_label();
    if odd {
        program.emit_insn(Insn::If {
            reg: odd_reg,
            target_pc: done,
            jump_if_null: false,
        });
    } else {
        program.emit_insn(Insn::IfNot {
            reg: odd_reg,
            target_pc: done,
            jump_if_null: false,
        });
    }
    // The counter gives each oid once, so the next oid has the other
    // parity.
    let next_reg = emit_allocate_oid(program, ctx)?;
    copy(program, next_reg, oid_reg);
    program.preassign_label_to_next_insn(done);
    Ok(oid_reg)
}

/// `AlterEnum` with `RenameEnumLabel` of `pg_enum.c`: ALTER TYPE ...
/// RENAME VALUE.
fn emit_rename_enum_value(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    old: &str,
    new: &str,
) -> turso_core::Result<()> {
    let stored = find_enum_to_alter(ctx, state, name)?;
    check_label_length(new)?;
    let labels = state.types.labels(stored.oid);
    let renamed = labels
        .iter()
        .find(|existing| existing.label == old)
        .ok_or_else(|| not_an_existing_label(old))?;
    if labels.iter().any(|existing| existing.label == new) {
        return Err(label_exists(new));
    }
    refuse_stored_expressions_with_label(ctx.schema, old)?;
    let enums = open_writer::<PgEnum>(program, ctx.schema)?;
    let row = emit_seek(program, &enums, renamed.oid);
    enums.update(
        program,
        &row,
        &[ENUMLABEL_COLUMN],
        crate::catalog_writer::Duplicates::Refuse,
        |program| {
            program.emit_insn(Insn::String8 {
                value: new.to_string(),
                dest: row.column(ENUMLABEL_COLUMN),
            })
        },
    );
    emit_catalog_apply(
        program,
        EnumLabelRenamed {
            type_oid: stored.oid,
            label_oid: renamed.oid,
            new: new.to_string(),
        },
        vec![],
    );
    Ok(())
}

/// `typenameTypeId` and `checkEnumOwner` of `AlterEnum`: the enum that
/// ALTER TYPE names, which the current role owns.
fn find_enum_to_alter<'a>(
    ctx: &CmdContext<'_>,
    state: &'a SchemaState,
    name: &PgTypeName,
) -> turso_core::Result<&'a StoredType> {
    let found = find_type(ctx.connection, state, name, false)?
        .expect("a type lookup without IF EXISTS finds a type or fails");
    let not_an_enum = |oid: Oid| -> turso_core::Result<&'a StoredType> {
        Err(sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            format!(
                "{} is not an enum",
                format_type(ctx.connection, state, oid)?
            ),
            None,
        ))
    };
    let stored = match found {
        FoundType::Builtin(oid) => return not_an_enum(oid),
        FoundType::User(stored) if stored.typtype != 'e' => return not_an_enum(stored.oid),
        FoundType::User(stored) => stored,
    };
    check_owner(ctx.connection, ctx.schema, state, stored)?;
    Ok(stored)
}

/// The check of the length of a new label of `AddEnumLabel` and
/// `RenameEnumLabel`.
fn check_label_length(label: &str) -> turso_core::Result<()> {
    if label.len() > MAX_NAME_BYTES {
        return Err(dialect_error(
            ERRCODE_INVALID_NAME,
            format!("invalid enum label \"{label}\""),
            Some(format!("Labels must be {MAX_NAME_BYTES} bytes or less.")),
            None,
        ));
    }
    Ok(())
}

fn label_exists(label: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_DUPLICATE_OBJECT,
        format!("enum label \"{label}\" already exists"),
        None,
    )
}

fn not_an_existing_label(label: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("\"{label}\" is not an existing enum label"),
        None,
    )
}

/// The `enumsortorder` that `AddEnumLabel` gives a new label: after the
/// last label, or next to `neighbor` (its label, and whether the new label
/// goes after it). `labels` are the labels of the enum in order.
fn new_label_sort_order(
    labels: &[EnumLabel],
    neighbor: Option<(&str, bool)>,
) -> turso_core::Result<f32> {
    let Some((neighbor, after)) = neighbor else {
        return Ok(labels.last().map_or(1.0, |last| last.sort_order + 1.0));
    };
    let position = labels
        .iter()
        .position(|existing| existing.label == neighbor)
        .ok_or_else(|| not_an_existing_label(neighbor))?;
    let next_to = labels[position].sort_order;
    let other = if after {
        labels.get(position + 1)
    } else {
        position.checked_sub(1).map(|other| &labels[other])
    };
    let Some(other) = other else {
        return Ok(if after { next_to + 1.0 } else { next_to - 1.0 });
    };
    let midpoint = (next_to + other.sort_order) / 2.0;
    if midpoint == next_to || midpoint == other.sort_order {
        // FIXME(pg-user-types): PostgreSQL gives every label of the enum
        // the sort order of its position (RenumberEnumType) and starts
        // again. The update of each row of pg_enum of the type would
        // replace this refusal.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "ALTER TYPE ... ADD VALUE that needs new sort orders for the labels is not supported",
            None,
        ));
    }
    Ok(midpoint)
}

/// Fails when an expression that the schema stores has a string constant
/// with `label` in it.
// FIXME(pg-catalog): PostgreSQL stores an expression as a tree whose
// constant of an enum holds the oid of the label, so a renamed label keeps
// its place in a DEFAULT, a CHECK, an index or a view. tursopg stores the
// text of the expression, where the constant holds the label, and would
// read the old label after RENAME VALUE. Stored expression trees with
// typed constants would replace this refusal. The check looks at each
// string constant, because the text does not say which constants are of
// the enum.
fn refuse_stored_expressions_with_label(schema: &Schema, label: &str) -> turso_core::Result<()> {
    let mut owner_with_label = None;
    turso_core::walk_schema_expressions(
        schema,
        &crate::catalog::PostgresDialect,
        &mut |_, owner, expr| {
            if let turso_core::ast::Expr::Literal(turso_core::ast::Literal::String(text)) = expr {
                if owner_with_label.is_none() && text.contains(label) {
                    owner_with_label = Some(owner.to_string());
                }
            }
            Ok(turso_core::WalkControl::Continue)
        },
    )?;
    match owner_with_label {
        None => Ok(()),
        Some(owner) => Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "ALTER TYPE ... RENAME VALUE of a label that the stored expression of {owner} can name is not supported"
            ),
            None,
        )),
    }
}

/// Moves the cursor of `writer` to the row with `oid` and reads it. The
/// schema state was loaded from the table, so the row must be there.
fn emit_seek(program: &mut ProgramBuilder, writer: &CatalogWriter, oid: Oid) -> RowRegs {
    let oid_reg = program.alloc_register();
    program.emit_int(i64::from(oid), oid_reg);
    writer.seek_row(
        program,
        oid_reg,
        format!("no catalog row has the oid {oid}"),
    )
}

/// A type that a name of DROP TYPE found.
enum FoundType<'a> {
    User(&'a StoredType),
    Builtin(Oid),
}

/// `LookupTypeNameOid` for DROP TYPE: the type that `name` names. None
/// when there is none and `if_exists` skips it.
fn find_type<'a>(
    conn: &Connection,
    state: &'a SchemaState,
    name: &PgTypeName,
    if_exists: bool,
) -> turso_core::Result<Option<FoundType<'a>>> {
    let builtin = || {
        Builtins
            .type_by_name(&name.name, PG_CATALOG_NAMESPACE)
            .map(FoundType::Builtin)
    };
    let found = match name.schema.as_deref() {
        Some("pg_catalog") => builtin(),
        Some(schema) => match lookup_explicit_namespace(conn, schema, if_exists)? {
            Some(namespace) => state
                .types
                .by_name(pg_namespace_oid(namespace), &name.name)
                .map(FoundType::User),
            None => return Ok(None),
        },
        // PostgreSQL searches pg_catalog first when the search path does not
        // name it, or names it first. `session::set_search_path` refuses a
        // path that names it at another place (FIXME(pg-search-path) there).
        None => builtin().or_else(|| {
            conn.search_order()
                .into_iter()
                .filter(|qualifier| {
                    qualifier.target.database_id == MAIN_DB_ID && !qualifier.target.id.is_root()
                })
                .find_map(|qualifier| {
                    state
                        .types
                        .by_name(pg_namespace_oid(qualifier.target.id), &name.name)
                })
                .map(FoundType::User)
        }),
    };
    match found {
        Some(found) => Ok(Some(found)),
        None if if_exists => Ok(None),
        None => {
            let written = match &name.schema {
                Some(schema) => format!("{schema}.{}", name.name),
                None => name.name.clone(),
            };
            Err(sqlstate_error(
                ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{written}\" does not exist"),
                None,
            ))
        }
    }
}

/// The text of the CREATE TABLE or ALTER TABLE statement `sql` with the
/// schema before each type name that has no schema and finds a type outside
/// pg_catalog on the search path of the session, or None when no name needs
/// it. A column definition of the qualified text can go into the stored text
/// of a table as it is. The stored
/// text of a table is read with no search path (only pg_catalog), so it must
/// name such a type with its schema, as PostgreSQL stores `atttypid` and
/// not a name. This covers each type name of the statement: column types,
/// and casts in DEFAULT and CHECK expressions. A built-in type keeps the
/// name that the user wrote.
// FIXME(pg-search-path): A call of a function of a user in a stored DEFAULT,
// CHECK or generated expression is stored with the name that the user
// wrote, which the search path of a later session can make name another
// function. PostgreSQL stores the oid of the function (in the expression
// tree of pg_attrdef or pg_constraint). The qualification of the name needs
// the typed call, which chooses the function.
pub(crate) fn qualify_stored_type_names(
    conn: &Connection,
    sql: &str,
    parse_result: &turso_pg_parser::ParseResult,
) -> turso_core::Result<Option<String>> {
    let names = turso_pg_parser::unqualified_type_names_of_table_statement(parse_result);
    if names.is_empty() {
        return Ok(None);
    }
    let schema = conn.current_schema();
    // Without the state, the database has no catalog tables, so every type
    // is in pg_catalog.
    let Some(state) = schema_state(&schema) else {
        return Ok(None);
    };
    let typer = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(conn));
    let mut splices: Vec<(usize, String)> = Vec::new();
    for (location, name) in names {
        let schema = typer
            .schema_of_type_name(&name)
            .map_err(crate::environment::engine_error)?;
        match schema {
            Some(schema) if schema != "pg_catalog" => splices.push((location, schema)),
            // A name that finds no type stays, and the typer gives its
            // error when it types the column.
            Some(_) | None => {}
        }
    }
    if splices.is_empty() {
        return Ok(None);
    }
    splices.sort_by(|a, b| b.0.cmp(&a.0));
    let mut sql = sql.to_string();
    for (location, schema) in splices {
        sql = turso_pg_parser::qualify_name_at(&sql, location, &schema);
    }
    Ok(Some(sql))
}

/// `format_type_be`: the name of the type `oid` in a message, with its
/// schema when the search path of the session of `conn` does not find it.
fn format_type(conn: &Connection, state: &SchemaState, oid: Oid) -> turso_core::Result<String> {
    state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(conn))
        .format_type_be(oid)
        .map_err(|error| LimboError::InternalError(error.message))
}

/// `getRelationDescription` of `objectaddress.c`: the kind and the name of
/// the relation with the pg_class oid `relation`, with its schema when the
/// search path of the session of `conn` does not find the relation.
fn relation_description(
    conn: &Connection,
    state: &SchemaState,
    relation: Oid,
) -> turso_core::Result<String> {
    let class = state
        .classes
        .get_by_oid(i64::from(relation))
        .expect("the relation of a row type has a class row");
    let kind = match class.relkind {
        RelationKind::Table => "table",
        RelationKind::View => "view",
        RelationKind::MaterializedView => "materialized view",
        RelationKind::Index | RelationKind::Sequence => {
            unreachable!("an index and a sequence have no row type")
        }
    };
    let session = crate::runtime::ConnectionSession::of(conn)?;
    let name = turso_pg_parser::quote_identifier(&class.relname);
    if session.relation_is_visible(relation)? {
        return Ok(format!("{kind} {name}"));
    }
    let schema = session
        .get_namespace_name(pg_namespace_oid(class.relnamespace))?
        .expect("the schema of a relation is in pg_namespace");
    Ok(format!(
        "{kind} {}.{name}",
        turso_pg_parser::quote_identifier(&schema)
    ))
}

/// Fails when the current role does not own the type `stored`, as DROP
/// TYPE needs.
fn check_owner(
    conn: &Connection,
    schema: &Schema,
    state: &SchemaState,
    stored: &StoredType,
) -> turso_core::Result<()> {
    if conn.current_role_is_superuser()
        || crate::roles::schema_roles(schema)
            .has_privileges_of(conn.current_role(), stored.typowner)
    {
        return Ok(());
    }
    Err(sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!(
            "must be owner of type {}",
            format_type(conn, state, stored.oid)?
        ),
        None,
    ))
}

/// `findDependentObjects` and `reportDependentObjects` for a DROP TYPE
/// without CASCADE: fails when a column or a function has the type or its
/// array type.
// FIXME(pg-depend): PostgreSQL finds the objects that depend on a type in
// pg_depend, which tursopg does not have. This finds the columns and the
// functions whose types are the type or its array type. Any other object
// whose stored text names the type, such as a CHECK, a default, a view or a
// policy, makes the statement fail with SQLSTATE 0A000, because it may
// depend on the type. pg_depend rows for each object would replace these searches.
fn check_no_dependents(
    conn: &Connection,
    schema: &Schema,
    state: &SchemaState,
    stored: &StoredType,
    cascade: bool,
) -> turso_core::Result<()> {
    let name = format_type(conn, state, stored.oid)?;
    let array_name = format_type(conn, state, stored.typarray)?;
    let mut array_dependents = Vec::new();
    let mut dependents = Vec::new();
    let mut named_by = Vec::new();
    for namespace in schema.namespace_ids().filter(|id| !id.is_root()) {
        for table in schema.tables(namespace) {
            let Table::BTree(btree) = table.as_ref() else {
                continue;
            };
            if !is_user_relation_name(RelationKind::Table, btree.name.as_str()) {
                continue;
            }
            let class = state
                .classes
                .get_by_name(namespace, btree.name.as_str())
                .expect("a table of a user has a class row");
            let table_name = class.relname.as_str();
            for (details, policy) in class.relpolicies.iter() {
                if [&details.using_sql, &details.check_sql]
                    .into_iter()
                    .flatten()
                    .any(|sql| names_type(sql, &stored.typname))
                {
                    named_by.push(format!("policy {} on table {table_name}", policy.name));
                }
            }
            let dependents_before = dependents.len() + array_dependents.len();
            for column in btree.columns() {
                let Some(value_type) = column.value_type() else {
                    continue;
                };
                let column_name = column.name.as_str();
                if value_type.ty.id.0 == stored.oid {
                    dependents.push(format!(
                        "column {column_name} of table {table_name} depends on type {name}"
                    ));
                } else if value_type.ty.id.0 == stored.typarray {
                    array_dependents.push(format!(
                        "column {column_name} of table {table_name} depends on type {array_name}"
                    ));
                }
            }
            // A column of the type explains its name in the text of the
            // table, so the DROP fails as in PostgreSQL. The text can name
            // the type in other places too, but without CASCADE the DROP
            // fails because of the column.
            let has_column_of_type = dependents.len() + array_dependents.len() > dependents_before;
            if !has_column_of_type && names_type(&btree.to_sql(), &stored.typname) {
                named_by.push(format!("table {table_name}"));
            }
        }
        for (view_name, view) in schema.views(namespace) {
            if names_type(&view.sql, &stored.typname) {
                named_by.push(format!("view {view_name}"));
            }
        }
        for trigger in schema.triggers(namespace) {
            if names_type(&trigger.sql, &stored.typname) {
                named_by.push(format!("trigger {}", trigger.name));
            }
        }
    }
    for (domain, domain_constraints) in state.types.domains_with_constraints() {
        if domain.typbasetype == stored.oid {
            dependents.push(format!(
                "type {} depends on type {name}",
                format_type(conn, state, domain.oid)?
            ));
        }
        // The constraints of the dropped domain go away with it.
        if domain.oid == stored.oid {
            continue;
        }
        for constraint in domain_constraints {
            if constraint
                .check
                .as_deref()
                .is_some_and(|check| names_type(check, &stored.typname))
            {
                named_by.push(format!(
                    "constraint {} on type {}",
                    constraint.name,
                    format_type(conn, state, domain.oid)?
                ));
            }
        }
    }
    for function in state.functions.iter() {
        let definition = &function.definition;
        if definition
            .argument_types
            .iter()
            .chain([&definition.return_type])
            .any(|&oid| oid == stored.oid || oid == stored.typarray)
        {
            named_by.push(format!("function {}", function.name));
        }
    }
    let found: Vec<String> = array_dependents.into_iter().chain(dependents).collect();
    if !found.is_empty() && !cascade && named_by.is_empty() {
        return Err(dialect_error(
            ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
            format!("cannot drop type {name} because other objects depend on it"),
            Some(found.join("\n")),
            Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
        ));
    }
    if !found.is_empty() || !named_by.is_empty() {
        let objects: Vec<String> = found.into_iter().chain(named_by).collect();
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("DROP TYPE {name} of a type that other objects may depend on is not supported"),
            Some(objects.join("\n")),
        ));
    }
    Ok(())
}

/// Whether the SQL text `sql` has the word `name`, in any case, as a name
/// of a type in it would be written.
fn names_type(sql: &str, name: &str) -> bool {
    let is_name_byte = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || byte >= 0x80;
    let sql_lower = sql.to_lowercase();
    let name_lower = name.to_lowercase();
    sql_lower.match_indices(&name_lower).any(|(start, _)| {
        let end = start + name_lower.len();
        let before = sql_lower.as_bytes()[..start].last().copied();
        let after = sql_lower.as_bytes().get(end).copied();
        !before.is_some_and(is_name_byte) && !after.is_some_and(is_name_byte)
    })
}

/// An enum and its array type that CREATE TYPE inserted. The values of the
/// instruction are the oid of the array type, the oid of the enum, and
/// the oid of each label in the order of the statement.
#[derive(Debug)]
struct EnumCreated {
    enum_type: StoredType,
    array_type: StoredType,
    labels: Vec<String>,
}

impl CatalogApply for EnumCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = values
            .iter()
            .map(|value| match value {
                Value::Numeric(Numeric::Integer(oid)) => Oid::try_from(*oid).ok(),
                _ => None,
            })
            .collect::<Option<Vec<Oid>>>()
            .filter(|oids| oids.len() == self.labels.len() + 2)
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "CREATE TYPE read back {values:?} where the oids of the type were written"
                ))
            })?;
        let (array_oid, type_oid) = (oids[0], oids[1]);
        let enum_type = StoredType {
            oid: type_oid,
            typarray: array_oid,
            ..self.enum_type.clone()
        };
        let array_type = StoredType {
            oid: array_oid,
            typelem: type_oid,
            ..self.array_type.clone()
        };
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            types.add_type(enum_type)?;
            types.add_type(array_type)?;
            for (position, (label, &oid)) in self.labels.iter().zip(&oids[2..]).enumerate() {
                types.add_label(
                    type_oid,
                    EnumLabel {
                        oid,
                        sort_order: sort_order(position),
                        label: label.clone(),
                    },
                )?;
            }
            Ok(())
        })
    }
}

/// The row type of a relation and its array type that the statement
/// inserted. The values of the instruction are the oid of the relation, the
/// oid of the array type and the oid of the row type.
#[derive(Debug)]
struct RowTypeCreated {
    row_type: StoredType,
    array_type: StoredType,
}

impl CatalogApply for RowTypeCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = values
            .iter()
            .map(|value| match value {
                Value::Numeric(Numeric::Integer(oid)) => Oid::try_from(*oid).ok(),
                _ => None,
            })
            .collect::<Option<Vec<Oid>>>();
        let Some(&[relation_oid, array_oid, type_oid]) = oids.as_deref() else {
            return Err(LimboError::InternalError(format!(
                "a new relation read back {values:?} where the oids of its row type were written"
            )));
        };
        let row_type = StoredType {
            oid: type_oid,
            typrelid: relation_oid,
            typarray: array_oid,
            ..self.row_type.clone()
        };
        let array_type = StoredType {
            oid: array_oid,
            typelem: type_oid,
            ..self.array_type.clone()
        };
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            types.add_type(row_type)?;
            types.add_type(array_type)
        })
    }
}

/// A change of the row type `oid` of a relation and of its array type,
/// which follow the relation.
#[derive(Debug)]
struct RowTypeChanged {
    oid: Oid,
    change: RowTypeChange,
}

#[derive(Debug)]
enum RowTypeChange {
    /// The new names of the row type and of its array type.
    Name { name: String, array_name: String },
    /// The new owner of both types.
    Owner(RoleId),
}

impl CatalogApply for RowTypeChanged {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            let mut row_type = types
                .by_oid(self.oid)
                .expect("the row type of a relation is in the catalog")
                .clone();
            let mut array_type = types
                .by_oid(row_type.typarray)
                .expect("a row type has its array type in the catalog")
                .clone();
            types.remove_type(row_type.oid);
            types.remove_type(array_type.oid);
            match &self.change {
                RowTypeChange::Name { name, array_name } => {
                    row_type.typname.clone_from(name);
                    array_type.typname.clone_from(array_name);
                }
                RowTypeChange::Owner(owner) => {
                    row_type.typowner = *owner;
                    array_type.typowner = *owner;
                }
            }
            types.add_type(row_type)?;
            types.add_type(array_type)
        })
    }
}

/// A type that a statement deleted, with its array type and labels.
#[derive(Debug)]
struct TypeDropped {
    oid: Oid,
}

impl CatalogApply for TypeDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            let array_oid = types
                .by_oid(self.oid)
                .expect("a dropped type is in the catalog")
                .typarray;
            types.remove_type(self.oid);
            types.remove_type(array_oid);
            Ok(())
        })
    }
}

/// A domain and its array type that CREATE DOMAIN inserted, with its
/// constraints. The values of the instruction are the oid of the array
/// type, the oid of the domain, and the oid of each constraint in the order
/// of the statement.
#[derive(Debug)]
struct DomainCreated {
    domain: StoredType,
    array_type: StoredType,
    constraints: Vec<DomainConstraint>,
}

impl CatalogApply for DomainCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = values
            .iter()
            .map(|value| match value {
                Value::Numeric(Numeric::Integer(oid)) => Oid::try_from(*oid).ok(),
                _ => None,
            })
            .collect::<Option<Vec<Oid>>>()
            .filter(|oids| oids.len() == self.constraints.len() + 2)
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "CREATE DOMAIN read back {values:?} where the oids of the domain were written"
                ))
            })?;
        let (array_oid, type_oid) = (oids[0], oids[1]);
        let domain = StoredType {
            oid: type_oid,
            typarray: array_oid,
            ..self.domain.clone()
        };
        let array_type = StoredType {
            oid: array_oid,
            typelem: type_oid,
            ..self.array_type.clone()
        };
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            types.add_type(domain)?;
            types.add_type(array_type)?;
            for (constraint, &oid) in self.constraints.iter().zip(&oids[2..]) {
                types.add_domain_constraint(
                    type_oid,
                    DomainConstraint {
                        oid,
                        ..constraint.clone()
                    },
                )?;
            }
            Ok(())
        })
    }
}

/// A label that ALTER TYPE ... ADD VALUE inserted. The value of the
/// instruction is the oid of the label.
#[derive(Debug)]
struct EnumLabelAdded {
    type_oid: Oid,
    sort_order: f32,
    label: String,
}

impl CatalogApply for EnumLabelAdded {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oid = match values {
            [Value::Numeric(Numeric::Integer(oid))] => Oid::try_from(*oid).ok(),
            _ => None,
        }
        .ok_or_else(|| {
            LimboError::InternalError(format!(
                "ALTER TYPE read back {values:?} where the oid of the label was written"
            ))
        })?;
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.types).add_label(
                self.type_oid,
                EnumLabel {
                    oid,
                    sort_order: self.sort_order,
                    label: self.label.clone(),
                },
            )
        })
    }
}

/// A label that ALTER TYPE ... RENAME VALUE renamed.
#[derive(Debug)]
struct EnumLabelRenamed {
    type_oid: Oid,
    label_oid: Oid,
    new: String,
}

impl CatalogApply for EnumLabelRenamed {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.types).rename_label(self.type_oid, self.label_oid, &self.new);
            Ok(())
        })
    }
}

/// The enum `type_oid` of the catalog of `typer` with its labels, as the
/// ports read it ([crate::functions::Session::enum_type]). Its name is
/// `format_type_be` in the search path of `typer`. None when the catalog
/// has no such enum.
pub(crate) fn enum_type(
    typer: &Typer,
    types: &TypeCatalog,
    type_oid: Oid,
) -> Option<Arc<EnumType>> {
    let stored = types
        .by_oid(type_oid)
        .filter(|stored| stored.typtype == 'e')?;
    let name = typer
        .format_type_be(stored.oid)
        .unwrap_or_else(|error| panic!("the enum {} has a name: {}", stored.oid, error.message));
    Some(Arc::new(EnumType {
        oid: stored.oid,
        name,
        labels: types
            .labels(stored.oid)
            .iter()
            .map(|label| crate::functions::EnumLabel {
                oid: label.oid,
                sort_order: label.sort_order,
                label: label.label.clone(),
            })
            .collect(),
    }))
}

/// The names of the CHECK constraints of the domain `domain` of `types`, in
/// the order of their names ([crate::functions::Session::domain_check_constraints]).
pub(crate) fn domain_check_constraints(types: &TypeCatalog, domain: Oid) -> Vec<String> {
    types
        .domain_constraints(domain)
        .iter()
        .filter(|constraint| constraint.check.is_some())
        .map(|constraint| constraint.name.clone())
        .collect()
}

/// [enum_type] of the enum that has the label with the pg_enum oid
/// `label`.
pub(crate) fn enum_type_of_label(
    typer: &Typer,
    types: &TypeCatalog,
    label: Oid,
) -> Option<Arc<EnumType>> {
    enum_type(typer, types, types.type_of_label(label)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_array_type_name_is_an_underscore_and_the_name_cut_to_fit() {
        assert_eq!(array_type_name("mood"), "_mood");
        let long = "a".repeat(63);
        assert_eq!(array_type_name(&long), format!("_{}", "a".repeat(62)));
        // A name is cut at the start of a character.
        let wide = format!("{}é", "a".repeat(61));
        assert_eq!(array_type_name(&wide), format!("_{}", "a".repeat(61)));
    }

    #[test]
    fn a_type_name_is_found_as_a_word() {
        assert!(names_type("CREATE TABLE t (m Mood)", "mood"));
        assert!(names_type("SELECT CAST('a' AS mood)", "mood"));
        assert!(!names_type("CREATE TABLE t (moods int)", "mood"));
        assert!(!names_type("CREATE TABLE t (my_mood int)", "mood"));
    }

    #[test]
    fn a_stored_type_row_is_read_back() {
        let enum_type = StoredType {
            oid: 16385,
            typarray: 16384,
            ..StoredType::new_enum("mood", 2200, RoleId::from_stored(10))
        };
        let mut row = enum_type.stored_values().to_vec();
        row[0] = Value::from_i64(16385);
        assert_eq!(StoredType::from_row(&row).unwrap(), enum_type);
    }
}
