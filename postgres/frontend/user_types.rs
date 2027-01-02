//! User types: the `pg_type` and `pg_enum` rows that CREATE TYPE, CREATE DOMAIN
//! and DROP TYPE write. The frontend's catalog checks the statement and
//! emits the bytecode that writes the rows. [`TypeCatalog`] keeps the same rows in
//! memory for the typer. Each write changes it through a [`CatalogApply`], so a
//! rollback undoes it. Oids are taken in the same order as in PostgreSQL.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::functions::lsyscache::format_type_be;
use crate::functions::EnumType;
use crate::typing::{Builtins, Catalog, Oid, TyperState};
use turso_core::dialect::SchemaStateRow;
use turso_core::namespace::NamespaceId;
use turso_core::schema::{Schema, Table};
use turso_core::security::roles::RoleId;
use turso_core::{
    ast, CatalogApply, CatalogEffect, CmdContext, Connection, Insn, LimboError, Numeric,
    ProgramBuilder, Value, MAIN_DB_ID,
};
use turso_pg_catalog::{
    column_position, CatalogTable, PgClass, PgConstraint, PgEnum, PgType, StoredRow,
    PG_CATALOG_NAMESPACE, PG_PROC,
};
use turso_pg_parser::errcodes::{
    ERRCODE_DATATYPE_MISMATCH, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, ERRCODE_DUPLICATE_COLUMN,
    ERRCODE_DUPLICATE_OBJECT, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE,
    ERRCODE_INVALID_NAME, ERRCODE_INVALID_OBJECT_DEFINITION, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_READ_ONLY_SQL_TRANSACTION, ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::type_stmt::{PgCompositeField, PgDomainElement, PgTypeName, PgTypeStmt};

use crate::attributes::{Attribute, ColumnNumbers};
use crate::catalog_columns::{stored_values, PrintedRow};
use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_stored_value, CatalogWriter, RowRegs};
use crate::classes::{class_kind_of_stored_row, ClassCatalog, ClassKind, FIRST_NORMAL_OBJECT_ID};
use crate::depends::{self, Address, Dependency, DependencyKind, ObjectAddress, Oid as DependOid};
use crate::error::{dialect_error, sql_parse_error, sqlstate_error};
use crate::namespace::acl::check_schema_privilege;
use crate::namespace::namespace_oid;
use crate::node_tree::NodeTree;
use crate::oids::emit_allocate_oid;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state, SchemaState};

/// `NAMEDATALEN - 1`: the maximum bytes in a name or an enum label.
const MAX_NAME_BYTES: usize = 63;

/// Column positions in pg_type and pg_enum.
const TYPNAME_COLUMN: usize = column_position(PgType::COLUMNS, "typname");
const TYPOWNER_COLUMN: usize = column_position(PgType::COLUMNS, "typowner");
const TYPRELID_COLUMN: usize = column_position(PgType::COLUMNS, "typrelid");
const TYPELEM_COLUMN: usize = column_position(PgType::COLUMNS, "typelem");
const TYPARRAY_COLUMN: usize = column_position(PgType::COLUMNS, "typarray");
const ENUMTYPID_COLUMN: usize = column_position(PgEnum::COLUMNS, "enumtypid");
const ENUMSORTORDER_COLUMN: usize = column_position(PgEnum::COLUMNS, "enumsortorder");
const ENUMLABEL_COLUMN: usize = column_position(PgEnum::COLUMNS, "enumlabel");

/// Column positions in pg_constraint.
const CONNAME_COLUMN: usize = column_position(PgConstraint::COLUMNS, "conname");
const CONTYPE_COLUMN: usize = column_position(PgConstraint::COLUMNS, "contype");
const CONTYPID_COLUMN: usize = column_position(PgConstraint::COLUMNS, "contypid");
const CONBIN_COLUMN: usize = column_position(PgConstraint::COLUMNS, "conbin");

/// A database's user types, with each enum's labels.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct TypeCatalog {
    by_oid: BTreeMap<Oid, StoredType>,
    oids_by_name: HashMap<(Oid, String), Oid>,
    /// Row types by `typrelid`.
    oids_by_relation: HashMap<Oid, Oid>,
    /// The oids of the relations that are composite types, whose rows in `pg_class` have the
    /// kind `c`. The rows of the tables that use a composite type name it, so the load needs
    /// them before it has the classes.
    composite_relations: BTreeSet<Oid>,
    /// Each enum's labels, by `enumsortorder`.
    labels: HashMap<Oid, Vec<EnumLabel>>,
    /// The enum of each label oid.
    label_types: HashMap<Oid, Oid>,
    /// Each domain's constraints, by name.
    domain_constraints: HashMap<Oid, Vec<DomainConstraint>>,
}

/// A pg_constraint row of a domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DomainConstraint {
    pub(crate) oid: Oid,
    pub(crate) name: String,
    /// The CHECK condition's text. None for NOT NULL.
    pub(crate) check: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
struct EnumLabel {
    oid: Oid,
    sort_order: f32,
    label: String,
}

impl TypeCatalog {
    /// Applies the type rows that a logical log transaction wrote or deleted, in
    /// order. Rows of other tables are ignored. An invalid row is corruption.
    pub(crate) fn with_changed_rows(&self, rows: &[SchemaStateRow]) -> turso_core::Result<Self> {
        // Most transactions change no type, and then the catalog stays as it is.
        if !rows.iter().any(|row| self.is_changed_by(row, rows)) {
            return Ok(self.clone());
        }
        let mut types = self.by_oid.clone();
        let mut composites = self.composite_relations.clone();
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
            if !self.is_changed_by(row, rows) {
                continue;
            }
            let oid = Oid::try_from(row.rowid).map_err(|_| {
                LimboError::Corrupt(format!("the logical log has an invalid row: {row:?}"))
            })?;
            // The stored record has NULL for `oid`, because the rowid holds it.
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
                    if let Some(values) = values {
                        types.insert(oid, stored_type_from_row(&values)?);
                    }
                }
                PgClass::NAME => {
                    composites.remove(&oid);
                    if let Some(values) = values {
                        if is_composite_class_row(&values).ok_or_else(|| {
                            LimboError::Corrupt(format!(
                                "the logical log has an invalid row: {row:?}"
                            ))
                        })? {
                            composites.insert(oid);
                        }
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
                    // A row of a table constraint has no domain.
                    if let Some(values) = values {
                        if let Some(constraint) = domain_constraint_from_row(&values)? {
                            constraints.insert(oid, constraint);
                        }
                    }
                }
            }
        }
        let mut catalog = Self {
            composite_relations: composites,
            ..Self::default()
        };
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

    /// Whether `row`, one of `rows`, changes the types, the labels, the constraints of the
    /// domains or the set of composite relations. A row of `pg_class` does so only when it is, or
    /// was, the row of a composite type: a deleted row may be of one that an earlier row of `rows`
    /// wrote.
    fn is_changed_by(&self, row: &SchemaStateRow, rows: &[SchemaStateRow]) -> bool {
        if row.table == PgType::NAME || row.table == PgEnum::NAME || row.table == PgConstraint::NAME
        {
            return true;
        }
        if row.table != PgClass::NAME {
            return false;
        }
        match &row.values {
            // An invalid row is corruption, which the change reports.
            Some(values) => is_composite_class_row(values).unwrap_or(true),
            None => {
                Oid::try_from(row.rowid).map_or(true, |oid| self.composite_relations.contains(&oid))
                    || rows.iter().any(|other| {
                        other.table == PgClass::NAME
                            && other.rowid == row.rowid
                            && other
                                .values
                                .as_deref()
                                .is_some_and(|values| is_composite_class_row(values) != Some(false))
                    })
            }
        }
    }

    /// Ordered by name.
    fn domain_constraints(&self, domain: Oid) -> &[DomainConstraint] {
        self.domain_constraints
            .get(&domain)
            .map_or(&[], Vec::as_slice)
    }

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
                "{} has an invalid row for type {domain}: {constraint:?}",
                PgConstraint::NAME
            )));
        }
        let position = constraints.partition_point(|other| other.name < constraint.name);
        constraints.insert(position, constraint);
        Ok(())
    }

    /// Whether the class `relation` is a composite type.
    pub(crate) fn is_composite_relation(&self, relation: Oid) -> bool {
        self.composite_relations.contains(&relation)
    }

    /// Whether `stored` is the row type of a relation that is not a composite type. It goes with
    /// its relation, which is the only object that a statement can drop.
    fn is_row_type_of_relation(&self, stored: &StoredType) -> bool {
        stored.typrelid != 0 && !self.is_composite_relation(stored.typrelid)
    }

    pub(crate) fn by_oid(&self, oid: Oid) -> Option<&StoredType> {
        self.by_oid.get(&oid)
    }

    /// The pg_type row `oid`, which must exist.
    fn user_or_builtin(&self, oid: Oid) -> PgType<&str> {
        match self.by_oid(oid) {
            Some(stored) => stored.as_ref(),
            None => *PgType::by_oid(oid)
                .unwrap_or_else(|| panic!("pg_type has no row with the oid {oid}")),
        }
    }

    /// Checks that the row types match `classes`: one per relation that needs one,
    /// and none for other relations. A difference is corruption.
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
        let composites: BTreeSet<Oid> = classes
            .classes()
            .filter(|class| class.relkind == ClassKind::CompositeType)
            .map(|class| Oid::try_from(class.oid).expect("the oid of a class row is an oid"))
            .collect();
        if composites != self.composite_relations {
            return Err(LimboError::Corrupt(format!(
                "the composite types of {} are not those of the relations: {:?} and {composites:?}",
                PgClass::NAME,
                self.composite_relations
            )));
        }
        Ok(())
    }

    /// The row type of a pg_class oid. Indexes and sequences have none.
    pub(crate) fn row_type_of(&self, relation: Oid) -> Option<&StoredType> {
        self.oids_by_relation
            .get(&relation)
            .and_then(|oid| self.by_oid.get(oid))
    }

    /// The types that DROP SCHEMA drops in `namespace`, by name. Array types and the row types
    /// of tables are left out, because they go with their owner.
    fn types_in_schema(&self, namespace: Oid) -> Vec<&StoredType> {
        let mut types: Vec<&StoredType> = self
            .by_oid
            .values()
            .filter(|stored| {
                stored.typnamespace == namespace && !self.is_row_type_of_relation(stored)
            })
            .filter(|stored| {
                self.by_oid
                    .get(&stored.typelem)
                    .is_none_or(|element| element.typarray != stored.oid)
            })
            .collect();
        types.sort_by(|a, b| a.typname.cmp(&b.typname));
        types
    }

    pub(crate) fn by_name(&self, namespace: Oid, name: &str) -> Option<&StoredType> {
        self.oids_by_name
            .get(&(namespace, name.to_string()))
            .and_then(|oid| self.by_oid.get(oid))
    }

    /// Ordered by sort order.
    fn labels(&self, type_oid: Oid) -> &[EnumLabel] {
        self.labels.get(&type_oid).map_or(&[], Vec::as_slice)
    }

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
        self.composite_relations.remove(&stored.typrelid);
        self.oids_by_name
            .remove(&(stored.typnamespace, stored.typname));
        self.oids_by_relation.remove(&stored.typrelid);
        for label in self.labels.remove(&oid).unwrap_or_default() {
            self.label_types.remove(&label.oid);
        }
        self.domain_constraints.remove(&oid);
    }
}

/// The domain and the constraint of a pg_constraint row. None for a row of a
/// table constraint. The rowid is the oid, so `row[0]` is the oid.
fn domain_constraint_from_row(
    row: &[Value],
) -> turso_core::Result<Option<(Oid, DomainConstraint)>> {
    let corrupt = || {
        LimboError::Corrupt(format!(
            "{} has an invalid row: {row:?}",
            PgConstraint::NAME
        ))
    };
    if row.len() != PgConstraint::COLUMNS.len() {
        return Err(corrupt());
    }
    let (
        Value::Numeric(Numeric::Integer(oid)),
        Value::Numeric(Numeric::Integer(domain)),
        Value::Text(name),
        Value::Text(contype),
        conbin,
    ) = (
        &row[0],
        &row[CONTYPID_COLUMN],
        &row[CONNAME_COLUMN],
        &row[CONTYPE_COLUMN],
        &row[CONBIN_COLUMN],
    )
    else {
        return Err(corrupt());
    };
    if *domain == 0 {
        return Ok(None);
    }
    let check = match (contype.as_str(), conbin) {
        ("n", Value::Null) => None,
        ("c", Value::Text(conbin)) => {
            Some(crate::catalog::domain_check_of_stored(conbin.as_str()).ok_or_else(corrupt)?)
        }
        _ => return Err(corrupt()),
    };
    Ok(Some((
        Oid::try_from(*domain).map_err(|_| corrupt())?,
        DomainConstraint {
            oid: Oid::try_from(*oid).map_err(|_| corrupt())?,
            name: name.as_str().to_string(),
            check,
        },
    )))
}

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

/// A user's pg_type row.
type StoredType = PgType<String>;

/// The pg_type oid of `owner`.
fn owner_oid(owner: RoleId) -> Oid {
    Oid::try_from(crate::catalog::role_oid(owner)).expect("the oid of a role is an oid")
}

/// The owner of a user type, which [`stored_type_from_row`] checked.
fn type_owner(stored: &StoredType) -> RoleId {
    crate::catalog::role_id_from_oid(i64::from(stored.typowner))
        .expect("the owner of a stored type is a role")
}

/// An enum row without its oids yet, as `DefineEnum` makes it.
fn new_enum_type(name: &str, namespace: Oid, owner: RoleId) -> StoredType {
    StoredType {
        oid: 0,
        typname: name.to_string(),
        typnamespace: namespace,
        typowner: owner_oid(owner),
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
        typdefaultbin: None,
        typdefault: None,
        typacl: None,
    }
}

/// A domain row without its oids yet, as `DefineDomain` makes it. `declared` has the
/// modifier of the base type and the collation of the domain.
fn new_domain_type(
    name: &str,
    namespace: Oid,
    owner: RoleId,
    base: &PgType<&str>,
    declared: ast::ValueType,
) -> StoredType {
    StoredType {
        oid: 0,
        typname: name.to_string(),
        typnamespace: namespace,
        typowner: owner_oid(owner),
        typlen: base.typlen,
        typbyval: base.typbyval,
        typtype: 'd',
        typcategory: base.typcategory,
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
        typnotnull: false,
        typbasetype: base.oid,
        typtypmod: declared.ty.modifier.0,
        typndims: 0,
        typcollation: declared.collation.0,
        typdefaultbin: None,
        typdefault: None,
        typacl: None,
    }
}

/// A new relation's row type without its oids yet, as `AddNewRelationType` makes it.
fn new_row_type(name: &str, namespace: Oid, owner: RoleId) -> StoredType {
    StoredType {
        oid: 0,
        typname: name.to_string(),
        typnamespace: namespace,
        typowner: owner_oid(owner),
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
        typdefaultbin: None,
        typdefault: None,
        typacl: None,
    }
}

/// The array type of `element`, without its oids yet.
fn new_array_type(element: &StoredType, name: String) -> StoredType {
    StoredType {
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
        // Arrays align on 8 bytes when the element does, else on 4 bytes.
        typalign: if element.typalign == 'd' { 'd' } else { 'i' },
        typstorage: 'x',
        typnotnull: false,
        typbasetype: 0,
        typtypmod: -1,
        typndims: 0,
        typcollation: element.typcollation,
        typdefaultbin: None,
        typdefault: None,
        typacl: None,
    }
}

/// Whether a stored `pg_class` row is the row of a composite type. None when the row has no
/// `relkind` that is the letter of a kind.
fn is_composite_class_row(row: &[Value]) -> Option<bool> {
    Some(class_kind_of_stored_row(row)? == ClassKind::CompositeType)
}

/// A stored pg_type row of a user type. The rowid is the oid, so `row[0]` is the
/// oid and not the NULL of the record.
fn stored_type_from_row(row: &[Value]) -> turso_core::Result<StoredType> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgType::NAME));
    let values = stored_values(row).ok_or_else(corrupt)?;
    let stored = PgType::from_values(&values).ok_or_else(corrupt)?;
    let owner = crate::catalog::role_id_from_oid(i64::from(stored.typowner));
    if owner.is_none_or(|owner| owner == RoleId::PUBLIC)
        || i64::from(stored.oid) < crate::oids::FIRST_NORMAL_OBJECT_ID
    {
        return Err(corrupt());
    }
    Ok(stored)
}

/// The oid of a pg_catalog function that a type row names as an I/O function.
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

/// An underscore and as much of `name` as fits.
fn array_type_name(name: &str) -> String {
    let mut end = name.len().min(MAX_NAME_BYTES - 1);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    format!("_{}", &name[..end])
}

/// Emits the bytecode of a user type statement with the text `sql`.
pub(crate) fn emit_type_statement(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    stmt: &PgTypeStmt,
    sql: &str,
) -> turso_core::Result<CatalogEffect> {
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
    match stmt {
        PgTypeStmt::CreateEnum { name, labels } => {
            emit_create_enum(program, ctx, state, name, labels)?
        }
        PgTypeStmt::CreateComposite { name, fields } => {
            emit_create_composite(program, ctx, state, name, fields)?
        }
        PgTypeStmt::DropType {
            names,
            if_exists,
            cascade,
            domain,
        } => {
            return emit_drop_types(program, ctx, state, names, *if_exists, *cascade, *domain);
        }
        PgTypeStmt::CreateDomain { name, .. } => {
            emit_create_domain(program, ctx, state, name, sql)?
        }
        PgTypeStmt::AddEnumValue {
            name,
            label,
            neighbor,
            if_not_exists,
        } => {
            return emit_add_enum_value(
                program,
                ctx,
                state,
                name,
                label,
                neighbor
                    .as_ref()
                    .map(|(label, after)| (label.as_str(), *after)),
                *if_not_exists,
            );
        }
        PgTypeStmt::RenameEnumValue { name, old, new } => {
            emit_rename_enum_value(program, ctx, state, name, old, new)?
        }
    }
    Ok(CatalogEffect::ChangesCatalog)
}

/// Port of `DefineCompositeType`.
fn emit_create_composite(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    fields: &[PgCompositeField],
) -> turso_core::Result<()> {
    let namespace = creation_namespace(ctx, name)?;
    if let Some(existing) = state
        .types
        .by_name(pg_namespace_oid(namespace), &name.name)
        .filter(|existing| !is_array_of_its_element(state, existing))
    {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("type \"{}\" already exists", existing.typname),
            None,
        ));
    }
    let typer = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(ctx.connection));
    // PostgreSQL counts the fields before it looks at their types.
    ColumnNumbers::of_new_table(fields.len())?;
    for (index, field) in fields.iter().enumerate() {
        if fields[..index].iter().any(|other| other.name == field.name) {
            return Err(sqlstate_error(
                ERRCODE_DUPLICATE_COLUMN,
                format!("column \"{}\" specified more than once", field.name),
                None,
            ));
        }
    }
    // FIXME(pg-usage-check): PostgreSQL needs USAGE on the schema of the type of a field, and
    // refuses with 42501. This lookup does not know the role of the statement, because
    // `CmdContext` does not give the usage role of the resolver to a dialect statement.
    // CREATE DOMAIN and CREATE FUNCTION read their types the same way.
    let types = fields
        .iter()
        .map(|field| typer.type_of_declaration(&field.ty, None))
        .collect::<Result<Vec<_>, _>>()?;
    for (field, ty) in fields.iter().zip(&types) {
        typer.check_attribute_type(&field.name, ty.ty.id.0)?;
    }
    let attributes: Vec<Attribute> = fields
        .iter()
        .zip(types)
        .map(|(field, ty)| Attribute::of_field(field.name.clone(), ty, field.ty.array_dimensions))
        .collect();
    crate::classes::emit_new_composite_type(program, ctx, namespace, &name.name, &attributes)
}

/// Port of `DefineEnum`.
fn emit_create_enum(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    labels: &[String],
) -> turso_core::Result<()> {
    let namespace = creation_namespace(ctx, name)?;
    let typnamespace = pg_namespace_oid(namespace);
    let type_name = name.name.as_str();
    let array_name = new_type_array_name(
        program, ctx.schema, state, namespace, type_name, "an enum", None,
    )?;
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

    let enum_type = new_enum_type(type_name, typnamespace, ctx.connection.current_role());
    let array_type = new_array_type(&enum_type, array_name);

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
    emit_new_type_dependencies(
        program,
        ctx.schema,
        &enum_type,
        type_oid_reg,
        array_oid_reg,
        None,
    )?;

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

/// Fails when `namespace` has a type named `type_name`. Returns the name of the
/// new type's array type. When the type of that name is an array type that
/// PostgreSQL made, it gets another name first, as `moveArrayTypeName` does.
/// `kind` and `hint` are for the error.
fn new_type_array_name(
    program: &mut ProgramBuilder,
    schema: &Schema,
    state: &SchemaState,
    namespace: NamespaceId,
    type_name: &str,
    kind: &str,
    hint: Option<&str>,
) -> turso_core::Result<String> {
    let typnamespace = pg_namespace_oid(namespace);
    let Some(stored) = state.types.by_name(typnamespace, type_name) else {
        return Ok(make_array_type_name(state, typnamespace, type_name, None));
    };
    if !is_array_of_its_element(state, stored) {
        return Err(dialect_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("type \"{type_name}\" already exists"),
            None,
            hint.map(str::to_string),
        ));
    }
    let address = Address::whole(i64::from(PgType::OID), i64::from(stored.oid));
    if !state.depends.dependents(&[address]).normal.is_empty() {
        // FIXME(pg-stored-text): PostgreSQL names a type by oid everywhere, so it can rename
        // an array type that objects use. A table's stored text and a stored expression name
        // the type by name here, so they would read another type after the rename. Stored
        // trees with type oids replace this refusal.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "{kind} with the name of the array type \"{type_name}\", which other objects use, is not supported"
            ),
            None,
        ));
    }
    let moved = make_array_type_name(state, typnamespace, type_name, None);
    let types = open_writer::<PgType>(program, schema)?;
    let row = emit_seek(program, &types, stored.oid);
    types.update(program, &row, &[TYPNAME_COLUMN], |program| {
        program.emit_insn(Insn::String8 {
            value: moved.clone(),
            dest: row.column(TYPNAME_COLUMN),
        })
    });
    emit_catalog_apply(
        program,
        TypeRenamed {
            oid: stored.oid,
            name: moved.clone(),
        },
        vec![],
    );
    Ok(make_array_type_name(
        state,
        typnamespace,
        type_name,
        Some(&moved),
    ))
}

/// Port of `makeArrayTypeName`: an underscore and as much of `name` as fits,
/// with `_1`, `_2` and so on after it when a type has that name. `taken` is a
/// name that the statement gave to a type before.
fn make_array_type_name(
    state: &SchemaState,
    typnamespace: Oid,
    name: &str,
    taken: Option<&str>,
) -> String {
    let mut array_name = array_type_name(name);
    let mut pass = 0;
    while state.types.by_name(typnamespace, &array_name).is_some()
        || taken == Some(array_name.as_str())
    {
        pass += 1;
        array_name =
            turso_pg_parser::translator::make_object_name("", Some(name), &pass.to_string());
    }
    array_name
}

fn sort_order(position: usize) -> f32 {
    (position + 1) as f32
}

const RELATION_TYPE_NAME_HINT: &str = "A relation has an associated type of the same name, \
     so you must use a name that doesn't conflict with any existing type.";

/// Every relation but an index or a sequence has a row type.
fn has_row_type(kind: ClassKind) -> bool {
    match kind {
        ClassKind::Table
        | ClassKind::View
        | ClassKind::MaterializedView
        | ClassKind::CompositeType => true,
        ClassKind::Index | ClassKind::Sequence => false,
    }
}

/// Writes the row type of a new relation and its array type, as
/// `heap_create_with_catalog` does, and returns the register of the oid of the
/// row type. Writes nothing and returns None when the kind has no row type.
pub(crate) fn emit_new_row_type(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    kind: ClassKind,
    namespace: NamespaceId,
    name: &str,
    owner: RoleId,
    relation_oid_reg: usize,
) -> turso_core::Result<Option<usize>> {
    if !has_row_type(kind) {
        return Ok(None);
    }
    let state = schema_state(ctx.schema).ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            "the database has no catalog of types",
            None,
        )
    })?;
    let array_name = new_type_array_name(
        program,
        ctx.schema,
        state,
        namespace,
        name,
        "a relation",
        Some(RELATION_TYPE_NAME_HINT),
    )?;
    let types = open_writer::<PgType>(program, ctx.schema)?;
    let array_oid_reg = emit_allocate_oid(program, ctx)?;
    let type_oid_reg = emit_allocate_oid(program, ctx)?;

    let row_type = new_row_type(name, pg_namespace_oid(namespace), owner);
    let array_type = new_array_type(&row_type, array_name);

    let row = emit_type_row(program, &types, &row_type, type_oid_reg);
    copy(program, relation_oid_reg, row.column(TYPRELID_COLUMN));
    copy(program, array_oid_reg, row.column(TYPARRAY_COLUMN));
    types.insert(program, &row);

    let row = emit_type_row(program, &types, &array_type, array_oid_reg);
    copy(program, type_oid_reg, row.column(TYPELEM_COLUMN));
    types.insert(program, &row);
    emit_new_type_dependencies(
        program,
        ctx.schema,
        &row_type,
        type_oid_reg,
        array_oid_reg,
        Some((relation_oid_reg, kind)),
    )?;

    emit_catalog_apply(
        program,
        RowTypeCreated {
            row_type,
            array_type,
            composite: kind.is_standalone_type(),
        },
        vec![relation_oid_reg, array_oid_reg, type_oid_reg],
    );
    Ok(Some(type_oid_reg))
}

/// Deletes a relation's row type and its array type, if it has one.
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
    emit_delete_type_dependencies(program, schema, stored)?;
    emit_catalog_apply(program, TypeDropped { oid: stored.oid }, vec![]);
    Ok(())
}

/// Renames a relation's row type and its array type with the relation.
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
    let typnamespace = pg_namespace_oid(namespace);
    // A relation that takes the name of its own array type moves the array type
    // out of the way with the rename of the array type itself, as
    // `RenameTypeInternal` does.
    let takes_own_array_name = state
        .types
        .by_name(typnamespace, new_name)
        .is_some_and(|other| other.oid == stored.typarray);
    let (array_name, renames) = if takes_own_array_name {
        let array_name = make_array_type_name(state, typnamespace, new_name, None);
        let renames = [
            (stored.typarray, array_name.clone()),
            (stored.oid, new_name.to_string()),
        ];
        (array_name, renames)
    } else {
        let array_name = new_type_array_name(
            program,
            schema,
            state,
            namespace,
            new_name,
            "a relation",
            None,
        )?;
        let renames = [
            (stored.oid, new_name.to_string()),
            (stored.typarray, array_name.clone()),
        ];
        (array_name, renames)
    };
    let types = open_writer::<PgType>(program, schema)?;
    for (oid, name) in renames {
        let row = emit_seek(program, &types, oid);
        types.update(program, &row, &[TYPNAME_COLUMN], |program| {
            program.emit_insn(Insn::String8 {
                value: name.to_string(),
                dest: row.column(TYPNAME_COLUMN),
            })
        });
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

/// Gives a relation's row type and its array type the relation's new owner.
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
        types.update(program, &row, &[TYPOWNER_COLUMN], |program| {
            program.emit_int(crate::catalog::role_oid(owner), row.column(TYPOWNER_COLUMN))
        });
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

/// Whether `row` is the row type, or its array, of a relation that the schema
/// does not have yet. CREATE TABLE AS writes these before its query runs, and the
/// query must not see them.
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

/// See [`TypeCatalog::row_type_of`].
fn row_type_of(schema: &Schema, relation: i64) -> Option<&StoredType> {
    let relation = Oid::try_from(relation).ok()?;
    schema_state(schema)?.types.row_type_of(relation)
}

/// Whether `stored` is the array type that CREATE TYPE made with a user type.
fn is_array_of_its_element(state: &SchemaState, stored: &StoredType) -> bool {
    stored.typelem != 0
        && state
            .types
            .by_oid(stored.typelem)
            .is_some_and(|element| element.typarray == stored.oid)
}

/// Emits a pg_type row. The caller fills in the other type oids and inserts it.
/// Emits the rows of pg_depend of a new type, whose oid is in
/// `type_oid_reg`, and of its array type, whose oid is in `array_oid_reg`,
/// as `GenerateTypeDependencies` records them. The row type of a table or
/// a view is a part of the relation in `relation`. The class of a composite
/// type is a part of its row type, which depends on its schema, as any other
/// type does. A domain depends on its base type. The array type is a part
/// of its element type.
fn emit_new_type_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    stored: &StoredType,
    type_oid_reg: usize,
    array_oid_reg: usize,
    relation: Option<(usize, ClassKind)>,
) -> turso_core::Result<()> {
    let address = ObjectAddress::of_type(DependOid::Register(type_oid_reg));
    let mut dependencies = vec![Dependency {
        dependent: ObjectAddress::of_type(DependOid::Register(array_oid_reg)),
        referenced: address,
        kind: DependencyKind::Internal,
    }];
    match relation {
        // The class of a composite type has the row type as its part, and the row type
        // belongs to a schema.
        Some((relation_oid_reg, kind)) if kind.is_standalone_type() => dependencies.extend([
            Dependency {
                dependent: ObjectAddress::relation(DependOid::Register(relation_oid_reg)),
                referenced: address,
                kind: DependencyKind::Internal,
            },
            Dependency {
                dependent: address,
                referenced: ObjectAddress::namespace(i64::from(stored.typnamespace)),
                kind: DependencyKind::Normal,
            },
        ]),
        Some((relation_oid_reg, _)) => dependencies.push(Dependency {
            dependent: address,
            referenced: ObjectAddress::relation(DependOid::Register(relation_oid_reg)),
            kind: DependencyKind::Internal,
        }),
        None => dependencies.push(Dependency {
            dependent: address,
            referenced: ObjectAddress::namespace(i64::from(stored.typnamespace)),
            kind: DependencyKind::Normal,
        }),
    }
    if stored.typtype == 'd' {
        dependencies.push(Dependency {
            dependent: address,
            referenced: ObjectAddress::of_type(DependOid::Value(i64::from(stored.typbasetype))),
            kind: DependencyKind::Normal,
        });
    }
    depends::emit_dependencies(program, schema, dependencies)
}

/// Emits the deletion of the rows of pg_depend of the type `stored` and of
/// its array type.
fn emit_delete_type_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    stored: &StoredType,
) -> turso_core::Result<()> {
    depends::emit_delete_dependencies_of(
        program,
        schema,
        i64::from(PgType::OID),
        &[i64::from(stored.oid), i64::from(stored.typarray)],
    )
}

fn emit_type_row(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    stored: &StoredType,
    oid_reg: usize,
) -> RowRegs {
    let row = writer.alloc_row(program);
    copy(program, oid_reg, row.rowid);
    let mut values = Vec::new();
    stored.write_values(&mut PrintedRow(&mut values));
    // The rowid holds the oid, so the `oid` column is NULL.
    for (position, value) in values.into_iter().enumerate().skip(1) {
        if !matches!(value, Value::Null) {
            emit_stored_value(program, value, row.column(position));
        }
    }
    row
}

/// Takes oids until one is even, as `EnumValuesCreate` does. Even oids let
/// `enum_cmp` compare labels by oid.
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

fn pg_namespace_oid(namespace: NamespaceId) -> Oid {
    Oid::try_from(namespace_oid(namespace)).expect("the oid of a schema is an oid")
}

/// Port of `DefineDomain`. `sql` is the text of the CREATE DOMAIN statement.
fn emit_create_domain(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    sql: &str,
) -> turso_core::Result<()> {
    let namespace = creation_namespace(ctx, name)?;
    let PgTypeStmt::CreateDomain {
        base,
        base_text,
        collation,
        elements,
        ..
    } = crate::session::create_domain_with_resolved_names(ctx.connection, sql)?
    else {
        unreachable!("`{sql}` is a CREATE DOMAIN statement");
    };
    let typnamespace = pg_namespace_oid(namespace);
    let domain_name = name.name.as_str();
    let array_name = new_type_array_name(
        program,
        ctx.schema,
        state,
        namespace,
        domain_name,
        "a domain",
        None,
    )?;
    let typer = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(ctx.connection));
    let base_type = typer.type_of_declaration(&base, None)?;
    let base_row = state.types.user_or_builtin(base_type.ty.id.0);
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
    // FIXME(pg-domains): PostgreSQL accepts a domain over an array, a composite type or a
    // range. Each needs its own code here.
    let refused_base = match base_row.typtype {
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
    typer.check_type_is_ported(base_row.oid, |name| {
        format!("domain \"{domain_name}\" has unsupported base type {name}")
    })?;
    let declared = match &collation {
        Some(collation) => typer.type_with_collation(base_type, collation)?,
        None => base_type,
    };
    let mut domain = new_domain_type(
        domain_name,
        typnamespace,
        ctx.connection.current_role(),
        &base_row,
        declared,
    );
    // The first loop of DefineDomain.
    let mut default_uses = None;
    let mut null_defined = false;
    let mut not_null = false;
    for element in &elements {
        match element {
            PgDomainElement::Default { .. } if default_uses.is_some() => {
                return Err(sqlstate_error(
                    ERRCODE_SYNTAX_ERROR,
                    "multiple default expressions",
                    None,
                ))
            }
            PgDomainElement::Default { expression } => {
                default_uses = Some(set_domain_default(ctx, namespace, &mut domain, expression)?)
            }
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
                return Err(sqlstate_error(*sqlstate, *message, None))
            }
        }
    }
    domain.typnotnull = not_null;
    // DefineDomain starts with the DEFAULT of the base type, which a DEFAULT element replaces.
    let default_uses = match default_uses {
        Some(uses) => uses,
        None => inherit_default(ctx, namespace, &mut domain, &base_row)?,
    };
    // The second loop of DefineDomain: the constraints, in statement order.
    let constraint_names = std::cell::OnceCell::new();
    let mut constraints: Vec<DomainConstraint> = Vec::new();
    let mut check_uses = Vec::new();
    for element in &elements {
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
            // ChooseConstraintName: a name that no constraint of the schema has.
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
                let expr = domain_check_expr(condition, &domain, &state.types)?;
                let analyzed = ctx.analyze_new_expression(
                    namespace,
                    turso_core::AnalyzedExpression::DomainCheck,
                    &expr,
                )?;
                // A domain CHECK reads no column.
                let stored = NodeTree::of_analyzed(analyzed, &[], &ColumnNumbers::default())?;
                check_uses.push(crate::depends::ExpressionUses::of(&stored));
                ctx.check_domain_constraint(expr)?;
                Some(condition.clone())
            }
            None => {
                check_uses.push(crate::depends::ExpressionUses::default());
                None
            }
        };
        constraints.push(DomainConstraint {
            oid: 0,
            name: constraint_name,
            check,
        });
    }
    let array_type = new_array_type(&domain, array_name);

    let types = open_writer::<PgType>(program, ctx.schema)?;
    let array_oid_reg = emit_allocate_oid(program, ctx)?;
    let type_oid_reg = emit_allocate_oid(program, ctx)?;

    let row = emit_type_row(program, &types, &domain, type_oid_reg);
    copy(program, array_oid_reg, row.column(TYPARRAY_COLUMN));
    types.insert(program, &row);

    let row = emit_type_row(program, &types, &array_type, array_oid_reg);
    copy(program, type_oid_reg, row.column(TYPELEM_COLUMN));
    types.insert(program, &row);
    emit_new_type_dependencies(
        program,
        ctx.schema,
        &domain,
        type_oid_reg,
        array_oid_reg,
        None,
    )?;
    // GenerateTypeDependencies: the type depends on what its DEFAULT uses.
    let address = ObjectAddress::of_type(DependOid::Register(type_oid_reg));
    let uses = default_uses.dependencies(address, DependOid::Value(0), DependencyKind::Normal);
    depends::emit_dependencies(program, ctx.schema, uses)?;

    let constraint_oid_regs = constraints
        .iter()
        .zip(check_uses)
        .map(|(constraint, uses)| {
            crate::constraints::emit_new_domain_constraint(
                program,
                ctx,
                &constraint.name,
                i64::from(typnamespace),
                constraint.check.as_deref(),
                type_oid_reg,
                uses,
            )
        })
        .collect::<turso_core::Result<Vec<_>>>()?;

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

/// The schema to create the type `name` in. Fails if the current role does not have CREATE on it.
fn creation_namespace(ctx: &CmdContext<'_>, name: &PgTypeName) -> turso_core::Result<NamespaceId> {
    let (schema, namespace) =
        crate::sql_functions::creation_namespace(ctx.connection, name.schema.as_deref(), "a type")?;
    check_schema_privilege(ctx.connection, &schema, turso_core::ast::Privilege::Create)?;
    Ok(namespace)
}

fn conflicting_null_constraints() -> LimboError {
    sqlstate_error(
        ERRCODE_SYNTAX_ERROR,
        "conflicting NULL/NOT NULL constraints",
        None,
    )
}

/// The stored form of `pg_type.typdefaultbin`.
// FIXME(pg-catalog): PostgreSQL stores the expression tree in typdefaultbin. The tree is already
// converted to the base type, so the checks of `d1` run first for the DEFAULT of `d2 AS d1`. Here
// the DEFAULT is converted only to `d2`, so the error names `d2`, and a NOT NULL of `d2` fails
// before a CHECK of `d1`.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDomainDefault {
    /// The text of the DEFAULT with each type and each regclass constant as its statement
    /// resolved it.
    domaindefault: String,
    /// The base type of the domain, to which the DEFAULT is converted. `pg_get_expr` gets only
    /// this value, not the domain.
    basetype: Oid,
    basetypmod: i32,
    basecollation: Oid,
}

impl StoredDomainDefault {
    /// The DEFAULT of the type `row`. None when it has none.
    fn of_type(row: &PgType<&str>) -> Option<Self> {
        let text = row.typdefault?;
        if PgType::by_oid(row.oid).is_some() {
            // FIXME(pg-catalog): PostgreSQL reads typdefaultbin. Here the text in typdefault,
            // which PostgreSQL printed from it, is parsed again. Example:
            // `CURRENT_TIMESTAMP(2)` of information_schema.time_stamp.
            return Some(Self {
                domaindefault: text.to_string(),
                basetype: row.typbasetype,
                basetypmod: row.typtypmod,
                basecollation: row.typcollation,
            });
        }
        let stored = row
            .typdefaultbin
            .expect("a domain with typdefault has typdefaultbin");
        Some(serde_json::from_str(stored).expect("typdefaultbin of a domain is its stored form"))
    }

    fn expr(&self) -> turso_core::Result<ast::Expr> {
        turso_pg_parser::type_stmt::domain_default(&self.domaindefault).map_err(sql_parse_error)
    }

    /// The column that has this DEFAULT for PostgreSQL's cookDefault: it has the name of the
    /// domain, which errors show, and its base type.
    fn column(&self, domain_name: &str) -> turso_core::schema::Column {
        let mut column = turso_core::schema::Column::new(
            domain_name.to_string(),
            String::new(),
            None,
            None,
            turso_core::schema::Type::Blob,
            None,
            Default::default(),
        );
        column.set_value_type(ast::ValueType {
            ty: ast::DialectType {
                id: ast::TypeId(self.basetype),
                modifier: ast::TypeMod(self.basetypmod),
            },
            collation: ast::CollationId(self.basecollation),
        });
        column
    }

    /// The DEFAULT bound and typed for the domain `domain_name`, which a new statement stores.
    fn analyze(
        &self,
        ctx: &CmdContext<'_>,
        namespace: NamespaceId,
        domain_name: &str,
    ) -> turso_core::Result<ast::Expr> {
        let column = self.column(domain_name);
        let what = turso_core::AnalyzedExpression::Default(&column);
        ctx.analyze_new_expression(namespace, what, &self.expr()?)
    }

    /// The DEFAULT as PostgreSQL prints it.
    fn print(
        &self,
        conn: &Connection,
        mode: crate::ruleutils::PrintMode,
    ) -> turso_core::Result<String> {
        crate::ruleutils::print_stored_expression(
            conn,
            // A DEFAULT names no table and no VALUE, so its namespace is not read.
            NamespaceId::ROOT,
            turso_core::AnalyzedExpression::Default(&self.column("")),
            &self.expr()?,
            mode,
        )
    }
}

/// The cookDefault part of `DefineDomain`: checks the DEFAULT `expression`, sets it in `domain`
/// and returns what it uses. PostgreSQL does not store a DEFAULT that is a NULL constant.
fn set_domain_default(
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    domain: &mut StoredType,
    expression: &str,
) -> turso_core::Result<crate::depends::ExpressionUses> {
    let default = StoredDomainDefault {
        domaindefault: expression.to_string(),
        basetype: domain.typbasetype,
        basetypmod: domain.typtypmod,
        basecollation: domain.typcollation,
    };
    ctx.check_domain_default(default.expr()?, &default.column(&domain.typname))?;
    let analyzed = default.analyze(ctx, namespace, &domain.typname)?;
    if is_null_constant(&analyzed) {
        return Ok(crate::depends::ExpressionUses::default());
    }
    let text = default.print(ctx.connection, crate::ruleutils::PrintMode::ONE_LINE)?;
    store_domain_default(domain, &default, text, analyzed)
}

/// Gives `domain` the DEFAULT of its base type, and returns what that uses. Example: a column of
/// `d2` gets 7 after `CREATE DOMAIN d1 AS int DEFAULT 7` and `CREATE DOMAIN d2 AS d1`.
fn inherit_default(
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    domain: &mut StoredType,
    base: &PgType<&str>,
) -> turso_core::Result<crate::depends::ExpressionUses> {
    let Some(default) = StoredDomainDefault::of_type(base) else {
        return Ok(crate::depends::ExpressionUses::default());
    };
    let text = base.typdefault.expect("a type with a DEFAULT has its text");
    let analyzed = default.analyze(ctx, namespace, &domain.typname)?;
    // PostgreSQL copies the text. Printing it again could give another text, because a printed
    // name has its schema only when the current search_path does not find it.
    store_domain_default(domain, &default, text.to_string(), analyzed)
}

/// Sets `typdefault` and `typdefaultbin` of `domain`, and returns what the DEFAULT uses.
/// - `text`: `default` as PostgreSQL prints it.
/// - `analyzed`: `default` after [`StoredDomainDefault::analyze`].
fn store_domain_default(
    domain: &mut StoredType,
    default: &StoredDomainDefault,
    text: String,
    analyzed: ast::Expr,
) -> turso_core::Result<crate::depends::ExpressionUses> {
    domain.typdefault = Some(text);
    domain.typdefaultbin =
        Some(serde_json::to_string(default).expect("strings and numbers serialize"));
    // A DEFAULT reads no column.
    let stored = NodeTree::of_analyzed(analyzed, &[], &ColumnNumbers::default())?;
    Ok(crate::depends::ExpressionUses::of(&stored))
}

/// Whether `expr` is a NULL constant, as the DEFAULT `NULL` of a domain over int is.
fn is_null_constant(expr: &ast::Expr) -> bool {
    matches!(expr, ast::Expr::Typed(typed)
        if matches!(**typed, ast::Typed::Const { value: ast::Datum::Null, .. }))
}

/// The constraints that a value of `domain` must pass, as `load_domaintype_info` collects them:
/// those of `domain` and of each domain under it. The checks of a base domain come before
/// those of the domain over it, and the checks of one domain are sorted by name.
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
    let mut constraints = if types.user_or_builtin(stored.typbasetype).typtype == 'd' {
        domain_constraints(types, stored.typbasetype)?
    } else {
        turso_core::dialect::DomainConstraints {
            not_null: false,
            checks: Vec::new(),
        }
    };
    constraints.not_null |= stored.typnotnull;
    // FIXME(pg-catalog): PostgreSQL stores a check as a tree with oids. Here each
    // statement parses the text and binds the names again.
    for constraint in types.domain_constraints(domain) {
        let Some(condition) = constraint.check.as_deref() else {
            continue;
        };
        constraints.checks.push(turso_core::dialect::DomainCheck {
            name: constraint.name.clone(),
            expr: domain_check_expr(condition, stored, types)?,
        });
    }
    Ok(constraints)
}

/// Port of `get_typdefault`: the unbound DEFAULT of a type. None when it has no DEFAULT.
pub(crate) fn type_default(types: &TypeCatalog, ty: Oid) -> turso_core::Result<Option<ast::Expr>> {
    StoredDomainDefault::of_type(&types.user_or_builtin(ty))
        .map(|default| default.expr())
        .transpose()
}

/// The DEFAULT of a domain as PostgreSQL prints it. None when `stored` is not a value of
/// `typdefaultbin`.
pub(crate) fn domain_default_text(
    conn: &Connection,
    stored: &str,
    mode: crate::ruleutils::PrintMode,
) -> Option<turso_core::Result<String>> {
    let default: StoredDomainDefault = serde_json::from_str(stored).ok()?;
    Some(default.print(conn, mode))
}

/// The constraints of a built-in information_schema domain.
fn builtin_domain_constraints(
    domain: &PgType,
) -> turso_core::Result<turso_core::dialect::DomainConstraints> {
    assert_eq!(domain.typtype, 'd', "a CoerceToDomain node names a domain");
    // FIXME(pg-catalog): built-in domain CHECKs are only in conbin, which nothing
    // here reads.
    if builtin_domain_has_check(domain.oid) {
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

/// The unbound CHECK condition, with `VALUE` typed as the domain's base type. `types` has the
/// base type when a user made it.
pub(crate) fn domain_check_expr(
    condition: &str,
    domain: &StoredType,
    types: &TypeCatalog,
) -> turso_core::Result<turso_core::ast::Expr> {
    use turso_core::ast;
    let mut expr = turso_pg_parser::type_stmt::domain_check(condition).map_err(sql_parse_error)?;
    // domainAddCheckConstraint: VALUE has the collation of the base type, not the one of the
    // COLLATE clause of the domain.
    let base_collation = types.user_or_builtin(domain.typbasetype).typcollation;
    let value = ast::Typed::CoerceToDomainValue {
        ty: ast::DialectType {
            id: ast::TypeId(domain.typbasetype),
            modifier: ast::TypeMod(domain.typtypmod),
        },
        collation: ast::CollationId(base_collation),
    };
    turso_core::walk_expr_mut(&mut expr, &mut |node: &mut ast::Expr| {
        if matches!(node, ast::Expr::Id(name) if name.as_str() == "value") {
            *node = ast::Expr::Typed(Box::new(value.clone()));
        }
        Ok(turso_core::WalkControl::Continue)
    })?;
    Ok(expr)
}

/// DROP TYPE: deletes the rows of the types. As in PostgreSQL, first finds all the names and checks
/// the owners, and then reports the first type, in the order of the names, that cannot be dropped.
fn emit_drop_types(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    names: &[turso_core::ast::Type],
    if_exists: bool,
    cascade: bool,
    domain: bool,
) -> turso_core::Result<CatalogEffect> {
    let mut found: Vec<FoundType<'_>> = Vec::new();
    for name in names {
        let Some(ty) = find_type(ctx.connection, state, name, if_exists)? else {
            continue;
        };
        let is_domain = matches!(ty, FoundType::User(stored) if stored.typtype == 'd');
        if domain && !is_domain {
            // get_object_address_type: TypeNameToString of the written name.
            return Err(sqlstate_error(
                ERRCODE_WRONG_OBJECT_TYPE,
                format!(
                    "\"{}\" is not a domain",
                    crate::typing::type_name_to_string(name)
                ),
                None,
            ));
        }
        check_owner(ctx.connection, ctx.schema, state, &ty)?;
        found.push(ty);
    }
    let named: Vec<Address> = found
        .iter()
        .map(|ty| match ty {
            FoundType::User(stored) => type_address(stored.oid),
            FoundType::Builtin(oid) => type_address(*oid),
        })
        .collect();
    let mut dropped: Vec<&StoredType> = Vec::new();
    for ty in found {
        let stored = match ty {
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
        if is_array_of_its_element(state, stored) {
            // CASCADE of an earlier name can reach the element, and then the array type goes with it.
            let earlier: Vec<Address> = dropped.iter().map(|ty| type_address(ty.oid)).collect();
            let goes_with_an_earlier_type = state
                .depends
                .dependents(&earlier)
                .parts
                .contains(&type_address(stored.oid));
            if named.contains(&type_address(stored.typelem)) || goes_with_an_earlier_type {
                continue;
            }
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
        if state.types.is_row_type_of_relation(stored) {
            // A row type belongs to its relation, so only the relation can drop it.
            let relation = crate::depends::relation_description(
                ctx.connection,
                state,
                i64::from(stored.typrelid),
            )?;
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
    if dropped.is_empty() {
        return Ok(CatalogEffect::ChangesNothing);
    }
    let dropped = with_dependent_domains(ctx.connection, state, &named, dropped, cascade)?;
    let types = open_writer::<PgType>(program, ctx.schema)?;
    let enums = open_writer::<PgEnum>(program, ctx.schema)?;
    for stored in dropped {
        if state.types.is_composite_relation(stored.typrelid) {
            let class = state
                .classes
                .get_by_oid(i64::from(stored.typrelid))
                .expect("a composite type has a class row");
            crate::classes::emit_drop_composite_type(program, ctx, class)?;
            continue;
        }
        // Labels and domain constraints go with the type.
        for label in state.types.labels(stored.oid) {
            let row = emit_seek(program, &enums, label.oid);
            enums.delete(program, &row);
        }
        crate::constraints::emit_drop_constraints(
            program,
            ctx.schema,
            state
                .types
                .domain_constraints(stored.oid)
                .iter()
                .map(|constraint| i64::from(constraint.oid))
                .collect(),
        )?;
        for oid in [stored.oid, stored.typarray] {
            let row = emit_seek(program, &types, oid);
            types.delete(program, &row);
        }
        emit_delete_type_dependencies(program, ctx.schema, stored)?;
        emit_catalog_apply(program, TypeDropped { oid: stored.oid }, vec![]);
    }
    Ok(CatalogEffect::ChangesCatalog)
}

/// ALTER TYPE ... ADD VALUE.
fn emit_add_enum_value(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    state: &SchemaState,
    name: &PgTypeName,
    label: &str,
    neighbor: Option<(&str, bool)>,
    if_not_exists: bool,
) -> turso_core::Result<CatalogEffect> {
    let stored = find_enum_to_alter(ctx, state, name)?;
    check_label_length(label)?;
    let labels = state.types.labels(stored.oid);
    if labels.iter().any(|existing| existing.label == label) {
        // FIXME(pg-notice): PostgreSQL sends a "skipping" NOTICE. The frontend sends no notices.
        if if_not_exists {
            return Ok(CatalogEffect::ChangesNothing);
        }
        return Err(label_exists(label));
    }
    let sort_order = new_label_sort_order(labels, neighbor)?;
    // The new oid is the largest, so it sorts right unless an even label sorts after
    // it. Then it gets an odd oid, and enum_cmp compares by sort order.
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
    Ok(CatalogEffect::ChangesCatalog)
}

/// Workaround: fails when an index key has this enum's type, or a domain over it.
/// An odd label makes enum_cmp read the catalog, and an MVCC index keeps the old
/// catalog. Its comparisons cannot fail, so they must not meet a new label.
// FIXME(pg-opfamily): PostgreSQL reloads pg_enum when a label is not found.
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
    // The key's type, or the type of the elements of an array key: `array_cmp` compares
    // the elements with the comparison function of their type.
    let compared_type = |oid: Oid| {
        let oid = base_type(oid);
        match state.types.by_oid(oid).filter(|ty| ty.typelem != 0) {
            Some(array) => base_type(array.typelem),
            None => oid,
        }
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
                            .is_some_and(|ty| compared_type(ty.ty.id.0) == stored.oid)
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

/// Takes oids until one is odd when `odd`, else even.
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
    // The counter gives each oid once, so the next one has the other parity.
    let next_reg = emit_allocate_oid(program, ctx)?;
    copy(program, next_reg, oid_reg);
    program.preassign_label_to_next_insn(done);
    Ok(oid_reg)
}

/// ALTER TYPE ... RENAME VALUE.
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
    refuse_stored_expressions_with_label(ctx.schema, state, old)?;
    let enums = open_writer::<PgEnum>(program, ctx.schema)?;
    let row = emit_seek(program, &enums, renamed.oid);
    enums.update(program, &row, &[ENUMLABEL_COLUMN], |program| {
        program.emit_insn(Insn::String8 {
            value: new.to_string(),
            dest: row.column(ENUMLABEL_COLUMN),
        })
    });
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

/// The enum that ALTER TYPE names. Fails unless the current role owns it.
fn find_enum_to_alter<'a>(
    ctx: &CmdContext<'_>,
    state: &'a SchemaState,
    name: &PgTypeName,
) -> turso_core::Result<&'a StoredType> {
    // ALTER TYPE names the type with any_name, which has no array bounds and no modifiers.
    let written = turso_core::ast::Type {
        namespace: name.schema.clone(),
        name: name.name.clone(),
        size: None,
        array_dimensions: 0,
    };
    let found = find_type(ctx.connection, state, &written, false)?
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
    check_owner(ctx.connection, ctx.schema, state, &FoundType::User(stored))?;
    Ok(stored)
}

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

/// A new label's `enumsortorder`: after the last label, or next to `neighbor`.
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
        // FIXME(pg-user-types): PostgreSQL renumbers all labels (RenumberEnumType) and
        // tries again.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "ALTER TYPE ... ADD VALUE that needs new sort orders for the labels is not supported",
            None,
        ));
    }
    Ok(midpoint)
}

/// Fails when a stored expression has a string constant that contains `label`.
// FIXME(pg-catalog): PostgreSQL stores enum constants by oid, so a renamed label
// still works. Stored text keeps the old label. Every string constant is checked,
// because the text does not say which are enums.
fn refuse_stored_expressions_with_label(
    schema: &Schema,
    state: &SchemaState,
    label: &str,
) -> turso_core::Result<()> {
    let mut owner_with_label = None;
    let mut visit = |owner: &dyn std::fmt::Display, expr: &ast::Expr| {
        let names_label = matches!(expr, ast::Expr::Literal(ast::Literal::String(text))
            if text.contains(label));
        if owner_with_label.is_none() && names_label {
            owner_with_label = Some(owner.to_string());
        }
        Ok(turso_core::WalkControl::Continue)
    };
    turso_core::walk_schema_expressions(
        schema,
        &crate::catalog::PostgresDialect,
        &mut |_, owner, expr| visit(&owner, expr),
    )?;
    // The engine's schema does not have the DEFAULT and the CHECK constraints of domains.
    for (domain, constraints) in state.types.domains_with_constraints() {
        if let Some(default) = type_default(&state.types, domain.oid)? {
            let owner = format!("domain {}", domain.typname);
            turso_core::walk_expr(&default, &mut |expr| visit(&owner, expr))?;
        }
        for constraint in constraints {
            let Some(condition) = constraint.check.as_deref() else {
                continue;
            };
            let condition = domain_check_expr(condition, domain, &state.types)?;
            let owner = format!(
                "constraint {} of domain {}",
                constraint.name, domain.typname
            );
            turso_core::walk_expr(&condition, &mut |expr| visit(&owner, expr))?;
        }
    }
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

/// Seeks to the row with `oid` and reads it. The row must exist.
fn emit_seek(program: &mut ProgramBuilder, writer: &CatalogWriter, oid: Oid) -> RowRegs {
    let oid_reg = program.alloc_register();
    program.emit_int(i64::from(oid), oid_reg);
    writer.seek_row(
        program,
        oid_reg,
        format!("no catalog row has the oid {oid}"),
    )
}

enum FoundType<'a> {
    User(&'a StoredType),
    Builtin(Oid),
}

/// The type that DROP TYPE or ALTER TYPE names, as `LookupTypeName` finds it: `t[]` names the
/// array type of `t`, and a type modifier goes to the typmodin function of the type. None when
/// it is missing and `if_exists` is set.
fn find_type<'a>(
    conn: &Connection,
    state: &'a SchemaState,
    written: &turso_core::ast::Type,
    if_exists: bool,
) -> turso_core::Result<Option<FoundType<'a>>> {
    let typer = state
        .typer()
        .role_typer(conn.current_role(), crate::typer::session_search_path(conn));
    match typer.lookup_type_name(written, if_exists)? {
        Some((row, _)) => Ok(Some(match state.types.by_oid(row.oid) {
            Some(stored) => FoundType::User(stored),
            None => FoundType::Builtin(row.oid),
        })),
        None if if_exists => Ok(None),
        None => Err(sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!(
                "type \"{}\" does not exist",
                crate::typing::type_name_to_string(written)
            ),
            None,
        )),
    }
}

/// `sql` with each unqualified user type name qualified.
/// Stored text is read with only pg_catalog on the search_path.
// FIXME(pg-search-path): user function calls in stored expressions keep the
// written name, which a later search_path can resolve to another function.
pub(crate) fn qualify_stored_type_names<'a>(
    conn: &Connection,
    sql: Cow<'a, str>,
    parse_result: turso_pg_parser::ParseResult,
) -> turso_core::Result<(Cow<'a, str>, turso_pg_parser::ParseResult)> {
    let names = turso_pg_parser::unqualified_type_names_of_table_statement(&parse_result);
    if names.is_empty() {
        return Ok((sql, parse_result));
    }
    let schema = conn.current_schema();
    // Without the state there are no catalog tables, so every type is in pg_catalog.
    let Some(state) = schema_state(&schema) else {
        return Ok((sql, parse_result));
    };
    let typer = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(conn));
    let mut splices: Vec<(usize, String)> = Vec::new();
    for (location, name) in names {
        let schema = typer.schema_of_type_name(&name)?;
        match schema {
            Some(schema) if schema != "pg_catalog" => splices.push((location, schema)),
            // The typer reports an unknown name when it types the column.
            Some(_) | None => {}
        }
    }
    if splices.is_empty() {
        return Ok((sql, parse_result));
    }
    splices.sort_by(|a, b| b.0.cmp(&a.0));
    let mut sql = sql.into_owned();
    for (location, schema) in splices {
        sql = turso_pg_parser::qualify_name_at(&sql, location, &schema);
    }
    let parse_result = turso_pg_parser::parse(&sql).map_err(sql_parse_error)?;
    Ok((Cow::Owned(sql), parse_result))
}

/// `format_type_be`: the type's name, qualified when the search_path does not find it.
pub(crate) fn format_type(
    conn: &Connection,
    state: &SchemaState,
    oid: Oid,
) -> turso_core::Result<String> {
    let typer = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(conn));
    format_type_be(&typer, oid).map_err(|error| LimboError::InternalError(error.to_string()))
}

/// Fails when the current role does not own the type. The message names the element type
/// of an array type (`aclcheck_error_type`).
fn check_owner(
    conn: &Connection,
    schema: &Schema,
    state: &SchemaState,
    found: &FoundType<'_>,
) -> turso_core::Result<()> {
    if conn.current_role_is_superuser() {
        return Ok(());
    }
    let reported = match found {
        FoundType::User(stored) => {
            if crate::roles::schema_roles(schema)
                .has_privileges_of(conn.current_role(), type_owner(stored))
            {
                return Ok(());
            }
            if is_array_of_its_element(state, stored) {
                stored.typelem
            } else {
                stored.oid
            }
        }
        // The bootstrap superuser owns every built-in type.
        FoundType::Builtin(oid) => Builtins
            .type_by_oid(*oid)
            .and_then(|found| Builtins.type_by_oid(found.typelem))
            .filter(|element| element.typarray == *oid)
            .map_or(*oid, |element| element.oid),
    };
    Err(sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!(
            "must be owner of type {}",
            format_type(conn, state, reported)?
        ),
        None,
    ))
}

/// The types that DROP TYPE of the types `dropped` deletes: `dropped`, and with CASCADE the
/// domains that depend on them in pg_depend. Without CASCADE, fails with 2BP01 when another
/// object depends on one of them. With CASCADE, fails with 0A000 when an object that is not a
/// domain depends on one of them. `named` has each name of the statement, also an array type and
/// a type that is named twice, because PostgreSQL chooses the text of the error by their number.
fn with_dependent_domains<'a>(
    conn: &Connection,
    state: &'a SchemaState,
    named: &[Address],
    mut dropped: Vec<&'a StoredType>,
    cascade: bool,
) -> turso_core::Result<Vec<&'a StoredType>> {
    let targets: Vec<Address> = dropped
        .iter()
        .map(|stored| type_address(stored.oid))
        .collect();
    let mut dependents = state.depends.dependents(&targets);
    depends::ignore_objects_of_removal_scope(conn, state, &mut dependents)?;
    let as_domain = |object: Address| {
        if object.catalog_oid != i64::from(PgType::OID) {
            return None;
        }
        let oid = Oid::try_from(object.oid).expect("the oid of a type is an oid");
        state
            .types
            .by_oid(oid)
            .filter(|stored| stored.typtype == 'd')
    };
    // None when an object that is not a domain depends on the types.
    let domains: Option<Vec<&StoredType>> = dependents
        .normal
        .iter()
        .map(|(object, _)| as_domain(*object))
        .collect();
    // DROP SCHEMA ... CASCADE runs this statement in a removal scope, and replaces a 2BP01 error
    // with an error that names the schema.
    if !cascade || (domains.is_none() && conn.removal_scope().is_some()) {
        depends::refuse_drop_with_dependents(conn, state, named, &dependents)?;
    }
    let Some(domains) = domains else {
        // FIXME(pg-depend): PostgreSQL drops each object that depends on the type. Here
        // CASCADE drops only domains. The drop of a column, a default, a constraint and the
        // other kinds of objects replaces this refusal.
        let objects = dependents
            .normal
            .iter()
            .map(|(object, _)| depends::object_description(conn, state, *object))
            .collect::<turso_core::Result<Vec<_>>>()?;
        let names = dropped
            .iter()
            .map(|stored| format_type(conn, state, stored.oid))
            .collect::<turso_core::Result<Vec<_>>>()?;
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "DROP TYPE {} of a type that other objects may depend on is not supported",
                names.join(", ")
            ),
            Some(objects.join("\n")),
        ));
    };
    dropped.extend(domains);
    assert!(
        dependents
            .parts
            .iter()
            .all(|part| dropped.iter().any(|stored| goes_with(state, stored, part))),
        "only the array types, the classes of composite types and the constraints of domains go \
         with the types: {:?}",
        dependents.parts
    );
    Ok(dropped)
}

/// Whether the object `part` goes with the type `stored` when a DROP drops it: its array type, the
/// class of a composite type, or a constraint of a domain.
fn goes_with(state: &SchemaState, stored: &StoredType, part: &Address) -> bool {
    *part == type_address(stored.typarray)
        || state.types.is_composite_relation(stored.typrelid)
            && *part == Address::whole(i64::from(PgClass::OID), i64::from(stored.typrelid))
        || part.catalog_oid == i64::from(PgConstraint::OID)
            && state
                .types
                .domain_constraints(stored.oid)
                .iter()
                .any(|constraint| i64::from(constraint.oid) == part.oid)
}

/// The names of the types that DROP SCHEMA drops in `namespace`, each after the types of the
/// schema that depend on it.
pub(crate) fn types_in_drop_order(state: &SchemaState, namespace: Oid) -> Vec<String> {
    let types = state.types.types_in_schema(namespace);
    let address = |stored: &StoredType| type_address(stored.oid);
    let targets: Vec<Address> = types.iter().map(|stored| address(stored)).collect();
    state
        .depends
        .drop_order(&targets)
        .into_iter()
        .map(|target| {
            let stored = types.iter().find(|stored| address(stored) == target);
            stored
                .expect("a target of the order is a type of the schema")
                .typname
                .clone()
        })
        .collect()
}

fn type_address(oid: Oid) -> Address {
    Address::whole(i64::from(PgType::OID), i64::from(oid))
}

/// The `count` oids that `statement` wrote, from the values of its
/// `CatalogApply` instruction.
fn written_oids(values: &[Value], count: usize, statement: &str) -> turso_core::Result<Vec<Oid>> {
    values
        .iter()
        .map(|value| match value {
            Value::Numeric(Numeric::Integer(oid)) => Oid::try_from(*oid).ok(),
            _ => None,
        })
        .collect::<Option<Vec<Oid>>>()
        .filter(|oids| oids.len() == count)
        .ok_or_else(|| {
            LimboError::InternalError(format!(
                "{statement} read back {values:?} where {count} oids were written"
            ))
        })
}

/// Instruction values: array oid, enum oid, then each label oid in statement order.
#[derive(Debug)]
struct EnumCreated {
    enum_type: StoredType,
    array_type: StoredType,
    labels: Vec<String>,
}

impl CatalogApply for EnumCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = written_oids(values, self.labels.len() + 2, "CREATE TYPE")?;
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

/// Instruction values: relation oid, array oid, row type oid.
#[derive(Debug)]
struct RowTypeCreated {
    row_type: StoredType,
    array_type: StoredType,
    composite: bool,
}

impl CatalogApply for RowTypeCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = written_oids(values, 3, "a new relation")?;
        let (relation_oid, array_oid, type_oid) = (oids[0], oids[1], oids[2]);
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
            if self.composite {
                types.composite_relations.insert(relation_oid);
            }
            types.add_type(row_type)?;
            types.add_type(array_type)
        })
    }
}

/// A change of a relation's row type and its array type.
#[derive(Debug)]
struct RowTypeChanged {
    oid: Oid,
    change: RowTypeChange,
}

#[derive(Debug)]
enum RowTypeChange {
    Name { name: String, array_name: String },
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
                    row_type.typowner = owner_oid(*owner);
                    array_type.typowner = owner_oid(*owner);
                }
            }
            types.add_type(row_type)?;
            types.add_type(array_type)
        })
    }
}

/// A dropped type, with its array type and labels.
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

/// Instruction values: array oid, domain oid, then each constraint oid in
/// statement order.
#[derive(Debug)]
struct DomainCreated {
    domain: StoredType,
    array_type: StoredType,
    constraints: Vec<DomainConstraint>,
}

impl CatalogApply for DomainCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = written_oids(values, self.constraints.len() + 2, "CREATE DOMAIN")?;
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

/// Instruction value: the label oid.
#[derive(Debug)]
struct EnumLabelAdded {
    type_oid: Oid,
    sort_order: f32,
    label: String,
}

impl CatalogApply for EnumLabelAdded {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oid = written_oids(values, 1, "ALTER TYPE")?[0];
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

/// A new name of a type.
#[derive(Debug)]
struct TypeRenamed {
    oid: Oid,
    name: String,
}

impl CatalogApply for TypeRenamed {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            let mut stored = types
                .by_oid(self.oid)
                .expect("a renamed type is in the catalog")
                .clone();
            types.remove_type(stored.oid);
            stored.typname.clone_from(&self.name);
            types.add_type(stored)
        })
    }
}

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

/// The enum and its labels for the ports ([crate::functions::Session::enum_type]).
/// Its name is formatted with `typer`'s search_path.
pub(crate) fn enum_type(
    typer: &TyperState,
    types: &TypeCatalog,
    type_oid: Oid,
) -> Option<Arc<EnumType>> {
    let stored = types
        .by_oid(type_oid)
        .filter(|stored| stored.typtype == 'e')?;
    let name = format_type_be(typer, stored.oid)
        .unwrap_or_else(|error| panic!("the enum {} has a name: {error}", stored.oid));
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

/// See [crate::functions::Session::domain_has_check].
pub(crate) fn domain_has_check(types: &TypeCatalog, domain: Oid) -> bool {
    builtin_domain_has_check(domain)
        || types
            .domain_constraints(domain)
            .iter()
            .any(|constraint| constraint.check.is_some())
}

fn builtin_domain_has_check(domain: Oid) -> bool {
    turso_pg_catalog::PG_CONSTRAINT
        .iter()
        .any(|constraint| constraint.contypid == domain)
}

/// [enum_type] of the enum that has this label oid.
pub(crate) fn enum_type_of_label(
    typer: &TyperState,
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
        // A name is cut at a character boundary.
        let wide = format!("{}é", "a".repeat(61));
        assert_eq!(array_type_name(&wide), format!("_{}", "a".repeat(61)));
    }

    /// After each type statement, the catalog in memory is the catalog that a
    /// reopen builds from the stored rows: from the logical log with MVCC, and
    /// from the tables without it.
    #[test]
    fn each_type_statement_leaves_the_catalog_that_a_reopen_reads() {
        let dir = tempfile::tempdir().unwrap();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let open = |path: &str, mvcc: bool| {
            let file = io
                .open_file(path, turso_core::OpenFlags::default(), true)
                .unwrap();
            let options = turso_core::OpenOptions::new(Arc::new(crate::catalog::PostgresDialect))
                .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
                    file,
                )))
                .db_opts(turso_core::DatabaseOpts::new().with_mvcc(mvcc));
            let mut state = crate::OpenDatabaseState::default();
            let db = loop {
                match crate::open_database_async(
                    &mut state,
                    io.clone(),
                    path,
                    &options,
                    turso_core::ConnectOpts::new(turso_core::SessionRole::Superuser),
                )
                .unwrap()
                {
                    turso_core::IOResult::Done(db) => break db,
                    turso_core::IOResult::IO(completions) => completions.wait(io.as_ref()).unwrap(),
                }
            };
            let conn = crate::session::PgConnection::connect(&db).unwrap();
            (db, conn)
        };
        let types = |conn: &crate::session::PgConnection| {
            schema_state(&conn.inner().current_schema())
                .unwrap()
                .types
                .clone()
        };
        let statements = [
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "ALTER TYPE mood ADD VALUE 'happy'",
            "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'",
            "ALTER TYPE mood RENAME VALUE 'sad' TO 'blue'",
            "CREATE DOMAIN positive AS int NOT NULL CHECK (VALUE > 0)",
            "CREATE DOMAIN short AS text CONSTRAINT short_length CHECK (length(VALUE) < 5)",
            "CREATE DOMAIN seven AS int DEFAULT 3 + 4",
            "CREATE TYPE gone AS ENUM ('x', 'y')",
            "DROP TYPE gone",
            "CREATE DOMAIN gone_domain AS int CHECK (VALUE <> 0)",
            "DROP DOMAIN gone_domain",
            "CREATE TABLE t (m mood, p positive)",
            "ALTER TABLE t RENAME TO u",
            "CREATE ROLE alice",
            "ALTER TABLE u OWNER TO alice",
            "CREATE TABLE dropped (x int)",
            "DROP TABLE dropped",
        ];
        for mvcc in [true, false] {
            let path = dir.path().join(format!("types-mvcc-{mvcc}.db"));
            let path = path.to_str().unwrap();
            for sql in statements {
                let (db, conn) = open(path, mvcc);
                conn.execute(sql).unwrap();
                let in_memory = types(&conn);
                conn.close().unwrap();
                drop(conn);
                drop(db);
                let (_db, conn) = open(path, mvcc);
                assert_eq!(in_memory, types(&conn), "MVCC {mvcc}, after {sql}");
            }
        }
    }

    #[test]
    fn a_stored_type_row_is_read_back() {
        let enum_type = StoredType {
            oid: 16385,
            typarray: 16384,
            ..new_enum_type("mood", 2200, RoleId::from_stored(10))
        };
        let mut row = Vec::new();
        enum_type.write_values(&mut PrintedRow(&mut row));
        assert_eq!(stored_type_from_row(&row).unwrap(), enum_type);
    }
}
