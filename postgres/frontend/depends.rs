//! The rows of `pg_depend`: the dependencies between objects.
//!
//! `pg_depend` is a catalog of [`crate::catalog_table`]. The statement that
//! makes an object inserts the rows of its dependencies in the stored
//! table, and the statement that drops the object deletes them. A row says
//! that the object `(classid, objid, objsubid)` depends on the object
//! `(refclassid, refobjid, refobjsubid)`: `classid` is the oid of the
//! catalog that lists the object, `objid` its oid there, and `objsubid` the
//! number of a column of a table, or 0 for the whole object.
//!
//! These objects have rows:
//!
//! | object | depends on | `deptype` |
//! |---|---|---|
//! | table, sequence | its schema | `n` |
//! | column of a table | its type | `n` |
//! | index of a PRIMARY KEY or UNIQUE constraint | the constraint | `i` |
//! | other index | each key column, or the table for an expression | `a` |
//! | constraint | each of its columns, or the table when it has none | `a` |
//! | foreign key | each referenced column, the index of the referenced key | `n` |
//! | constraint of a domain | the domain | `a` |
//! | column default | its column | `a`, or `i` for a generated column |
//! | `_RETURN` rule of a view | the view | `i` |
//! | `_RETURN` rule of a view | each relation that the view reads | `n` |
//! | sequence that a column owns | the column | `a`, or `i` for an identity column |
//! | policy | its table | `a` |
//! | type | its schema, or the relation of a row type | `n`, `i` for a row type |
//! | array type | its element type | `i` |
//! | domain | its base type | `n` |
//! | function | its schema, the types of its parameters and result | `n` |
//!
//! A stored expression also depends on what it uses ([`ExpressionUses`]):
//! the types, functions, operators and relations, with `n`, and the columns
//! of its own table. A column that an index uses has `a`, and a column that
//! a CHECK, a generated column or a policy uses has `n`. A dependency on a
//! pinned object, which initdb made, has no row.
//!
//! The load of the schema state reads only the rows of the owned sequences,
//! and gives each sequence its owner (see [`SequenceOwner`]).
//!
//! `pg_depend` has no `oid` column and no unique index. Its built-in rows
//! have no key, so a stored row has the next rowid of the table, and a
//! statement finds the rows of an object with a scan.
//!
//! The number of a column is its position in the table. A statement that
//! drops a column of a table deletes the rows that name the column, and
//! writes the new `refobjsubid` of each row that names a later column.

use turso_core::schema::{Column, Schema};
use turso_core::{
    ast, BranchOffset, CmpInsFlags, CollationSeq, Insn, LimboError, Numeric, ProgramBuilder,
    Result, Value, WalkControl,
};
use turso_pg_catalog::{
    CatalogTable, PgAttrdef, PgClass, PgConstraint, PgDepend, PgNamespace, PgOperator, PgPolicy,
    PgProc, PgRewrite, PgType,
};

use std::sync::Arc;

use turso_core::CatalogApply;

use turso_core::schema::RelationKind;
use turso_core::Connection;
use turso_pg_catalog::errcodes::ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST;

use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates};
use crate::classes::RelationClass;
use crate::error::dialect_error;
use crate::functions::lsyscache::TypeLookup as _;
use crate::functions::lsyscache::{REGCLASSOID, REGPROCEDUREOID, REGPROCOID, REGTYPEOID};
use crate::functions::CatalogLookup as _;
use crate::schema_state::SchemaState;
use crate::schema_state::{change_schema_state, emit_catalog_apply};
use turso_core::dialect::DroppedRelation;
use turso_core::namespace::NamespaceId;

const CLASSID_COLUMN: usize = 0;
const OBJID_COLUMN: usize = 1;
const OBJSUBID_COLUMN: usize = 2;
const REFCLASSID_COLUMN: usize = 3;
const REFOBJID_COLUMN: usize = 4;
const REFOBJSUBID_COLUMN: usize = 5;
const DEPTYPE_COLUMN: usize = 6;

/// The oid of `pg_class`.
pub(crate) const PG_CLASS_OID: i64 = PgClass::OID as i64;

/// `pg_depend.deptype`: how an object depends on another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DependencyKind {
    Normal,
    Auto,
    Internal,
}

impl DependencyKind {
    /// The kind letter. A `"char"` is stored as text of one character.
    fn stored(self) -> &'static str {
        match self {
            Self::Normal => "n",
            Self::Auto => "a",
            Self::Internal => "i",
        }
    }
}

/// The oid of an object. A statement has the oid of an object that it
/// creates only in a register.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Oid {
    Value(i64),
    Register(usize),
}

/// What a row of `pg_depend` names an object by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjectAddress {
    /// The oid of the catalog that lists the object.
    catalog_oid: i64,
    oid: Oid,
    /// The number of a column of a table, 0 for the whole object.
    column_number: i64,
}

impl ObjectAddress {
    fn whole(catalog_oid: i64, oid: Oid) -> Self {
        Self {
            catalog_oid,
            oid,
            column_number: 0,
        }
    }

    /// A table, index, sequence or view.
    pub(crate) fn relation(oid: Oid) -> Self {
        Self::whole(PG_CLASS_OID, oid)
    }

    /// The column `column_number` of the table `table_oid`. The number 0
    /// names the whole table.
    pub(crate) fn column(table_oid: Oid, column_number: i64) -> Self {
        Self {
            column_number,
            ..Self::relation(table_oid)
        }
    }

    pub(crate) fn constraint(oid: Oid) -> Self {
        Self::whole(i64::from(PgConstraint::OID), oid)
    }

    /// The default of a column, a row of `pg_attrdef`.
    pub(crate) fn column_default(oid: Oid) -> Self {
        Self::whole(i64::from(PgAttrdef::OID), oid)
    }

    /// The `_RETURN` rule of a view, a row of `pg_rewrite`.
    pub(crate) fn rule(oid: Oid) -> Self {
        Self::whole(i64::from(PgRewrite::OID), oid)
    }

    pub(crate) fn of_type(oid: Oid) -> Self {
        Self::whole(i64::from(PgType::OID), oid)
    }

    pub(crate) fn namespace(oid: i64) -> Self {
        Self::whole(i64::from(PgNamespace::OID), Oid::Value(oid))
    }

    pub(crate) fn policy(oid: Oid) -> Self {
        Self::whole(i64::from(PgPolicy::OID), oid)
    }

    pub(crate) fn function(oid: Oid) -> Self {
        Self::whole(i64::from(PgProc::OID), oid)
    }

    fn operator(oid: i64) -> Self {
        Self::whole(i64::from(PgOperator::OID), Oid::Value(oid))
    }

    /// Whether initdb made the object, so that no row of pg_depend names it.
    fn is_pinned(&self) -> bool {
        let Oid::Value(oid) = self.oid else {
            return false;
        };
        match (u32::try_from(self.catalog_oid), u32::try_from(oid)) {
            (Ok(catalog), Ok(oid)) => turso_pg_catalog::is_pinned_object(catalog, oid),
            _ => false,
        }
    }
}

/// What a stored expression uses, as PostgreSQL's
/// `find_expr_references_walker` finds it in the typed tree: the objects,
/// and the columns of the expression's own table. Each one is in the list
/// once.
#[derive(Debug, Default)]
pub(crate) struct ExpressionUses {
    objects: Vec<ObjectAddress>,
    /// The numbers of the columns. The first column has 1.
    columns: Vec<i64>,
}

impl ExpressionUses {
    /// The uses of `analyzed`, a stored expression that
    /// `analyze_new_expression` typed. A call of an SQL function is a use
    /// of the function and not of what its body uses.
    pub(crate) fn of(mut analyzed: ast::Expr) -> Result<Self> {
        crate::ruleutils::keep_calls(&mut analyzed)?;
        let mut uses = Self::default();
        turso_core::walk_expr(&analyzed, &mut |node: &ast::Expr| {
            match node {
                ast::Expr::Column { column, .. } => uses.add_column(*column as i64 + 1),
                ast::Expr::Typed(typed) => uses.add_typed(typed),
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(uses)
    }

    fn add_typed(&mut self, typed: &ast::Typed) {
        use ast::Typed;
        let type_of = |id: ast::TypeId| ObjectAddress::of_type(Oid::Value(i64::from(id.0)));
        let uses = match typed {
            Typed::Const { value, ty, .. } => {
                let value = match value {
                    ast::Datum::Integer(oid) => Some(Oid::Value(*oid)),
                    _ => None,
                };
                // A constant of an oid type also uses the object that it names.
                let named = value.and_then(|oid| match ty.id.0 {
                    REGCLASSOID => Some(ObjectAddress::relation(oid)),
                    REGTYPEOID => Some(ObjectAddress::of_type(oid)),
                    REGPROCOID | REGPROCEDUREOID => Some(ObjectAddress::function(oid)),
                    _ => None,
                });
                [Some(type_of(ty.id)), named]
            }
            Typed::Param { ty, .. } | Typed::Relabel { ty, .. } | Typed::ArrayCoerce { ty, .. } => {
                [Some(type_of(ty.id)), None]
            }
            Typed::CoerceViaIo { ty, .. }
            | Typed::CoerceToDomain { ty, .. }
            | Typed::Row { ty, .. } => [Some(type_of(*ty)), None],
            Typed::Func { function, .. } | Typed::Aggregate { function, .. } => [
                Some(ObjectAddress::function(Oid::Value(i64::from(function.0)))),
                None,
            ],
            Typed::Op { operator, .. }
            | Typed::DistinctFrom { operator, .. }
            | Typed::NullIf { operator, .. }
            | Typed::ScalarArrayOp { operator, .. } => {
                [Some(ObjectAddress::operator(i64::from(operator.0))), None]
            }
            _ => [None, None],
        };
        for object in uses.into_iter().flatten() {
            if !self.objects.contains(&object) {
                self.objects.push(object);
            }
        }
    }

    /// Adds the uses of `other` that this list does not have.
    pub(crate) fn extend(&mut self, other: Self) {
        for object in other.objects {
            if !self.objects.contains(&object) {
                self.objects.push(object);
            }
        }
        for number in other.columns {
            self.add_column(number);
        }
    }

    fn add_column(&mut self, number: i64) {
        if !self.columns.contains(&number) {
            self.columns.push(number);
        }
    }

    /// The dependencies of `dependent` on what it uses: a normal one on
    /// each object, and one of `column_kind` on each column of the table
    /// `table_oid`.
    pub(crate) fn dependencies(
        self,
        dependent: ObjectAddress,
        table_oid: Oid,
        column_kind: DependencyKind,
    ) -> impl Iterator<Item = Dependency> {
        let columns = self
            .columns
            .into_iter()
            .map(move |column_number| Dependency {
                dependent,
                referenced: ObjectAddress::column(table_oid, column_number),
                kind: column_kind,
            });
        let objects = self.objects.into_iter().map(move |referenced| Dependency {
            dependent,
            referenced,
            kind: DependencyKind::Normal,
        });
        columns.chain(objects)
    }
}

/// One row of `pg_depend`: `dependent` depends on `referenced`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Dependency {
    pub(crate) dependent: ObjectAddress,
    pub(crate) referenced: ObjectAddress,
    pub(crate) kind: DependencyKind,
}

/// The dependencies of `dependent` on each column of `columns` of the
/// table `table_oid`: one for each number, or one on the whole table when
/// there is no number. The number 0 also names the whole table.
pub(crate) fn column_dependencies(
    dependent: ObjectAddress,
    table_oid: Oid,
    mut columns: Vec<i64>,
    kind: DependencyKind,
) -> impl Iterator<Item = Dependency> {
    if columns.is_empty() {
        columns.push(0);
    }
    columns.sort_unstable();
    columns.dedup();
    columns.into_iter().map(move |column_number| Dependency {
        dependent,
        referenced: ObjectAddress::column(table_oid, column_number),
        kind,
    })
}

/// The dependencies of the columns `columns` of the table `table_oid` on
/// their types. `first_number` is the number of the first column.
pub(crate) fn column_type_dependencies<'a>(
    table_oid: Oid,
    first_number: i64,
    columns: impl IntoIterator<Item = &'a Column>,
) -> Vec<Dependency> {
    columns
        .into_iter()
        .zip(first_number..)
        .map(|(column, number)| {
            let ty = column
                .value_type()
                .expect("the typer gives each column of a PostgreSQL table its type");
            Dependency {
                dependent: ObjectAddress::column(table_oid, number),
                referenced: ObjectAddress::of_type(Oid::Value(i64::from(ty.ty.id.0))),
                kind: DependencyKind::Normal,
            }
        })
        .collect()
}

/// The column that owns a sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SequenceOwner {
    pub(crate) table_oid: i64,
    /// The number of the column in the table. The first column has 1.
    pub(crate) column_number: i64,
    /// [`DependencyKind::Internal`] for the sequence of an identity column,
    /// [`DependencyKind::Auto`] for any other sequence.
    pub(crate) kind: DependencyKind,
}

/// The query that reads the rows of the stored table of `pg_depend` that
/// say that a relation depends on a column of a table, or None when the
/// database has no such table. These are the rows of the owned sequences
/// and of the indexes.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgDepend::NAME)
        .then(|| {
            format!(
                "SELECT objid, objsubid, refobjid, refobjsubid, deptype FROM {} \
                 WHERE classid = {PG_CLASS_OID} AND refclassid = {PG_CLASS_OID} AND refobjsubid > 0",
                PgDepend::NAME
            )
        })
}

/// The oid of the relation of `row`, a row that [`schema_state_query`]
/// read, and the column that it depends on as the owner of a sequence.
/// Stored rows are input from disk, so an invalid row is corruption.
pub(crate) fn relation_and_owner(row: &[Value]) -> Result<(i64, SequenceOwner)> {
    let integer = |value: &Value| match value {
        Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
        _ => None,
    };
    let kind_of = |letter: &Value| match letter {
        Value::Text(letter) => [DependencyKind::Auto, DependencyKind::Internal]
            .into_iter()
            .find(|kind| kind.stored() == letter.as_str()),
        _ => None,
    };
    (|| {
        let [relation_oid, object_column, table_oid, column_number, letter] = row else {
            return None;
        };
        let owner = SequenceOwner {
            table_oid: integer(table_oid).filter(|oid| *oid > 0)?,
            column_number: integer(column_number).filter(|number| *number > 0)?,
            kind: kind_of(letter)?,
        };
        let relation_oid = integer(relation_oid).filter(|oid| *oid > 0)?;
        (integer(object_column)? == 0).then_some((relation_oid, owner))
    })()
    .ok_or_else(|| LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgDepend::NAME)))
}

/// An object as a row of pg_depend names it, with its oid known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Address {
    /// The oid of the catalog that lists the object.
    pub(crate) catalog_oid: i64,
    pub(crate) oid: i64,
    /// The number of a column of a table, 0 for the whole object.
    column_number: i64,
}

impl Address {
    pub(crate) fn whole(catalog_oid: i64, oid: i64) -> Self {
        Self {
            catalog_oid,
            oid,
            column_number: 0,
        }
    }

    /// Whether `self` is `object`, or a column of `object` when `object`
    /// is a whole object.
    fn is_part_of(&self, object: &Address) -> bool {
        self.catalog_oid == object.catalog_oid
            && self.oid == object.oid
            && (object.column_number == 0 || self.column_number == object.column_number)
    }
}

/// One stored row of pg_depend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StoredDependency {
    dependent: Address,
    referenced: Address,
    kind: DependencyKind,
}

/// The rows of pg_depend of the objects of users, loaded as a part of the
/// schema state, in the order of their writes.
#[derive(Debug, Clone, Default)]
pub(crate) struct DependCatalog {
    rows: Vec<StoredDependency>,
}

/// What a DROP of some objects drops with them, as PostgreSQL's
/// `findDependentObjects` finds it.
#[derive(Debug, Default)]
pub(crate) struct Dependents {
    /// Each object that only a normal dependency leads to, with the object
    /// that it depends on, in the order of PostgreSQL's DETAIL. A DROP
    /// without CASCADE fails when there is one.
    pub(crate) normal: Vec<(Address, Address)>,
    /// The objects that an automatic or internal dependency leads to. They
    /// go with the dropped objects.
    pub(crate) parts: Vec<Address>,
}

impl DependCatalog {
    /// The catalog of `rows`, the rows that [`dependencies_query`] read.
    /// Stored rows are input from disk, so an invalid row is corruption.
    pub(crate) fn from_rows(rows: &[Vec<Value>]) -> Result<Self> {
        let integer = |value: &Value| match value {
            Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
            _ => None,
        };
        let rows = rows
            .iter()
            .map(|row| {
                (|| {
                    let [classid, objid, objsubid, refclassid, refobjid, refobjsubid, Value::Text(letter)] =
                        row.as_slice()
                    else {
                        return None;
                    };
                    let kind = [
                        DependencyKind::Normal,
                        DependencyKind::Auto,
                        DependencyKind::Internal,
                    ]
                    .into_iter()
                    .find(|kind| kind.stored() == letter.as_str())?;
                    Some(StoredDependency {
                        dependent: Address {
                            catalog_oid: integer(classid)?,
                            oid: integer(objid)?,
                            column_number: integer(objsubid)?,
                        },
                        referenced: Address {
                            catalog_oid: integer(refclassid)?,
                            oid: integer(refobjid)?,
                            column_number: integer(refobjsubid)?,
                        },
                        kind,
                    })
                })()
                .ok_or_else(|| {
                    LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgDepend::NAME))
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self { rows })
    }

    /// Port of `findDependentObjects` for a DROP of `targets` without
    /// CASCADE. An object that a normal dependency leads to, but that is an
    /// internal part of another object, stands for that object. An object
    /// that an automatic or internal dependency also leads to is not a
    /// normal dependent, because it goes with the object that it is a part
    /// of.
    pub(crate) fn dependents(&self, targets: &[Address]) -> Dependents {
        // Each object found, whether only normal dependencies lead to it,
        // and the object that it depends on. As in PostgreSQL's list of
        // targets, an object comes after the objects that depend on it.
        let mut found: Vec<(Address, bool, Address)> = Vec::new();
        for target in targets {
            self.find_dependents(targets, target, &mut found);
        }
        // reportDependentObjects reads the list from its end.
        found.reverse();
        let mut dependents = Dependents::default();
        for (object, normal, referenced) in found {
            if normal {
                dependents.normal.push((object, referenced));
            } else {
                dependents.parts.push(object);
            }
        }
        dependents
    }

    fn find_dependents(
        &self,
        targets: &[Address],
        object: &Address,
        found: &mut Vec<(Address, bool, Address)>,
    ) {
        let mut rows: Vec<&StoredDependency> = self
            .rows
            .iter()
            .filter(|row| row.referenced.is_part_of(object))
            .collect();
        // findDependentObjects visits the dependents in the order of
        // object_address_comparator: the oid descending, then the catalog
        // and the column number ascending.
        rows.sort_by(|a, b| {
            let (a, b) = (&a.dependent, &b.dependent);
            b.oid
                .cmp(&a.oid)
                .then(a.catalog_oid.cmp(&b.catalog_oid))
                .then(a.column_number.cmp(&b.column_number))
        });
        for row in rows {
            let normal = row.kind == DependencyKind::Normal;
            let dependent = match self.owner_of(&row.dependent) {
                Some(owner) if normal => owner,
                _ => row.dependent,
            };
            if targets.iter().any(|target| dependent.is_part_of(target)) {
                continue;
            }
            if let Some(entry) = found.iter_mut().find(|(other, _, _)| *other == dependent) {
                entry.1 &= normal;
                continue;
            }
            // The entry is in the list while the search visits the objects
            // that depend on it, so that a cycle ends, and then moves after
            // them.
            found.push((dependent, normal, row.referenced));
            let position = found.len() - 1;
            self.find_dependents(targets, &dependent, found);
            let entry = found.remove(position);
            found.push(entry);
        }
    }

    /// The object that `object` is an internal part of, if any.
    fn owner_of(&self, object: &Address) -> Option<Address> {
        self.rows
            .iter()
            .find(|row| row.dependent == *object && row.kind == DependencyKind::Internal)
            .map(|row| row.referenced)
    }
}

/// Fails as PostgreSQL's `reportDependentObjects` does for a DROP without
/// CASCADE of `dropped`, such as `type d`, when `dependents` has a normal
/// dependent. `dropped` is None when the DROP names more than one object.
pub(crate) fn refuse_drop_with_dependents(
    conn: &Connection,
    state: &SchemaState,
    dropped: Option<&str>,
    dependents: &Dependents,
) -> Result<()> {
    if dependents.normal.is_empty() {
        return Ok(());
    }
    let lines = dependent_lines(conn, state, dependents)?;
    let message = match dropped {
        Some(dropped) => format!("cannot drop {dropped} because other objects depend on it"),
        None => "cannot drop desired object(s) because other objects depend on them".to_string(),
    };
    Err(dialect_error(
        ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
        message,
        Some(lines.join("\n")),
        Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
    ))
}

/// The DETAIL lines of PostgreSQL's `reportDependentObjects`, such as
/// `index ti depends on type d`, one for each normal dependent.
pub(crate) fn dependent_lines(
    conn: &Connection,
    state: &SchemaState,
    dependents: &Dependents,
) -> Result<Vec<String>> {
    dependents
        .normal
        .iter()
        .map(|(object, referenced)| {
            Ok(format!(
                "{} depends on {}",
                object_description(conn, state, *object)?,
                object_description(conn, state, *referenced)?
            ))
        })
        .collect()
}

/// Port of `getObjectDescription` for the objects that have rows in
/// pg_depend. A name is qualified when the search path does not find it.
pub(crate) fn object_description(
    conn: &Connection,
    state: &SchemaState,
    object: Address,
) -> Result<String> {
    let missing =
        || LimboError::InternalError(format!("pg_depend names {object:?}, which does not exist"));
    let catalog = u32::try_from(object.catalog_oid).map_err(|_| missing())?;
    let oid = object.oid;
    match catalog {
        PgClass::OID if object.column_number > 0 => {
            let class = state.classes.get_by_oid(oid).ok_or_else(missing)?;
            Ok(format!(
                "column {} of {}",
                column_name(conn, class, object.column_number).ok_or_else(missing)?,
                relation_description(conn, state, oid)?
            ))
        }
        PgClass::OID => relation_description(conn, state, oid),
        PgAttrdef::OID => {
            let default = state.defaults.get(oid).ok_or_else(missing)?;
            let class = state
                .classes
                .get_by_oid(default.table_oid)
                .ok_or_else(missing)?;
            Ok(format!(
                "default value for column {} of {}",
                column_name(conn, class, default.column_number).ok_or_else(missing)?,
                relation_description(conn, state, default.table_oid)?
            ))
        }
        PgConstraint::OID => {
            if let Some(constraint) = state.constraints.get(oid) {
                return Ok(format!(
                    "constraint {} on {}",
                    constraint.name,
                    relation_description(conn, state, constraint.table_oid)?
                ));
            }
            // A constraint of a domain.
            state
                .types
                .domains_with_constraints()
                .flat_map(|(_, constraints)| constraints)
                .find(|constraint| i64::from(constraint.oid) == oid)
                .map(|constraint| format!("constraint {}", constraint.name))
                .ok_or_else(missing)
        }
        PgType::OID => Ok(format!(
            "type {}",
            crate::user_types::format_type(conn, state, typing_oid(oid).ok_or_else(missing)?)?
        )),
        PgProc::OID => {
            let session = crate::runtime::ConnectionSession::of(conn)?;
            Ok(format!(
                "function {}",
                crate::functions::regproc::format_procedure(
                    &session,
                    typing_oid(oid).ok_or_else(missing)?
                )?
            ))
        }
        PgPolicy::OID => {
            let class = policy_table(state, oid).ok_or_else(missing)?;
            let (_, policy) = class
                .relpolicies
                .iter()
                .find(|(details, _)| details.oid == oid)
                .ok_or_else(missing)?;
            Ok(format!(
                "policy {} on {}",
                policy.name,
                relation_description(conn, state, class.oid)?
            ))
        }
        PgNamespace::OID => {
            let session = crate::runtime::ConnectionSession::of(conn)?;
            let name = session
                .get_namespace_name(typing_oid(oid).ok_or_else(missing)?)?
                .ok_or_else(missing)?;
            Ok(format!("schema {name}"))
        }
        _ => Err(missing()),
    }
}

/// The oid of the schema of `object`, an object that pg_depend names as a
/// dependent: for a part of a table, the schema of the table.
pub(crate) fn object_namespace_oid(state: &SchemaState, object: Address) -> Result<i64> {
    let missing =
        || LimboError::InternalError(format!("pg_depend names {object:?}, which does not exist"));
    let catalog = u32::try_from(object.catalog_oid).map_err(|_| missing())?;
    let oid = object.oid;
    let table_namespace = |table_oid: i64| {
        state
            .classes
            .get_by_oid(table_oid)
            .map(|class| crate::namespace::namespace_oid(class.relnamespace))
            .ok_or_else(missing)
    };
    match catalog {
        PgClass::OID => table_namespace(oid),
        PgAttrdef::OID => table_namespace(state.defaults.get(oid).ok_or_else(missing)?.table_oid),
        PgConstraint::OID => {
            if let Some(constraint) = state.constraints.get(oid) {
                return Ok(constraint.namespace_oid);
            }
            // A constraint of a domain.
            state
                .types
                .domains_with_constraints()
                .find(|(_, constraints)| {
                    constraints
                        .iter()
                        .any(|constraint| i64::from(constraint.oid) == oid)
                })
                .map(|(domain, _)| i64::from(domain.typnamespace))
                .ok_or_else(missing)
        }
        PgPolicy::OID => Ok(crate::namespace::namespace_oid(
            policy_table(state, oid).ok_or_else(missing)?.relnamespace,
        )),
        PgType::OID => state
            .types
            .by_oid(typing_oid(oid).ok_or_else(missing)?)
            .map(|stored| i64::from(stored.typnamespace))
            .ok_or_else(missing),
        PgProc::OID => state
            .functions
            .by_oid(typing_oid(oid).ok_or_else(missing)?)
            .map(|function| crate::namespace::namespace_oid(function.namespace))
            .ok_or_else(missing),
        _ => Err(missing()),
    }
}

/// Fails as PostgreSQL's `reportDependentObjects` does for a DROP without
/// CASCADE of `dropped`, of `namespace`, while an object depends on it that
/// the statement does not remove.
pub(crate) fn refuse_drop_of_used_relation(
    conn: &Connection,
    namespace: NamespaceId,
    dropped: DroppedRelation<'_>,
) -> Result<()> {
    let schema = conn.current_schema();
    let Some(state) = crate::schema_state::schema_state(&schema) else {
        return Ok(());
    };
    let (DroppedRelation::Sequence(relation)
    | DroppedRelation::Table(relation)
    | DroppedRelation::Column {
        table: relation, ..
    }) = dropped;
    let Some(class) = state.classes.get_by_name(namespace, relation) else {
        return Ok(());
    };
    let mut target = Address::whole(i64::from(PgClass::OID), class.oid);
    if let DroppedRelation::Column { column, .. } = dropped {
        let position = schema
            .get_btree_table(namespace, relation)
            .and_then(|table| Some(table.get_column(column)?.0))
            .expect("a dropped column exists");
        target.column_number = position as i64 + 1;
    }
    let mut dependents = state.depends.dependents(&[target]);
    if let Some(scope) = conn.removal_scope() {
        dependents.normal.retain(|(object, _)| {
            !object_relation(state, *object)
                .is_some_and(|class| scope.removes(class.relnamespace, &class.relname))
        });
    }
    if dependents.normal.is_empty() {
        return Ok(());
    }
    // A DROP of several relations turns this error into its own.
    Err(LimboError::dependent_objects(
        object_description(conn, state, target)?,
        dependent_lines(conn, state, &dependents)?,
    ))
}

/// The table or view that `object` is a part of, or None when it is not a
/// part of one.
fn object_relation(state: &SchemaState, object: Address) -> Option<&RelationClass> {
    let table_oid = match u32::try_from(object.catalog_oid).ok()? {
        PgClass::OID => {
            let class = state.classes.get_by_oid(object.oid)?;
            if class.relindrelid == 0 {
                return Some(class);
            }
            class.relindrelid
        }
        PgAttrdef::OID => state.defaults.get(object.oid)?.table_oid,
        PgConstraint::OID => state.constraints.get(object.oid)?.table_oid,
        PgPolicy::OID => return policy_table(state, object.oid),
        _ => return None,
    };
    state.classes.get_by_oid(table_oid)
}

/// The table of the policy with the oid `oid`.
fn policy_table(state: &SchemaState, oid: i64) -> Option<&RelationClass> {
    state.classes.classes().find(|class| {
        class
            .relpolicies
            .iter()
            .any(|(details, _)| details.oid == oid)
    })
}

fn typing_oid(oid: i64) -> Option<crate::typing::Oid> {
    crate::typing::Oid::try_from(oid).ok()
}

/// The name of column `column_number` of the table of `class`.
fn column_name(conn: &Connection, class: &RelationClass, column_number: i64) -> Option<String> {
    let table = conn
        .current_schema()
        .get_btree_table(class.relnamespace, class.engine_name.as_deref()?)?;
    let position = usize::try_from(column_number.checked_sub(1)?).ok()?;
    Some(table.columns().get(position)?.name.clone())
}

/// `getRelationDescription`: kind and name, qualified when the search path
/// does not find it.
pub(crate) fn relation_description(
    conn: &Connection,
    state: &SchemaState,
    relation: i64,
) -> Result<String> {
    let class = state
        .classes
        .get_by_oid(relation)
        .expect("the relation has a class row");
    let kind = match class.relkind {
        RelationKind::Table => "table",
        RelationKind::View => "view",
        RelationKind::MaterializedView => "materialized view",
        RelationKind::Index => "index",
        RelationKind::Sequence => "sequence",
    };
    let session = crate::runtime::ConnectionSession::of(conn)?;
    let name = turso_pg_parser::quote_identifier(&class.relname);
    let oid = typing_oid(relation).expect("the oid of a class row is an oid");
    if session.relation_is_visible(oid)? {
        return Ok(format!("{kind} {name}"));
    }
    let schema = session
        .get_namespace_name(
            crate::namespace::namespace_oid(class.relnamespace) as crate::typing::Oid
        )?
        .expect("the schema of a relation is in pg_namespace");
    Ok(format!(
        "{kind} {}.{name}",
        turso_pg_parser::quote_identifier(&schema)
    ))
}

/// The change of the [`DependCatalog`] of the schema state that a
/// statement makes with its rows.
#[derive(Debug)]
enum DependsChange {
    /// The statement wrote `dependencies`. The values are the oids of the
    /// registers `registers`, in order.
    Added {
        dependencies: Vec<Dependency>,
        registers: Vec<usize>,
    },
    /// The statement deleted the rows of what the objects `oids` of the
    /// catalog `catalog_oid` depend on.
    DependentsDeleted { catalog_oid: i64, oids: Vec<i64> },
    /// The statement dropped column `column_number` of table `table_oid`.
    ColumnDropped { table_oid: i64, column_number: i64 },
}

impl CatalogApply for DependsChange {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            let catalog = Arc::make_mut(&mut state.depends);
            match self {
                Self::Added {
                    dependencies,
                    registers,
                } => {
                    let oid_of = |oid: Oid| -> Result<i64> {
                        match oid {
                            Oid::Value(oid) => Ok(oid),
                            Oid::Register(register) => registers
                                .iter()
                                .position(|other| *other == register)
                                .and_then(|position| values.get(position))
                                .and_then(Value::as_int)
                                .ok_or_else(|| {
                                    LimboError::InternalError(format!(
                                        "pg_depend read back {values:?} for the registers {registers:?}"
                                    ))
                                }),
                        }
                    };
                    let address = |object: ObjectAddress| -> Result<Address> {
                        Ok(Address {
                            catalog_oid: object.catalog_oid,
                            oid: oid_of(object.oid)?,
                            column_number: object.column_number,
                        })
                    };
                    for dependency in dependencies {
                        catalog.rows.push(StoredDependency {
                            dependent: address(dependency.dependent)?,
                            referenced: address(dependency.referenced)?,
                            kind: dependency.kind,
                        });
                    }
                }
                Self::DependentsDeleted { catalog_oid, oids } => catalog.rows.retain(|row| {
                    row.dependent.catalog_oid != *catalog_oid || !oids.contains(&row.dependent.oid)
                }),
                Self::ColumnDropped {
                    table_oid,
                    column_number,
                } => {
                    let column = Address {
                        catalog_oid: PG_CLASS_OID,
                        oid: *table_oid,
                        column_number: *column_number,
                    };
                    catalog
                        .rows
                        .retain(|row| row.dependent != column && row.referenced != column);
                    for row in &mut catalog.rows {
                        for address in [&mut row.dependent, &mut row.referenced] {
                            if address.catalog_oid == PG_CLASS_OID
                                && address.oid == *table_oid
                                && address.column_number > *column_number
                            {
                                address.column_number -= 1;
                            }
                        }
                    }
                }
            }
            Ok(())
        })
    }
}

/// The query that reads the rows of [`DependCatalog`]: the rows of the
/// objects of users. None when the database has no stored pg_depend.
pub(crate) fn dependencies_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgDepend::NAME)
        .then(|| {
            format!(
                "SELECT classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype \
                 FROM {} WHERE objid >= {}",
                PgDepend::NAME,
                crate::oids::FIRST_NORMAL_OBJECT_ID
            )
        })
}

/// Emits the insert of a row for each dependency of `dependencies`, as
/// `recordMultipleDependencies` does: a dependency on a pinned object has
/// no row.
pub(crate) fn emit_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    dependencies: impl IntoIterator<Item = Dependency>,
) -> Result<()> {
    let dependencies: Vec<Dependency> = dependencies
        .into_iter()
        .filter(|dependency| !dependency.referenced.is_pinned())
        .collect();
    if dependencies.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    for &dependency in &dependencies {
        let row = writer.alloc_row(program);
        program.emit_insn(Insn::NewRowid {
            cursor: writer.table_cursor(),
            rowid_reg: row.rowid,
            prev_largest_reg: 0,
        });
        let Dependency {
            dependent,
            referenced,
            kind,
        } = dependency;
        let integers = [
            (CLASSID_COLUMN, dependent.catalog_oid),
            (OBJSUBID_COLUMN, dependent.column_number),
            (REFCLASSID_COLUMN, referenced.catalog_oid),
            (REFOBJSUBID_COLUMN, referenced.column_number),
        ];
        for (column, value) in integers {
            program.emit_int(value, row.column(column));
        }
        program.emit_insn(Insn::String8 {
            value: kind.stored().to_string(),
            dest: row.column(DEPTYPE_COLUMN),
        });
        for (column, oid) in [
            (OBJID_COLUMN, dependent.oid),
            (REFOBJID_COLUMN, referenced.oid),
        ] {
            match oid {
                Oid::Value(oid) => program.emit_int(oid, row.column(column)),
                Oid::Register(src_reg) => program.emit_insn(Insn::Copy {
                    src_reg,
                    dst_reg: row.column(column),
                    extra_amount: 0,
                }),
            }
        }
        writer.insert(program, &row);
    }
    let mut registers = Vec::new();
    for dependency in &dependencies {
        for oid in [dependency.dependent.oid, dependency.referenced.oid] {
            if let Oid::Register(register) = oid {
                if !registers.contains(&register) {
                    registers.push(register);
                }
            }
        }
    }
    emit_catalog_apply(
        program,
        DependsChange::Added {
            dependencies,
            registers: registers.clone(),
        },
        registers,
    );
    Ok(())
}

/// Emits the deletion of the rows of the dependencies of the objects with
/// the oids `oids` in the catalog with the oid `catalog_oid`: the rows that
/// say what these objects depend on.
pub(crate) fn emit_delete_dependencies_of(
    program: &mut ProgramBuilder,
    schema: &Schema,
    catalog_oid: i64,
    oids: &[i64],
) -> Result<()> {
    if oids.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let catalog_reg = emit_int_new_reg(program, catalog_oid);
    let oid_regs: Vec<usize> = oids
        .iter()
        .map(|oid| emit_int_new_reg(program, *oid))
        .collect();
    writer.for_each_row(program, |program, row, next| {
        emit_skip_row_unless_equal(program, row.column(CLASSID_COLUMN), catalog_reg, next);
        let delete = program.allocate_label();
        for oid_reg in oid_regs {
            program.emit_insn(Insn::Eq {
                lhs: row.column(OBJID_COLUMN),
                rhs: oid_reg,
                target_pc: delete,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        program.emit_insn(Insn::Goto { target_pc: next });
        program.preassign_label_to_next_insn(delete);
        writer.delete(program, row);
    });
    emit_catalog_apply(
        program,
        DependsChange::DependentsDeleted {
            catalog_oid,
            oids: oids.to_vec(),
        },
        vec![],
    );
    Ok(())
}

/// Emits the changes of the rows that name a column of the table with the
/// oid `table_oid`, after the statement drops the column with the number
/// `column_number`. The rows that name the dropped column go away: the
/// statement drops the column, and the objects that depend on it. Each row
/// that names a later column gets the number that the column has now. A row
/// names a column as the object that depends, or as the object that it
/// depends on.
pub(crate) fn emit_dropped_column(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    column_number: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let class_reg = emit_int_new_reg(program, PG_CLASS_OID);
    let table_reg = emit_int_new_reg(program, table_oid);
    let number_reg = emit_int_new_reg(program, column_number);
    let sides = [
        (CLASSID_COLUMN, OBJID_COLUMN, OBJSUBID_COLUMN),
        (REFCLASSID_COLUMN, REFOBJID_COLUMN, REFOBJSUBID_COLUMN),
    ];
    for (class_column, oid_column, number_column) in sides {
        writer.for_each_row(program, |program, row, next| {
            emit_skip_row_unless_equal(program, row.column(class_column), class_reg, next);
            emit_skip_row_unless_equal(program, row.column(oid_column), table_reg, next);
            let number_of_row_reg = row.column(number_column);
            program.emit_insn(Insn::Lt {
                lhs: number_of_row_reg,
                rhs: number_reg,
                target_pc: next,
                flags: CmpInsFlags::default().jump_if_null(),
                collation: CollationSeq::for_internal_values(),
            });
            let later_column = program.allocate_label();
            program.emit_insn(Insn::Gt {
                lhs: number_of_row_reg,
                rhs: number_reg,
                target_pc: later_column,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
            writer.delete(program, row);
            program.emit_insn(Insn::Goto { target_pc: next });

            program.preassign_label_to_next_insn(later_column);
            // No index of pg_depend is unique.
            writer.update(
                program,
                row,
                &[number_column],
                Duplicates::Allow,
                |program| {
                    program.emit_insn(Insn::AddImm {
                        register: number_of_row_reg,
                        value: -1,
                    });
                },
            );
        });
    }
    emit_catalog_apply(
        program,
        DependsChange::ColumnDropped {
            table_oid,
            column_number,
        },
        vec![],
    );
    Ok(())
}

fn emit_int_new_reg(program: &mut ProgramBuilder, value: i64) -> usize {
    let reg = program.alloc_register();
    program.emit_int(value, reg);
    reg
}

/// Emits a jump to `next` unless the registers `value_reg` and
/// `expected_reg` hold equal values.
fn emit_skip_row_unless_equal(
    program: &mut ProgramBuilder,
    value_reg: usize,
    expected_reg: usize,
    next: BranchOffset,
) {
    program.emit_insn(Insn::Ne {
        lhs: value_reg,
        rhs: expected_reg,
        target_pc: next,
        flags: CmpInsFlags::default().jump_if_null(),
        collation: CollationSeq::for_internal_values(),
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A [`schema_state_query`] row: four integers and the kind letter.
    fn row(values: [i64; 4], kind: &str) -> Vec<Value> {
        values
            .into_iter()
            .map(Value::from_i64)
            .chain([Value::build_text(kind.to_string())])
            .collect()
    }

    #[test]
    fn a_row_reads_back_as_the_owner_that_was_written() {
        let auto = row([16385, 0, 16384, 2], "a");
        let owner = SequenceOwner {
            table_oid: 16384,
            column_number: 2,
            kind: DependencyKind::Auto,
        };
        assert_eq!(relation_and_owner(&auto).unwrap(), (16385, owner));
        let internal = row([16385, 0, 16384, 1], "i");
        let (_, owner) = relation_and_owner(&internal).unwrap();
        assert_eq!(owner.kind, DependencyKind::Internal);
        assert_eq!(owner.column_number, 1);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        for invalid in [
            // The dependent is a column.
            row([16385, 1, 16384, 2], "a"),
            // A relation does not depend on a column with a normal
            // dependency.
            row([16385, 0, 16384, 2], "n"),
            row([0, 0, 16384, 2], "a"),
            row([16385, 0, 0, 2], "a"),
            // No letter of a kind.
            row([16385, 0, 16384, 2], ""),
        ] {
            assert!(
                matches!(relation_and_owner(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
        let mut integer_kind = row([16385, 0, 16384, 2], "a");
        integer_kind[4] = Value::from_i64(i64::from(b'a'));
        assert!(relation_and_owner(&integer_kind).is_err());
        assert!(relation_and_owner(&row([16385, 0, 16384, 2], "a")[..4]).is_err());
    }

    #[test]
    fn an_object_depends_on_each_column_once_or_on_the_whole_table() {
        let index = ObjectAddress::relation(Oid::Value(16390));
        let table = Oid::Value(16384);
        let numbers = |columns: Vec<i64>| -> Vec<i64> {
            column_dependencies(index, table, columns, DependencyKind::Auto)
                .map(|dependency| dependency.referenced.column_number)
                .collect()
        };
        assert_eq!(numbers(vec![3, 1, 3]), [1, 3]);
        assert_eq!(numbers(vec![]), [0]);
        // An expression of an index has the number 0.
        assert_eq!(numbers(vec![2, 0]), [0, 2]);
    }
}
