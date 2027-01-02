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
//! | trigger | its function | `n` |
//! | trigger | its table | `a` |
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
//! A statement that drops a column of a table deletes the rows that name
//! the column. The other columns keep their numbers ([`AttrNumber`]).

use turso_core::schema::Schema;
use turso_core::{
    ast, CmpInsFlags, CollationSeq, Insn, LimboError, Numeric, ProgramBuilder, RemovalScope,
    Result, Value,
};
use turso_pg_catalog::{
    CatalogTable, PgAttrdef, PgClass, PgConstraint, PgDepend, PgExtension, PgNamespace, PgOperator,
    PgPolicy, PgProc, PgRewrite, PgTrigger, PgType,
};

use std::sync::Arc;

use turso_core::CatalogApply;

use turso_core::Connection;

use crate::attributes::AttrNumber;
use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_int_new_reg, emit_skip_row_unless_equal, CatalogWriter};
use crate::classes::RelationClass;
use crate::error::several_dropped_objects_have_dependents;
use crate::functions::lsyscache::TypeLookup as _;
use crate::functions::lsyscache::{REGCLASSOID, REGPROCEDUREOID, REGPROCOID, REGTYPEOID};
use crate::functions::CatalogLookup as _;
use crate::node_tree::{Node, NodeTree};
use crate::schema_state::SchemaState;
use crate::schema_state::{change_schema_state, emit_catalog_apply};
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
    Extension,
}

impl DependencyKind {
    /// The kind letter. A `"char"` is stored as text of one character.
    fn stored(self) -> &'static str {
        match self {
            Self::Normal => "n",
            Self::Auto => "a",
            Self::Internal => "i",
            Self::Extension => "e",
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
    /// The number of a column of a table, None for the whole object.
    column_number: Option<AttrNumber>,
}

impl ObjectAddress {
    fn whole(catalog_oid: i64, oid: Oid) -> Self {
        Self {
            catalog_oid,
            oid,
            column_number: None,
        }
    }

    /// A table, index, sequence or view.
    pub(crate) fn relation(oid: Oid) -> Self {
        Self::whole(PG_CLASS_OID, oid)
    }

    /// The column `column_number` of the table `table_oid`.
    pub(crate) fn column(table_oid: Oid, column_number: AttrNumber) -> Self {
        Self {
            column_number: Some(column_number),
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

    pub(crate) fn extension(oid: Oid) -> Self {
        Self::whole(i64::from(PgExtension::OID), oid)
    }

    pub(crate) fn trigger(oid: Oid) -> Self {
        Self::whole(i64::from(PgTrigger::OID), oid)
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
    /// The numbers of the columns.
    columns: Vec<AttrNumber>,
}

impl ExpressionUses {
    /// The uses of `expression`. A call of an SQL function is a use of the
    /// function and not of what its body uses, because the stored form has
    /// the call.
    pub(crate) fn of(expression: &NodeTree) -> Self {
        let mut uses = Self::default();
        expression.for_each_node(&mut |node| match node {
            Node::Column(number) => uses.add_column(number),
            Node::Typed(typed) => uses.add_typed(typed),
        });
        uses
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

    fn add_column(&mut self, number: AttrNumber) {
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

impl Dependency {
    /// The dependency of `dependent` on `namespace`, the schema that it is in.
    pub(crate) fn on_schema(dependent: ObjectAddress, namespace: NamespaceId) -> Self {
        Self {
            dependent,
            referenced: ObjectAddress::namespace(crate::namespace::namespace_oid(namespace)),
            kind: DependencyKind::Normal,
        }
    }
}

/// The dependencies of `dependent` on each column of `columns` of the
/// table `table_oid`: one for each number, or one on the whole table when
/// there is no number. An expression, which has no number, also depends on
/// the whole table.
pub(crate) fn column_dependencies(
    dependent: ObjectAddress,
    table_oid: Oid,
    mut columns: Vec<Option<AttrNumber>>,
    kind: DependencyKind,
) -> impl Iterator<Item = Dependency> {
    if columns.is_empty() {
        columns.push(None);
    }
    columns.sort_unstable();
    columns.dedup();
    columns.into_iter().map(move |column_number| Dependency {
        dependent,
        referenced: ObjectAddress {
            column_number,
            ..ObjectAddress::relation(table_oid)
        },
        kind,
    })
}

/// The dependencies of the columns of the relation `table_oid` on their types. Each column comes
/// with its number and its type.
pub(crate) fn column_type_dependencies(
    table_oid: Oid,
    columns: impl IntoIterator<Item = (AttrNumber, ast::TypeId)>,
) -> Vec<Dependency> {
    columns
        .into_iter()
        .map(|(number, ty)| Dependency {
            dependent: ObjectAddress::column(table_oid, number),
            referenced: ObjectAddress::of_type(Oid::Value(i64::from(ty.0))),
            kind: DependencyKind::Normal,
        })
        .collect()
}

/// The column that owns a sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SequenceOwner {
    pub(crate) table_oid: i64,
    /// The number of the column in the table.
    pub(crate) column_number: AttrNumber,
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
            column_number: AttrNumber::from_stored(integer(column_number)?)?,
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
    /// The number of a column of a table, None for the whole object.
    pub(crate) column_number: Option<AttrNumber>,
}

impl Address {
    pub(crate) fn whole(catalog_oid: i64, oid: i64) -> Self {
        Self {
            catalog_oid,
            oid,
            column_number: None,
        }
    }

    /// Whether `self` is `object`, or a column of `object` when `object`
    /// is a whole object.
    fn is_part_of(&self, object: &Address) -> bool {
        self.catalog_oid == object.catalog_oid
            && self.oid == object.oid
            && (object.column_number.is_none() || self.column_number == object.column_number)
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
    /// Each object that only normal dependencies lead to, with the object
    /// that it depends on, in the order of PostgreSQL's DETAIL. A DROP
    /// without CASCADE fails when there is one.
    pub(crate) normal: Vec<(Address, Address)>,
    /// The objects that an automatic, internal or extension dependency leads
    /// to. They go with the dropped objects.
    pub(crate) parts: Vec<Address>,
}

/// An object that a DROP drops, with what PostgreSQL's `ObjectAddressExtra`
/// says about it.
#[derive(Debug)]
struct DroppedObject {
    object: Address,
    reasons: DropReasons,
    /// The object that the search came from. None for a target.
    dependee: Option<Address>,
}

/// The `DEPFLAG_*` flags of PostgreSQL that decide whether a DROP without
/// CASCADE can drop an object.
#[derive(Debug, Clone, Copy, Default)]
struct DropReasons {
    /// The statement names the object (`DEPFLAG_ORIGINAL`).
    is_target: bool,
    /// An automatic, internal or extension dependency leads to the object
    /// (`DEPFLAG_AUTO`, `DEPFLAG_INTERNAL`, `DEPFLAG_EXTENSION`).
    goes_with_other: bool,
    /// The object is a column, and the DROP also drops its whole table
    /// (`DEPFLAG_SUBOBJECT`).
    is_part_of_dropped: bool,
}

impl DependCatalog {
    /// The oid of the extension that the function `oid` is a member of.
    pub(crate) fn extension_of_function(&self, oid: i64) -> Option<i64> {
        self.rows
            .iter()
            .find(|row| {
                row.kind == DependencyKind::Extension
                    && row.dependent == Address::whole(i64::from(PgProc::OID), oid)
            })
            .map(|row| row.referenced.oid)
    }

    /// The object that `part` is an internal part of. Only a DROP of that object can drop `part`.
    /// Example: the identity column of a sequence.
    pub(crate) fn owner_of_internal_part(&self, part: Address) -> Option<Address> {
        self.rows
            .iter()
            .find(|row| row.kind == DependencyKind::Internal && row.dependent == part)
            .map(|row| row.referenced)
    }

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
                        DependencyKind::Extension,
                    ]
                    .into_iter()
                    .find(|kind| kind.stored() == letter.as_str())?;
                    Some(StoredDependency {
                        dependent: Address {
                            catalog_oid: integer(classid)?,
                            oid: integer(objid)?,
                            column_number: AttrNumber::from_stored_or_zero(integer(objsubid)?)?,
                        },
                        referenced: Address {
                            catalog_oid: integer(refclassid)?,
                            oid: integer(refobjid)?,
                            column_number: AttrNumber::from_stored_or_zero(integer(refobjsubid)?)?,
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

    /// The objects that a DROP of `targets` drops too, as PostgreSQL's
    /// `reportDependentObjects` reads them from the list of
    /// `findDependentObjects`.
    pub(crate) fn dependents(&self, targets: &[Address]) -> Dependents {
        let original = DropReasons {
            is_target: true,
            ..DropReasons::default()
        };
        let mut found = Vec::new();
        for target in targets {
            self.find_dependents(*target, original, &mut Vec::new(), &mut found);
        }
        let mut dependents = Dependents::default();
        // An object comes after the objects that depend on it, and
        // PostgreSQL reads the list from its end.
        for DroppedObject {
            object,
            reasons,
            dependee,
        } in found.into_iter().rev()
        {
            if reasons.is_target || reasons.is_part_of_dropped {
                continue;
            }
            if reasons.goes_with_other {
                dependents.parts.push(object);
            } else {
                let dependee = dependee.expect("only a target has no dependee");
                dependents.normal.push((object, dependee));
            }
        }
        dependents
    }

    /// `targets` in an order in which a DROP can drop them one by one: a target comes after the
    /// targets that depend on it, directly or through one of their parts. Targets that no
    /// dependency orders keep their order.
    pub(crate) fn drop_order(&self, targets: &[Address]) -> Vec<Address> {
        let of_same_object =
            |a: &Address, b: &Address| a.catalog_oid == b.catalog_oid && a.oid == b.oid;
        let owned: Vec<Vec<Address>> = targets
            .iter()
            .map(|target| {
                let mut owned = vec![*target];
                owned.extend(self.dependents(&[*target]).parts);
                owned
            })
            .collect();
        let blockers: Vec<Vec<usize>> = targets
            .iter()
            .enumerate()
            .map(|(index, target)| {
                let dependents = self.dependents(&[*target]).normal;
                let blocked_by = |other: &Vec<Address>| {
                    dependents
                        .iter()
                        .any(|(object, _)| other.iter().any(|part| of_same_object(part, object)))
                };
                (0..targets.len())
                    .filter(|other| *other != index && blocked_by(&owned[*other]))
                    .collect()
            })
            .collect();
        let mut order: Vec<usize> = Vec::with_capacity(targets.len());
        while order.len() < targets.len() {
            let ready = (0..targets.len())
                .find(|index| {
                    !order.contains(index)
                        && blockers[*index]
                            .iter()
                            .all(|blocker| order.contains(blocker))
                })
                .expect("the objects of a DROP do not depend on each other in a cycle");
            order.push(ready);
        }
        order.into_iter().map(|index| targets[index]).collect()
    }

    /// Port of `findDependentObjects`: adds `object` to `found`, after the
    /// objects that depend on it. `visiting` has the objects that the search
    /// came through. The port does not refuse a target that is an internal
    /// part of another object or a member of an extension: the caller does
    /// that.
    fn find_dependents(
        &self,
        object: Address,
        reasons: DropReasons,
        visiting: &mut Vec<DroppedObject>,
        found: &mut Vec<DroppedObject>,
    ) {
        if add_reasons(visiting, object, reasons) || add_reasons(found, object, reasons) {
            return;
        }
        let dependee = visiting.last().map(|visited| visited.object);
        if dependee.is_some() {
            // The search visits an internal part of an object as a part of that object, and a
            // member of an extension as a part of the extension.
            let owner = self
                .rows
                .iter()
                .filter(|row| {
                    matches!(
                        row.kind,
                        DependencyKind::Internal | DependencyKind::Extension
                    )
                })
                .filter(|row| row.dependent.is_part_of(&object))
                .map(|row| row.referenced)
                .filter(|owner| !owner.is_part_of(&object))
                .find(|owner| {
                    let mut visited = visiting.iter();
                    !visited.any(|visited| owner.is_part_of(&visited.object))
                });
            if let Some(owner) = owner {
                self.find_dependents(owner, DropReasons::default(), visiting, found);
                let is_found = add_reasons(found, object, reasons);
                assert!(is_found, "a DROP of {owner:?} drops its part {object:?}");
                return;
            }
        }
        let mut dependents: Vec<(Address, DropReasons)> = self
            .rows
            .iter()
            .filter(|row| row.referenced.is_part_of(&object))
            .filter(|row| !row.dependent.is_part_of(&object))
            .map(|row| {
                let reasons = DropReasons {
                    goes_with_other: row.kind != DependencyKind::Normal,
                    ..DropReasons::default()
                };
                (row.dependent, reasons)
            })
            .collect();
        // The order of object_address_comparator: the oid descending, then
        // the catalog and the column number ascending.
        dependents.sort_by(|(a, _), (b, _)| {
            b.oid
                .cmp(&a.oid)
                .then(a.catalog_oid.cmp(&b.catalog_oid))
                .then(a.column_number.cmp(&b.column_number))
        });
        visiting.push(DroppedObject {
            object,
            reasons,
            dependee,
        });
        for (dependent, reasons) in dependents {
            self.find_dependents(dependent, reasons, visiting, found);
        }
        found.push(visiting.pop().expect("the search pushed the object"));
    }
}

/// Port of `object_address_present_add_flags` and
/// `stack_address_present_add_flags`: whether the DROP of `objects` drops
/// `object`. Adds `reasons` to its entry, and to the columns of a table.
fn add_reasons(objects: &mut [DroppedObject], object: Address, reasons: DropReasons) -> bool {
    let mut is_present = false;
    for entry in objects {
        let is_column_of_object = entry.object != object && entry.object.is_part_of(&object);
        if entry.object == object || is_column_of_object {
            entry.reasons.is_target |= reasons.is_target;
            entry.reasons.goes_with_other |= reasons.goes_with_other;
            entry.reasons.is_part_of_dropped |= is_column_of_object;
        }
        is_present |= object.is_part_of(&entry.object);
    }
    is_present
}

/// Fails as PostgreSQL's `reportDependentObjects` does for a DROP of
/// `targets` without CASCADE, when `dependents` has a normal dependent.
/// PostgreSQL names the dropped object only when there is one.
pub(crate) fn refuse_drop_with_dependents(
    conn: &Connection,
    state: &SchemaState,
    targets: &[Address],
    dependents: &Dependents,
) -> Result<()> {
    if dependents.normal.is_empty() {
        return Ok(());
    }
    let lines = dependent_lines(conn, state, dependents)?;
    Err(match targets {
        [target] => LimboError::dependent_objects(object_description(conn, state, *target)?, lines),
        _ => several_dropped_objects_have_dependents(LimboError::dependent_objects(
            String::new(),
            lines,
        )),
    })
}

/// The DETAIL lines of PostgreSQL's `reportDependentObjects`, such as
/// `index ti depends on type d`, for the normal dependents.
pub(crate) fn dependent_lines(
    conn: &Connection,
    state: &SchemaState,
    dependents: &Dependents,
) -> Result<Vec<String>> {
    let lines = dependents
        .normal
        .iter()
        .map(|(object, referenced)| {
            Ok(format!(
                "{} depends on {}",
                object_description(conn, state, *object)?,
                object_description(conn, state, *referenced)?
            ))
        })
        .collect::<Result<_>>()?;
    Ok(reported_lines(lines))
}

/// The most dependent objects that a DETAIL lists, as in PostgreSQL.
const MAX_REPORTED_DEPENDENTS: usize = 100;

/// The lines of the DETAIL that lists `dependents`: at most
/// [`MAX_REPORTED_DEPENDENTS`] of them, and then the number of the others.
pub(crate) fn reported_lines(mut dependents: Vec<String>) -> Vec<String> {
    if dependents.len() <= MAX_REPORTED_DEPENDENTS {
        return dependents;
    }
    // PostgreSQL writes the whole list to the server log.
    tracing::info!("the dependent objects:\n{}", dependents.join("\n"));
    let others = dependents.len() - MAX_REPORTED_DEPENDENTS;
    dependents.truncate(MAX_REPORTED_DEPENDENTS);
    let objects = if others == 1 { "object" } else { "objects" };
    dependents.push(format!(
        "and {others} other {objects} (see server log for list)"
    ));
    dependents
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
        PgClass::OID if object.column_number.is_some() => {
            let class = state.classes.get_by_oid(oid).ok_or_else(missing)?;
            let name = object
                .column_number
                .and_then(|number| column_name(conn, class, number))
                .ok_or_else(missing)?;
            Ok(format!(
                "column {name} of {}",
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
        PgTrigger::OID => {
            let (class, trigger, _) =
                crate::triggers::trigger_by_oid(&state.classes, oid).ok_or_else(missing)?;
            Ok(format!(
                "trigger {} on {}",
                trigger.name,
                relation_description(conn, state, class.oid)?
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
        PgExtension::OID => {
            let extension = state.extensions.by_oid(oid).ok_or_else(missing)?;
            Ok(format!("extension {}", extension.name))
        }
        _ => Err(missing()),
    }
}

/// Takes the objects that the running statement removes too out of `dependents`, because they do
/// not stop the removal. Example: DROP SCHEMA ... CASCADE drops a table before a domain of the same
/// schema whose default uses the sequence of the table.
pub(crate) fn ignore_objects_of_removal_scope(
    conn: &Connection,
    state: &SchemaState,
    dependents: &mut Dependents,
) -> Result<()> {
    let Some(scope) = conn.removal_scope() else {
        return Ok(());
    };
    let mut remaining = Vec::new();
    for (object, referenced) in std::mem::take(&mut dependents.normal) {
        let removed = match &scope {
            RemovalScope::Namespace(namespace) => {
                object_namespace_oid(state, object)? == crate::namespace::namespace_oid(*namespace)
            }
            RemovalScope::Relations(_) => object_relation(state, object)
                .is_some_and(|class| scope.removes(class.relnamespace, &class.relname)),
        };
        if !removed {
            remaining.push((object, referenced));
        }
    }
    dependents.normal = remaining;
    Ok(())
}

/// The oid of the schema of `object`, an object that pg_depend names as a
/// dependent: for a part of a table, the schema of the table.
fn object_namespace_oid(state: &SchemaState, object: Address) -> Result<i64> {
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
            .map(|function| crate::namespace::namespace_oid(function.namespace()))
            .ok_or_else(missing),
        PgTrigger::OID => crate::triggers::trigger_by_oid(&state.classes, oid)
            .map(|(class, ..)| crate::namespace::namespace_oid(class.relnamespace))
            .ok_or_else(missing),
        PgExtension::OID => state
            .extensions
            .by_oid(oid)
            .map(|extension| crate::namespace::namespace_oid(extension.namespace))
            .ok_or_else(missing),
        _ => Err(missing()),
    }
}

/// The table or view that `object` is a part of, or None when it is not a
/// part of one.
pub(crate) fn object_relation(state: &SchemaState, object: Address) -> Option<&RelationClass> {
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

/// The name of column `column_number` of the table of `class`, or of the field of its composite
/// type.
pub(crate) fn column_name(
    conn: &Connection,
    class: &RelationClass,
    column_number: AttrNumber,
) -> Option<String> {
    class.attribute_name(&conn.current_schema(), column_number)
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
    let kind = class.relkind.name();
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
    ColumnDropped {
        table_oid: i64,
        column_number: AttrNumber,
    },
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
                        column_number: Some(*column_number),
                    };
                    catalog
                        .rows
                        .retain(|row| row.dependent != column && row.referenced != column);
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
            (
                OBJSUBID_COLUMN,
                AttrNumber::stored_or_zero(dependent.column_number),
            ),
            (REFCLASSID_COLUMN, referenced.catalog_oid),
            (
                REFOBJSUBID_COLUMN,
                AttrNumber::stored_or_zero(referenced.column_number),
            ),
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

/// Emits the deletion of the rows that name the column `column_number` of the
/// table with the oid `table_oid`, which the statement drops with the objects
/// that depend on it. A row names a column as the object that depends, or as
/// the object that it depends on.
pub(crate) fn emit_dropped_column(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    column_number: AttrNumber,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let class_reg = emit_int_new_reg(program, PG_CLASS_OID);
    let table_reg = emit_int_new_reg(program, table_oid);
    let number_reg = emit_int_new_reg(program, column_number.stored());
    let sides = [
        (CLASSID_COLUMN, OBJID_COLUMN, OBJSUBID_COLUMN),
        (REFCLASSID_COLUMN, REFOBJID_COLUMN, REFOBJSUBID_COLUMN),
    ];
    for (class_column, oid_column, number_column) in sides {
        writer.for_each_row(program, |program, row, next| {
            emit_skip_row_unless_equal(program, row.column(class_column), class_reg, next);
            emit_skip_row_unless_equal(program, row.column(oid_column), table_reg, next);
            emit_skip_row_unless_equal(program, row.column(number_column), number_reg, next);
            writer.delete(program, row);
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
            column_number: AttrNumber::from_stored(2).unwrap(),
            kind: DependencyKind::Auto,
        };
        assert_eq!(relation_and_owner(&auto).unwrap(), (16385, owner));
        let internal = row([16385, 0, 16384, 1], "i");
        let (_, owner) = relation_and_owner(&internal).unwrap();
        assert_eq!(owner.kind, DependencyKind::Internal);
        assert_eq!(owner.column_number.stored(), 1);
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

    /// A DROP of a schema names each table of it once. It does not name the
    /// columns of the table that depend on a type or on another column, or
    /// that own a sequence of the schema.
    #[test]
    fn the_dependents_of_a_schema_are_whole_tables() {
        let (schema, class, ty) = (
            i64::from(PgNamespace::OID),
            PG_CLASS_OID,
            i64::from(PgType::OID),
        );
        let (default, constraint) = (i64::from(PgAttrdef::OID), i64::from(PgConstraint::OID));
        // The table 20 with an identity column 1, a column 2 of the type 11,
        // and a generated column 3 that reads the column 1. A foreign key of
        // another table references the column 1.
        let rows = [
            ([class, 10, 0, schema, 1, 0], "n"),
            ([class, 10, 0, class, 20, 1], "i"),
            ([ty, 11, 0, schema, 1, 0], "n"),
            ([class, 20, 0, schema, 1, 0], "n"),
            ([class, 20, 2, ty, 11, 0], "n"),
            ([default, 21, 0, class, 20, 3], "i"),
            ([default, 21, 0, class, 20, 1], "n"),
            ([constraint, 30, 0, class, 20, 1], "n"),
        ];
        let rows: Vec<Vec<Value>> = rows
            .into_iter()
            .map(|(numbers, kind)| {
                let kind = Value::build_text(kind.to_string());
                let numbers = numbers.into_iter().map(Value::from_i64);
                numbers.chain([kind]).collect()
            })
            .collect();
        let schema = Address::whole(schema, 1);
        let table = Address::whole(class, 20);
        let dependents = DependCatalog::from_rows(&rows)
            .unwrap()
            .dependents(&[schema]);
        assert_eq!(
            dependents.normal,
            [
                (Address::whole(ty, 11), schema),
                (table, schema),
                (Address::whole(constraint, 30), table),
            ]
        );
        assert_eq!(
            dependents.parts,
            [Address::whole(class, 10), Address::whole(default, 21)]
        );
    }

    /// A DROP of a schema names an extension of it, and not the functions
    /// that the extension made in the schema.
    #[test]
    fn the_functions_of_an_extension_stand_for_the_extension() {
        let schema = Address::whole(i64::from(PgNamespace::OID), 1);
        let extension = Address::whole(i64::from(PgExtension::OID), 10);
        let function = |oid| Address::whole(i64::from(PgProc::OID), oid);
        let default = Address::whole(i64::from(PgAttrdef::OID), 30);
        let dependency = |dependent, referenced, kind| StoredDependency {
            dependent,
            referenced,
            kind,
        };
        let rows = vec![
            dependency(extension, schema, DependencyKind::Normal),
            dependency(function(11), extension, DependencyKind::Extension),
            dependency(function(11), schema, DependencyKind::Normal),
            dependency(function(12), extension, DependencyKind::Extension),
            dependency(function(12), schema, DependencyKind::Normal),
            dependency(default, function(11), DependencyKind::Normal),
        ];
        let dependents = DependCatalog { rows }.dependents(&[schema]);
        assert_eq!(
            dependents.normal,
            [(extension, schema), (default, function(11))]
        );
        assert_eq!(dependents.parts, [function(11), function(12)]);
    }

    #[test]
    fn a_detail_counts_the_objects_it_leaves_out() {
        let last_line = |count: usize| {
            let dependents = (1..=count).map(|i| format!("table t{i} depends on schema s"));
            reported_lines(dependents.collect()).pop().unwrap()
        };
        assert_eq!(
            last_line(MAX_REPORTED_DEPENDENTS),
            "table t100 depends on schema s"
        );
        assert_eq!(
            last_line(MAX_REPORTED_DEPENDENTS + 1),
            "and 1 other object (see server log for list)"
        );
        assert_eq!(
            last_line(MAX_REPORTED_DEPENDENTS + 2),
            "and 2 other objects (see server log for list)"
        );
    }

    #[test]
    fn an_object_depends_on_each_column_once_or_on_the_whole_table() {
        let index = ObjectAddress::relation(Oid::Value(16390));
        let table = Oid::Value(16384);
        let numbers = |columns: Vec<i64>| -> Vec<i64> {
            let columns = columns
                .into_iter()
                .map(|number| AttrNumber::from_stored_or_zero(number).unwrap())
                .collect();
            column_dependencies(index, table, columns, DependencyKind::Auto)
                .map(|dependency| AttrNumber::stored_or_zero(dependency.referenced.column_number))
                .collect()
        };
        assert_eq!(numbers(vec![3, 1, 3]), [1, 3]);
        assert_eq!(numbers(vec![]), [0]);
        // An expression of an index has the number 0.
        assert_eq!(numbers(vec![2, 0]), [0, 2]);
    }
}
