//! How PostgreSQL compares the type of each column of a foreign key with the
//! type of the column that it references. PostgreSQL decides this when it
//! adds the key (ATAddForeignKeyConstraint in tablecmds.c), and refuses the
//! key when it cannot compare the two types.

use crate::cast_planning::type_in_message;
use crate::catalog::element_type_oid;
use crate::error::{default_fk_constraint_name, sqlstate_error};
use crate::operator_classes::default_btree_class;
use crate::resolve::{can_coerce_type, PgCatalog, ANYARRAYOID, ANYENUMOID};
use turso_core::dialect::{column_type_refs, ForeignKeyComparison, KeyColumnTypes, TypeRef};
use turso_core::schema::{BTreeTable, ForeignKey, Schema};
use turso_core::Result;
use turso_pg_catalog::{PgType, PG_AMOP};
use turso_pg_parser::sqlstate::SQLSTATE_DATATYPE_MISMATCH;
use turso_pg_typing::Coercion;

/// Fails as PostgreSQL does when a column of the foreign key `fk` of the
/// table `child` has a type that PostgreSQL cannot compare with the type of
/// the column of `parent` that it references. The error names the first pair
/// of columns that fails.
pub(crate) fn check_foreign_key_column_types(
    schema: &Schema,
    fk: &ForeignKey,
    child: &BTreeTable,
    parent: &BTreeTable,
) -> Result<()> {
    // None when the primary key of a new table names a column that the table
    // does not have: a later check of the table reports that.
    let Some(referenced_columns) = crate::catalog::referenced_columns(fk, Some(parent))
        .into_iter()
        .map(|name| parent.get_column(name).map(|(_, column)| column))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(());
    };
    turso_core::turso_assert!(
        referenced_columns.len() == fk.child_columns.len(),
        "check_foreign_key_target refuses a key whose column counts differ"
    );
    for (child_column, referenced) in fk.child_columns.iter().zip(referenced_columns) {
        let (_, referencing) = child
            .get_column(child_column)
            .expect("core checks that the columns of a foreign key exist");
        // tursopg accepts the pair, as it did before this check, when a column
        // holds values of any type or has a type that tursopg knows no oid for.
        let (
            Some((referencing_type, referencing_values)),
            Some((referenced_type, referenced_values)),
        ) = (
            column_type_refs(referencing, child.is_strict, schema),
            column_type_refs(referenced, parent.is_strict, schema),
        )
        else {
            continue;
        };
        let (Some(referencing_key), Some(referenced_key)) = (
            KeyType::of(&referencing_type, &referencing_values),
            KeyType::of(&referenced_type, &referenced_values),
        ) else {
            continue;
        };

        if key_comparison(&referencing_key, &referenced_key).is_some() {
            continue;
        }
        let table = turso_core::namespace::demangle_name(true, child.name.as_str()).1;
        let constraint = fk
            .constraint_name
            .clone()
            .unwrap_or_else(|| default_fk_constraint_name(table, &fk.child_columns));
        return Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("foreign key constraint \"{constraint}\" cannot be implemented"),
            Some(format!(
                "Key columns \"{}\" of the referencing table and \"{}\" of the referenced table are of incompatible types: {} and {}.",
                referencing.name.as_deref().expect("table columns have names"),
                referenced.name.as_deref().expect("table columns have names"),
                type_in_message(&referencing_type),
                type_in_message(&referenced_type),
            )),
        ));
    }
    Ok(())
}

/// How tursopg compares a value of a child key column whose types are
/// `child` with a value of the parent key column whose types are `parent`,
/// as PostgreSQL compares them (see [key_comparison]). A key that an older
/// version of tursopg stored can have types that PostgreSQL does not compare,
/// because tursopg did not check them then. Such a key compares its stored
/// values, as it did then.
pub(crate) fn foreign_key_comparison(
    child: &KeyColumnTypes,
    parent: &KeyColumnTypes,
) -> ForeignKeyComparison {
    let (Some(referencing), Some(referenced)) = (
        KeyType::of(&child.declared, &child.without_domains),
        KeyType::of(&parent.declared, &parent.without_domains),
    ) else {
        return ForeignKeyComparison::StoredValues;
    };

    key_comparison(&referencing, &referenced).unwrap_or(ForeignKeyComparison::StoredValues)
}

/// How PostgreSQL compares the values of the referencing column with the
/// values of the referenced column, or None when it refuses the pair.
/// PostgreSQL takes the operator class of the unique index of the referenced
/// column (pg_opclass) and accepts the pair in two cases:
/// - The family of the class has `=` with the input type of the class on
///   the left and the base type of the referencing column on the right, and
///   `=` with that base type on both sides (pg_amop). PostgreSQL compares the
///   two values with that operator.
/// - Both columns cast implicitly to the input type of the class. PostgreSQL
///   casts the referencing value to that type, and compares with the `=` of
///   the class. A cast that changes no value, to the input type of the class
///   of the referencing type itself, compares the stored values: varchar
///   with text.
///
/// FIXME(pg-opclass): This code assumes that the index of the referenced
/// column has the default btree operator class of the column type. An index
/// that records its classes (pg_index.indclass) replaces this.
///
/// FIXME(pg-catalog): `PgCatalog` has no pg_type rows for the enums of
/// CREATE TYPE, the domains of CREATE DOMAIN, or arrays of them. So this
/// code hand-codes three rules:
/// - what check_generic_type_consistency (parse_coerce.c) decides for
///   anyenum and anyarray;
/// - the removal of the domain of a column type before `can_coerce_type`;
/// - the type of a column, found by its name (`element_type_oid`).
///
/// Columns that store a type oid, and `PgCatalog` rows with typtype,
/// typbasetype and typelem for every type, replace this.
///
/// FIXME(pg-catalog): The cross-type `=` of the families of the catalog
/// compares two values that tursopg stores alike: the integers, float4 with
/// float8, name with text, and timestamp with timestamptz. Only date with
/// timestamp or timestamptz is stored differently, and converts (see
/// `foreign_key_conversion`). Index searches that compare two types through
/// the support functions of pg_amproc replace this.
fn key_comparison(referencing: &KeyType, referenced: &KeyType) -> Option<ForeignKeyComparison> {
    if referenced.is_array || referencing.is_array {
        // The default btree class of every array type is array_ops. Its family
        // has `=` only with anyarray on both sides, and two columns cast to
        // anyarray only when they have the same base type
        // (check_generic_type_consistency). So PostgreSQL compares an array
        // only with an array of the same element type, domain included.
        return (referenced.is_array == referencing.is_array
            && referenced.base == referencing.base)
            .then_some(ForeignKeyComparison::StoredValues);
    }
    // A unique key of a type with no default btree class, such as json, can
    // exist in a table that an older version of tursopg stored. Nothing tells
    // how PostgreSQL compares it, so tursopg accepts the pair, as it did
    // before this check.
    let Some(class) = default_btree_class(referenced.base, referenced.base_is_enum) else {
        return Some(ForeignKeyComparison::StoredValues);
    };
    let (family, input) = (class.opcfamily, i64::from(class.opcintype));

    if has_equality(family, input, referencing.base)
        && has_equality(family, referencing.base, referencing.base)
    {
        return Some(
            match crate::pg_type::foreign_key_conversion(referencing.base, referenced.base) {
                Some(conversion) => ForeignKeyComparison::Converted(conversion),
                None => ForeignKeyComparison::StoredValues,
            },
        );
    }

    if !casts_implicitly(referenced, referencing, input) {
        return None;
    }

    let referencing_class = default_btree_class(referencing.base, referencing.base_is_enum);

    if referencing_class.is_some_and(|referencing_class| referencing_class.oid == class.oid) {
        return Some(ForeignKeyComparison::StoredValues);
    }

    // anyenum and anyarray cast only a value of the same type, whose class
    // is the class of the referenced column.
    turso_core::turso_assert!(
        input != ANYENUMOID && input != ANYARRAYOID,
        "a value cast to a pseudo-type has the class of the referenced column"
    );
    let to = PgType::by_oid(class.opcintype)
        .expect("the input type of an operator class has a pg_type row")
        .typname;

    Some(ForeignKeyComparison::CastChild { to })
}

/// The type of a key column, as the rules of PostgreSQL read it. For an
/// array, the oids are those of its element type.
struct KeyType {
    /// Whether the column type is written with `[]`.
    is_array: bool,
    /// The pg_type oid of the declared type, which can be a domain.
    declared: i64,
    /// The pg_type oid of the base type, as getBaseType gives it: the declared
    /// type without a domain at the top. So an array keeps the domain of its
    /// elements.
    base: i64,
    /// Whether the base type is an enum.
    base_is_enum: bool,
}

impl KeyType {
    /// The type of a column from its declared type and its type without
    /// domains (`column_type_refs`), or None when tursopg knows no oid for it.
    fn of(declared: &TypeRef, without_domains: &TypeRef) -> Option<Self> {
        let is_array = declared.array_dimensions > 0;
        let declared_oid = element_type_oid(declared)?;
        Some(KeyType {
            is_array,
            declared: declared_oid,
            // Core removes the domain of the elements of an array too, so the
            // base type of an array is its declared type.
            base: if is_array {
                declared_oid
            } else {
                element_type_oid(without_domains)?
            },
            base_is_enum: without_domains.enum_type().is_some(),
        })
    }
}

/// Whether the btree operator family `family` has an equality operator with
/// the operand types `left` and `right` (get_opfamily_member in lsyscache.c).
fn has_equality(family: u32, left: i64, right: i64) -> bool {
    PG_AMOP.iter().any(|row| {
        row.amopfamily == family
            && i64::from(row.amoplefttype) == left
            && i64::from(row.amoprighttype) == right
            && row.amopstrategy == BT_EQUAL_STRATEGY
    })
}

/// Whether `referenced` and `referencing` both cast implicitly to `target`
/// (can_coerce_type in parse_coerce.c with COERCION_IMPLICIT). For anyenum
/// and anyarray, both columns must have the same type
/// (check_generic_type_consistency). For anyenum the declared types count,
/// so a domain over an enum is not an enum. For anyarray the base types
/// count. Only a built-in array type that is not written with `[]`, such as
/// int2vector, gets here with anyarray: `can_be_compared` handles arrays
/// written with `[]` first, and tursopg has no domain over an array type.
fn casts_implicitly(referenced: &KeyType, referencing: &KeyType, target: i64) -> bool {
    if target == ANYENUMOID {
        // The base type of the referenced column is an enum. Its declared
        // type is the enum only when no domain is over it.
        return referenced.declared == referenced.base
            && referencing.declared == referenced.declared;
    }
    if target == ANYARRAYOID {
        return referenced.base == referencing.base;
    }
    // `can_coerce_type` fails for a type that `PgCatalog` has no pg_type row
    // for, such as an enum. Count the failure as no cast: PostgreSQL has no
    // implicit cast from such a type to a type that is not a pseudo-type.
    can_coerce_type(
        &PgCatalog,
        &[referenced.base, referencing.base],
        &[target, target],
        Coercion::Implicit,
    )
    .unwrap_or(false)
}

/// BTEqualStrategyNumber of stratnum.h.
const BT_EQUAL_STRATEGY: i16 = 3;
