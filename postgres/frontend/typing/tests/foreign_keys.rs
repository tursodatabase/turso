//! The equality operators of a foreign key column
//! ([Typer::foreign_key_operators]). Each expectation is what PostgreSQL 18.7
//! stores in conpfeqop, conppeqop and conffeqop of pg_constraint, or the
//! error that it gives, for `CREATE TABLE c (x <child type> REFERENCES p)`
//! with `CREATE TABLE p (a <parent type> PRIMARY KEY)`.

use std::borrow::Cow;
use std::sync::Arc;

use crate::typing::{
    Builtins, Catalog, Environment, Error, ForeignKeyOperators, Oid, Result, SearchPath, TypeRow,
    Typer,
};

const INT4: Oid = 23;
const INT8: Oid = 20;
const TEXT: Oid = 25;
const VARCHAR: Oid = 1043;
const DATE: Oid = 1082;
const TIMESTAMP: Oid = 1114;
const INT4_ARRAY: Oid = 1007;
const INT8_ARRAY: Oid = 1016;
const ANYENUM: Oid = 3500;

/// The btree operator families integer_ops, datetime_ops, text_ops and
/// enum_ops.
const INTEGER_OPS: Oid = 1976;
const DATETIME_OPS: Oid = 434;
const TEXT_OPS: Oid = 1994;
const ENUM_OPS: Oid = 3522;

/// The schema public.
const PUBLIC: Oid = 2200;
/// `CREATE TYPE color AS ENUM ('red', 'blue')`.
const COLOR: Oid = 90_001;
/// `CREATE DOMAIN color_d AS color`.
const COLOR_D: Oid = 90_002;
/// `CREATE DOMAIN int4_d AS int4`.
const INT4_D: Oid = 90_003;

/// The built-in rows, and the types `color`, `color_d` and `int4_d`.
struct UserTypes;

#[turso_macros::delegate(to = Builtins)]
impl Catalog for UserTypes {
    fn type_by_oid(&self, oid: Oid) -> Option<TypeRow> {
        let user_type = |oid, name: &'static str, typtype, typbasetype| TypeRow {
            oid,
            typname: Cow::Borrowed(name),
            typnamespace: PUBLIC,
            typlen: 4,
            typbyval: true,
            typtype,
            // A domain has the category of its base type.
            typcategory: if typbasetype == INT4 { 'N' } else { 'E' },
            typispreferred: false,
            typisdefined: true,
            typdelim: ',',
            typrelid: 0,
            typsubscript: 0,
            typelem: 0,
            typarray: 0,
            // enum_in, enum_out for the enum; domain_in for the domain.
            typinput: if typtype == 'd' { 2597 } else { 3504 },
            typoutput: 3505,
            // domain_recv for the domain, enum_recv for the enum. A domain
            // has the send function of its base type: int4send or enum_send.
            typreceive: if typtype == 'd' { 2598 } else { 3532 },
            typsend: if typbasetype == INT4 { 2407 } else { 3533 },
            typmodin: 0,
            typmodout: 0,
            typstorage: 'p',
            typalign: 'i',
            typnotnull: false,
            typbasetype,
            typtypmod: -1,
            typcollation: 0,
        };
        match oid {
            COLOR => Some(user_type(COLOR, "color", 'e', 0)),
            COLOR_D => Some(user_type(COLOR_D, "color_d", 'd', COLOR)),
            INT4_D => Some(user_type(INT4_D, "int4_d", 'd', INT4)),
            _ => Builtins.type_by_oid(oid),
        }
    }
}

/// Typing a foreign key reads no constant and calls no function.
struct NoEnvironment;

impl Environment for NoEnvironment {
    fn input(&self, _: Oid, _: &str, _: Oid, _: i32) -> Result<turso_ast::Datum> {
        unreachable!("a foreign key reads no constant")
    }

    fn typmod_in(&self, _: Oid, _: &[&str]) -> Result<i32> {
        unreachable!("a foreign key reads no type modifier")
    }

    fn typmod_out(&self, _: Oid, _: i32) -> String {
        unreachable!("the types of these errors have no type modifier")
    }

    fn has_implementation(&self, _: Oid) -> bool {
        unreachable!("a foreign key calls no function")
    }

    fn has_namespace_usage(&self, _: Oid) -> bool {
        unreachable!("a foreign key looks up no name")
    }
}

fn typer() -> Typer {
    Typer::new(
        Arc::new(UserTypes),
        Arc::new(NoEnvironment),
        SearchPath::new(&[PUBLIC]),
    )
}

/// The operators of the key `c_x_fkey` from a column of type `child` to a
/// parent key column of type `parent`.
fn operators(child: Oid, parent: Oid) -> Result<ForeignKeyOperators> {
    typer().foreign_key_operators("c_x_fkey", "x", "a", parent, child)
}

fn incompatible(child: &str, parent: &str) -> Error {
    Error::new(
        "42804",
        "foreign key constraint \"c_x_fkey\" cannot be implemented",
    )
    .with_detail(format!(
        "Key columns \"x\" of the referencing table and \"a\" of the referenced table are of incompatible types: {child} and {parent}."
    ))
}

#[test]
fn same_type_takes_the_equality_of_the_type() {
    // =(integer,integer) is 96.
    assert_eq!(
        operators(INT4, INT4),
        Ok(ForeignKeyOperators {
            pfeqop: 96,
            ppeqop: 96,
            ffeqop: 96,
            child_cast: None,
            opfamily: INTEGER_OPS,
            opcintype: INT4,
            pk_base_type: INT4,
            fk_base_type: INT4,
        })
    );
}

#[test]
fn int4_child_of_int8_parent_takes_the_cross_type_equality() {
    // =(bigint,integer) 416, =(bigint,bigint) 410.
    assert_eq!(
        operators(INT4, INT8),
        Ok(ForeignKeyOperators {
            pfeqop: 416,
            ppeqop: 410,
            ffeqop: 96,
            child_cast: None,
            opfamily: INTEGER_OPS,
            opcintype: INT8,
            pk_base_type: INT8,
            fk_base_type: INT4,
        })
    );
}

#[test]
fn date_child_of_timestamp_parent_takes_the_cross_type_equality() {
    // =(timestamp,date) 2373, =(timestamp,timestamp) 2060, =(date,date) 1093.
    assert_eq!(
        operators(DATE, TIMESTAMP),
        Ok(ForeignKeyOperators {
            pfeqop: 2373,
            ppeqop: 2060,
            ffeqop: 1093,
            child_cast: None,
            opfamily: DATETIME_OPS,
            opcintype: TIMESTAMP,
            pk_base_type: TIMESTAMP,
            fk_base_type: DATE,
        })
    );
}

/// text_ops has no operator for varchar, and varchar casts implicitly to
/// text, so the key casts the child value to text and compares with
/// =(text,text) 98.
#[test]
fn varchar_child_of_text_parent_casts_the_child_value() {
    assert_eq!(
        operators(VARCHAR, TEXT),
        Ok(ForeignKeyOperators {
            pfeqop: 98,
            ppeqop: 98,
            ffeqop: 98,
            child_cast: Some(TEXT),
            opfamily: TEXT_OPS,
            opcintype: TEXT,
            pk_base_type: TEXT,
            fk_base_type: VARCHAR,
        })
    );
}

/// Both column types must cast to anyarray together, which needs one element
/// type.
#[test]
fn int8_array_child_of_int4_array_parent_is_refused() {
    assert_eq!(
        operators(INT8_ARRAY, INT4_ARRAY),
        Err(incompatible("bigint[]", "integer[]"))
    );
}

/// The same enum type passes through anyenum: =(anyenum,anyenum) 3516.
#[test]
fn enum_child_of_the_same_enum_casts_to_anyenum() {
    assert_eq!(
        operators(COLOR, COLOR),
        Ok(ForeignKeyOperators {
            pfeqop: 3516,
            ppeqop: 3516,
            ffeqop: 3516,
            child_cast: Some(ANYENUM),
            opfamily: ENUM_OPS,
            opcintype: ANYENUM,
            pk_base_type: COLOR,
            fk_base_type: COLOR,
        })
    );
}

/// PostgreSQL does not take a domain over an enum as anyenum, and the
/// detail names the domain, not its base type.
#[test]
fn domain_over_enum_child_of_enum_parent_is_refused() {
    assert_eq!(
        operators(COLOR_D, COLOR),
        Err(incompatible("color_d", "color"))
    );
}

/// The family has =(bigint,integer) for the base type of a domain over int4,
/// so the key compares the child value without a cast, as PostgreSQL 18.7
/// stores for `x int4_d REFERENCES p` with `p (a int8 PRIMARY KEY)`.
#[test]
fn domain_over_int4_child_of_int8_parent_takes_the_cross_type_equality() {
    assert_eq!(
        operators(INT4_D, INT8),
        Ok(ForeignKeyOperators {
            pfeqop: 416,
            ppeqop: 410,
            ffeqop: 96,
            child_cast: None,
            opfamily: INTEGER_OPS,
            opcintype: INT8,
            pk_base_type: INT8,
            fk_base_type: INT4,
        })
    );
}
