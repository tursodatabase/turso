//! Tests that need user types. For each `fkey` case of [TyperState::foreign_key_comparison],
//! `expected/generate.py` runs `CREATE TABLE p (a <parent type> PRIMARY KEY)` and
//! `CREATE TABLE c (x <child type> REFERENCES p)`, and writes pg_constraint's operators and
//! the key's operator class, or the error.

use std::borrow::Cow;
use std::sync::Arc;

use super::common::T;
use crate::typing::{
    Builtins, Catalog, Environment, ForeignKeyOperators, Oid, SearchPath, TypeRow, TyperState,
};
use turso_core::Result;

const INT4: Oid = 23;
const INT8: Oid = 20;
const TEXT: Oid = 25;
const VARCHAR: Oid = 1043;
const DATE: Oid = 1082;
const TIMESTAMP: Oid = 1114;
const INT4_ARRAY: Oid = 1007;
const INT8_ARRAY: Oid = 1016;
const ANYENUM: Oid = 3500;

/// The schema public.
const PUBLIC: Oid = 2200;
/// `CREATE TYPE color AS ENUM ('red', 'blue')`. `expected/generate.py` creates the same types.
const COLOR: Oid = 90_001;
/// `CREATE DOMAIN color_d AS color`.
const COLOR_D: Oid = 90_002;
/// `CREATE DOMAIN int4_d AS int4`.
const INT4_D: Oid = 90_003;
/// `CREATE DOMAIN int4range_d AS int4range`.
const INT4RANGE_D: Oid = 90_004;
/// `CREATE DOMAIN int4multirange_d AS int4multirange`.
const INT4MULTIRANGE_D: Oid = 90_005;
const INT4RANGE: Oid = 3904;
const INT4MULTIRANGE: Oid = 4451;

/// The built-in rows, and the user types above.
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
            // domain_in for a domain, enum_in for the enum.
            typinput: if typtype == 'd' { 2597 } else { 3506 },
            // A domain has its base type's output function: int4out or enum_out.
            typoutput: if typbasetype == INT4 { 43 } else { 3507 },
            // domain_recv for the domain, enum_recv for the enum.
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
            INT4RANGE_D => Some(domain_over(INT4RANGE_D, "int4range_d", INT4RANGE)),
            INT4MULTIRANGE_D => Some(domain_over(
                INT4MULTIRANGE_D,
                "int4multirange_d",
                INT4MULTIRANGE,
            )),
            _ => Builtins.type_by_oid(oid),
        }
    }
}

/// The pg_type row of a domain over the built-in type `base`.
fn domain_over(oid: Oid, name: &'static str, base: Oid) -> TypeRow {
    let base_row = Builtins
        .type_by_oid(base)
        .expect("the base type is built in");
    TypeRow {
        oid,
        typname: Cow::Borrowed(name),
        typnamespace: PUBLIC,
        typtype: 'd',
        typarray: 0,
        // domain_in and domain_recv.
        typinput: 2597,
        typreceive: 2598,
        typbasetype: base,
        typtypmod: -1,
        ..base_row
    }
}

/// Typing a foreign key reads no constant and calls no function.
struct NoEnvironment;

impl Environment for NoEnvironment {
    fn searching(&self, _: &SearchPath) -> Arc<dyn Environment> {
        unreachable!("a foreign key does not change the search path")
    }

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

fn typer() -> TyperState {
    TyperState::new(
        Arc::new(UserTypes),
        Arc::new(NoEnvironment),
        SearchPath::new(&[PUBLIC]),
    )
}

/// The operators of `c_x_fkey` from a `child` column to a `parent` key column.
fn operators(child: Oid, parent: Oid) -> Result<ForeignKeyOperators> {
    typer().foreign_key_comparison("c_x_fkey", "x", "a", parent, child)
}

/// The fields that PostgreSQL does not store: the cast of the child value, and the base types.
fn port_only(operators: &Result<ForeignKeyOperators>) -> Option<(Option<Oid>, Oid, Oid)> {
    operators.as_ref().ok().map(|operators| {
        (
            operators.child_cast,
            operators.pk_base_type,
            operators.fk_base_type,
        )
    })
}

#[test]
fn foreign_key_operators() {
    let t = T::new("foreign_key_operators");
    let int4_int4 = operators(INT4, INT4);
    t.fkey("int4", "int4", &int4_int4);
    assert_eq!(port_only(&int4_int4), Some((None, INT4, INT4)));

    let int4_int8 = operators(INT4, INT8);
    t.fkey("int4", "int8", &int4_int8);
    assert_eq!(port_only(&int4_int8), Some((None, INT8, INT4)));

    let date_timestamp = operators(DATE, TIMESTAMP);
    t.fkey("date", "timestamp", &date_timestamp);
    assert_eq!(port_only(&date_timestamp), Some((None, TIMESTAMP, DATE)));

    // text_ops has no varchar operator, so the key casts the child value to text.
    let varchar_text = operators(VARCHAR, TEXT);
    t.fkey("varchar", "text", &varchar_text);
    assert_eq!(port_only(&varchar_text), Some((Some(TEXT), TEXT, VARCHAR)));

    // Both column types must cast to anyarray together, so they need one element type.
    t.fkey("int8[]", "int4[]", &operators(INT8_ARRAY, INT4_ARRAY));

    // The same enum type passes through anyenum.
    let color_color = operators(COLOR, COLOR);
    t.fkey("color", "color", &color_color);
    assert_eq!(port_only(&color_color), Some((Some(ANYENUM), COLOR, COLOR)));

    // A domain over an enum is not anyenum, and the detail names the domain.
    t.fkey("color_d", "color", &operators(COLOR_D, COLOR));

    // The family has =(bigint,integer) for the base type of a domain over int4, so no cast.
    let int4_d_int8 = operators(INT4_D, INT8);
    t.fkey("int4_d", "int8", &int4_d_int8);
    assert_eq!(port_only(&int4_d_int8), Some((None, INT8, INT4)));
    t.done();
}

/// `WITH RECURSIVE r(c) AS (SELECT c FROM x UNION SELECT c FROM r)` for a column `c` of each
/// type. PostgreSQL hashes the rows, and a domain over a range type has no hash function.
#[test]
fn recursive_union_hashing() {
    let t = T::new("recursive_union_hashing");
    let hashes = |ty: Oid| {
        let value = turso_ast::ValueType {
            ty: turso_ast::DialectType::plain(turso_ast::TypeId(ty)),
            collation: turso_ast::CollationId::NONE,
        };
        typer()
            .key_order(value, turso_ast::typed::KeyRequirement::RecursiveUnion)
            .map(|_| "ok".to_string())
    };
    t.recunion("int4_d", hashes(INT4_D));
    t.recunion("int4range", hashes(INT4RANGE));
    t.recunion("int4range_d", hashes(INT4RANGE_D));
    t.recunion("int4multirange", hashes(INT4MULTIRANGE));
    t.recunion("int4multirange_d", hashes(INT4MULTIRANGE_D));
    t.done();
}
