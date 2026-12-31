//! Ports of `contrib/pgcrypto/pgcrypto.c`.
//!
//! They are the members of the extension `pgcrypto`.
//!
//! Not done: everything else that the extension has.

use turso_core::{Result, Value};
use turso_pg_catalog::PgProc;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION, ERRCODE_INTERNAL_ERROR,
};
use crate::functions::pg_strong_random::pg_strong_random;
use crate::functions::{ports, Extension, Port, C_LANGUAGE};

pub(super) const EXTENSION: Extension = Extension {
    name: "pgcrypto",
    default_version: "1.4",
    other_versions: &["1.3"],
    comment: "cryptographic functions",
    relocatable: true,
    members: MEMBERS,
};

const MEMBERS: &[PgProc] = &[
    PgProc {
        oid: 0,
        proname: "gen_random_bytes",
        pronamespace: 0,
        proowner: 0,
        prolang: C_LANGUAGE,
        procost: 1.0,
        prorows: 0.0,
        provariadic: 0,
        prosupport: 0,
        prokind: 'f',
        prosecdef: false,
        proleakproof: false,
        proisstrict: true,
        proretset: false,
        provolatile: 'v',
        proparallel: 's',
        pronargs: 1,
        pronargdefaults: 0,
        prorettype: 17,
        proargtypes: &[23],
        proallargtypes: None,
        proargmodes: None,
        proargnames: None,
        proargdefaults: None,
        protrftypes: None,
        prosrc: "pg_random_bytes",
        probin: Some("$libdir/pgcrypto"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
    PgProc {
        oid: 0,
        proname: "gen_random_uuid",
        pronamespace: 0,
        proowner: 0,
        prolang: C_LANGUAGE,
        procost: 1.0,
        prorows: 0.0,
        provariadic: 0,
        prosupport: 0,
        prokind: 'f',
        prosecdef: false,
        proleakproof: false,
        proisstrict: false,
        proretset: false,
        provolatile: 'v',
        proparallel: 's',
        pronargs: 0,
        pronargdefaults: 0,
        prorettype: 2950,
        proargtypes: &[],
        proallargtypes: None,
        proargmodes: None,
        proargnames: None,
        proargdefaults: None,
        protrftypes: None,
        prosrc: "pg_random_uuid",
        probin: Some("$libdir/pgcrypto"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
];

pub(super) const PORTS: &[Port] = ports![pg_random_uuid, pg_random_bytes];

/// `gen_random_uuid()`: the function of `uuid.c`.
fn pg_random_uuid(call: &Call<'_>) -> Result<Value> {
    crate::functions::uuid::gen_random_uuid(call)
}

/// `gen_random_bytes(int4)`: that many random bytes, from 1 to 1024.
fn pg_random_bytes(call: &Call<'_>) -> Result<Value> {
    let len = call.int32(0);
    if !(1..=1024).contains(&len) {
        return Err(ereport(
            ERRCODE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION,
            "Length not in range",
        ));
    }
    let mut bytes = vec![0u8; len as usize];
    if !pg_strong_random(&mut bytes) {
        return Err(ereport(
            ERRCODE_INTERNAL_ERROR,
            "could not generate a random number",
        ));
    }
    Ok(datum::bytea(bytes))
}
