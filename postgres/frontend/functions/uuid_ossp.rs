//! Ports of `contrib/uuid-ossp/uuid-ossp.c`.
//!
//! They are the members of the extension `uuid-ossp`.
//!
//! Not done: `uuid_generate_v1`, `uuid_generate_v1mc`, `uuid_generate_v3` and
//! `uuid_generate_v5`.

use turso_core::{Result, Value};
use turso_pg_catalog::PgProc;

use crate::functions::call::Call;
use crate::functions::uuid::uuid;
use crate::functions::{ports, Extension, Port, C_LANGUAGE};

pub(super) const EXTENSION: Extension = Extension {
    name: "uuid-ossp",
    default_version: "1.1",
    other_versions: &[],
    comment: "generate universally unique identifiers (UUIDs)",
    relocatable: true,
    members: MEMBERS,
};

const MEMBERS: &[PgProc] = &[
    PgProc {
        oid: 0,
        proname: "uuid_generate_v4",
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
        pronargs: 0,
        pronargdefaults: 0,
        prorettype: 2950,
        proargtypes: &[],
        proallargtypes: None,
        proargmodes: None,
        proargnames: None,
        proargdefaults: None,
        protrftypes: None,
        prosrc: "uuid_generate_v4",
        probin: Some("$libdir/uuid-ossp"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
    PgProc {
        oid: 0,
        proname: "uuid_nil",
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
        provolatile: 'i',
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
        prosrc: "uuid_nil",
        probin: Some("$libdir/uuid-ossp"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
    PgProc {
        oid: 0,
        proname: "uuid_ns_dns",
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
        provolatile: 'i',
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
        prosrc: "uuid_ns_dns",
        probin: Some("$libdir/uuid-ossp"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
    PgProc {
        oid: 0,
        proname: "uuid_ns_oid",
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
        provolatile: 'i',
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
        prosrc: "uuid_ns_oid",
        probin: Some("$libdir/uuid-ossp"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
    PgProc {
        oid: 0,
        proname: "uuid_ns_url",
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
        provolatile: 'i',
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
        prosrc: "uuid_ns_url",
        probin: Some("$libdir/uuid-ossp"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
    PgProc {
        oid: 0,
        proname: "uuid_ns_x500",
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
        provolatile: 'i',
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
        prosrc: "uuid_ns_x500",
        probin: Some("$libdir/uuid-ossp"),
        prosqlbody: None,
        proconfig: None,
        proacl: None,
    },
];

pub(super) const PORTS: &[Port] = ports![
    uuid_nil,
    uuid_ns_dns,
    uuid_ns_url,
    uuid_ns_oid,
    uuid_ns_x500,
    uuid_generate_v4,
];

/// The namespace of the names of RFC 4122, which differs from the others in the byte 3.
const fn namespace(byte: u8) -> [u8; 16] {
    [
        0x6b, 0xa7, 0xb8, byte, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30,
        0xc8,
    ]
}

/// `uuid_nil()`: the UUID of 128 zero bits.
fn uuid_nil(_call: &Call<'_>) -> Result<Value> {
    Ok(uuid([0; 16]))
}

/// `uuid_ns_dns()`: the namespace of the domain names.
fn uuid_ns_dns(_call: &Call<'_>) -> Result<Value> {
    Ok(uuid(namespace(0x10)))
}

/// `uuid_ns_url()`: the namespace of the URLs.
fn uuid_ns_url(_call: &Call<'_>) -> Result<Value> {
    Ok(uuid(namespace(0x11)))
}

/// `uuid_ns_oid()`: the namespace of the ISO object identifiers.
fn uuid_ns_oid(_call: &Call<'_>) -> Result<Value> {
    Ok(uuid(namespace(0x12)))
}

/// `uuid_ns_x500()`: the namespace of the X.500 distinguished names.
fn uuid_ns_x500(_call: &Call<'_>) -> Result<Value> {
    Ok(uuid(namespace(0x14)))
}

/// `uuid_generate_v4()`: a random UUID, as `gen_random_uuid()` makes.
fn uuid_generate_v4(call: &Call<'_>) -> Result<Value> {
    crate::functions::uuid::gen_random_uuid(call)
}
