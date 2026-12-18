//! Rust ports of PostgreSQL 18's built-in functions.
//!
//! Each port has the name of the C function that a pg_proc row's `prosrc` names, and gives the
//! same results and errors. [implementation] finds the port of a row. Each module ports the
//! PostgreSQL source file of the same name. [datum] defines how each type is stored.

mod call;
pub(crate) mod datum;
pub(crate) mod error;
mod numutils;
pub(crate) mod session;

// src/backend/utils/adt, src/backend/access/nbtree/nbtcompare.c,
// src/backend/access/hash/hashfunc.c and src/common/hashfn.c.
mod acl;
mod array_userfuncs;
pub(crate) mod arrayfuncs;
pub(crate) mod arrayutils;
mod ascii;
pub(crate) mod bool;
mod cash;
mod char;
mod cryptohashfuncs;
pub(crate) mod date;
mod datetime;
mod dbsize;
mod domains;
mod encode;
mod enum_funcs;
pub(crate) mod float;
mod foreign;
mod format_type;
mod formatting;
mod geo_ops;
mod hashfn;
mod hashfunc;
mod int;
mod int8;
mod json;
mod jsonb;
mod jsonb_op;
mod jsonfuncs;
mod like;
pub(crate) mod lsyscache;
mod mac;
mod mac8;
mod mbutils;
mod misc;
mod multirangetypes;
mod name;
mod namespace;
mod nbtcompare;
mod network;
mod numeric;
mod oid;
mod oracle_compat;
mod orderedsetaggs;
mod partitionfuncs;
mod pg_crc;
pub(crate) mod pg_locale;
mod pg_lsn;
mod pg_publication;
mod pg_strong_random;
mod pqformat;
mod pseudorandomfuncs;
mod pseudotypes;
mod quote;
mod rangetypes;
mod regex;
mod regexp;
mod regproc;
mod rowtypes;
mod ruleutils;
mod tid;
pub(crate) mod timestamp;
pub(crate) mod uuid;
mod varbit;
mod varchar;
mod varlena;
mod version;
mod windowfuncs;
mod xid;

use std::collections::HashMap;
use std::sync::OnceLock;

use turso_core::{Result, Value};
use turso_pg_catalog::{Oid, PgProc};

pub(crate) use call::{oid_function_call, Call, Internal, ResultColumn, Site, INVALID_OID};
pub(crate) use session::{EnumLabel, EnumType, FixedSession, ProcDescription, Session};

/// A port of a C function that returns one value.
pub(crate) type PgFunction = fn(&Call<'_>) -> Result<Value>;

/// A port of a C function that returns a set: all rows of one call, in order.
/// The engine reads only the rows that it needs.
pub(crate) type PgSetFunction = fn(&Call<'_>) -> Result<Rows>;

type Rows = Box<dyn Iterator<Item = Result<Vec<Value>>> + Send>;

/// A port and the name of its C function (pg_proc.prosrc).
struct Port {
    symbol: &'static str,
    function: PgFunction,
}

/// [Port] for a function that returns a set.
struct SetPort {
    symbol: &'static str,
    function: PgSetFunction,
}

/// A port of a C function that returns one `record`: each column's value, or None for a NULL
/// row. There is no stored composite form, so only a call in FROM runs it.
pub(crate) type PgRowFunction = fn(&Call<'_>) -> Result<Option<Vec<Value>>>;

/// [Port] for a function that returns one row.
struct RowPort {
    symbol: &'static str,
    function: PgRowFunction,
}

/// Lists ports by their Rust names, which are the C names.
macro_rules! ports {
    ($($name:ident),* $(,)?) => {
        &[$($crate::functions::Port { symbol: stringify!($name), function: $name }),*]
    };
}
pub(crate) use ports;

/// [ports] for functions that return a set.
macro_rules! set_ports {
    ($($name:ident),* $(,)?) => {
        &[$($crate::functions::SetPort { symbol: stringify!($name), function: $name }),*]
    };
}
pub(crate) use set_ports;

/// [ports] for functions that return one row.
macro_rules! row_ports {
    ($($name:ident),* $(,)?) => {
        &[$($crate::functions::RowPort { symbol: stringify!($name), function: $name }),*]
    };
}
pub(crate) use row_ports;

/// The ports of each PostgreSQL source file.
const FAMILIES: &[&[Port]] = &[
    acl::PORTS,
    array_userfuncs::PORTS,
    arrayfuncs::PORTS,
    ascii::PORTS,
    bool::PORTS,
    cash::PORTS,
    char::PORTS,
    cryptohashfuncs::PORTS,
    date::PORTS,
    dbsize::PORTS,
    domains::PORTS,
    encode::PORTS,
    enum_funcs::PORTS,
    float::PORTS,
    foreign::PORTS,
    format_type::PORTS,
    formatting::PORTS,
    geo_ops::PORTS,
    hashfunc::PORTS,
    int8::PORTS,
    int::PORTS,
    json::PORTS,
    jsonb::PORTS,
    jsonb_op::PORTS,
    jsonfuncs::PORTS,
    like::PORTS,
    mac8::PORTS,
    mac::PORTS,
    mbutils::PORTS,
    misc::PORTS,
    multirangetypes::PORTS,
    name::PORTS,
    namespace::PORTS,
    nbtcompare::PORTS,
    network::PORTS,
    numeric::PORTS,
    oid::PORTS,
    oracle_compat::PORTS,
    orderedsetaggs::PORTS,
    partitionfuncs::PORTS,
    pg_crc::PORTS,
    pg_lsn::PORTS,
    pseudorandomfuncs::PORTS,
    pseudotypes::PORTS,
    quote::PORTS,
    rangetypes::PORTS,
    regexp::PORTS,
    regproc::PORTS,
    rowtypes::PORTS,
    tid::PORTS,
    timestamp::PORTS,
    uuid::PORTS,
    varbit::PORTS,
    varchar::PORTS,
    varlena::PORTS,
    pg_publication::PORTS,
    ruleutils::PORTS,
    version::PORTS,
    windowfuncs::PORTS,
    xid::PORTS,
];

/// The set-returning ports of each source file.
const SET_FAMILIES: &[&[SetPort]] = &[
    acl::SET_PORTS,
    array_userfuncs::SET_PORTS,
    arrayfuncs::SET_PORTS,
    ascii::SET_PORTS,
    bool::SET_PORTS,
    cash::SET_PORTS,
    char::SET_PORTS,
    cryptohashfuncs::SET_PORTS,
    date::SET_PORTS,
    dbsize::SET_PORTS,
    domains::SET_PORTS,
    encode::SET_PORTS,
    enum_funcs::SET_PORTS,
    float::SET_PORTS,
    foreign::SET_PORTS,
    format_type::SET_PORTS,
    formatting::SET_PORTS,
    geo_ops::SET_PORTS,
    hashfunc::SET_PORTS,
    int8::SET_PORTS,
    int::SET_PORTS,
    json::SET_PORTS,
    jsonb::SET_PORTS,
    jsonb_op::SET_PORTS,
    jsonfuncs::SET_PORTS,
    like::SET_PORTS,
    mac8::SET_PORTS,
    mac::SET_PORTS,
    mbutils::SET_PORTS,
    misc::SET_PORTS,
    multirangetypes::SET_PORTS,
    name::SET_PORTS,
    namespace::SET_PORTS,
    nbtcompare::SET_PORTS,
    network::SET_PORTS,
    numeric::SET_PORTS,
    oid::SET_PORTS,
    oracle_compat::SET_PORTS,
    orderedsetaggs::SET_PORTS,
    partitionfuncs::SET_PORTS,
    pg_crc::SET_PORTS,
    pg_lsn::SET_PORTS,
    pseudorandomfuncs::SET_PORTS,
    pseudotypes::SET_PORTS,
    quote::SET_PORTS,
    rangetypes::SET_PORTS,
    regexp::SET_PORTS,
    regproc::SET_PORTS,
    rowtypes::SET_PORTS,
    tid::SET_PORTS,
    timestamp::SET_PORTS,
    uuid::SET_PORTS,
    varbit::SET_PORTS,
    varchar::SET_PORTS,
    varlena::SET_PORTS,
    pg_publication::SET_PORTS,
    ruleutils::SET_PORTS,
    version::SET_PORTS,
    windowfuncs::SET_PORTS,
    xid::SET_PORTS,
];

/// The one-row ports of each source file that has any.
const ROW_FAMILIES: &[&[RowPort]] = &[jsonfuncs::ROW_PORTS, misc::ROW_PORTS];

/// pg_language `internal`: `prosrc` names a C function of the server.
const INTERNAL_LANGUAGE: Oid = 12;

/// The port of pg_proc row `function`. None when there is no port or it returns a set.
/// A built-in SQL function has no port: name binding inlines its body.
pub(crate) fn implementation(function: Oid) -> Option<PgFunction> {
    static PORTS: OnceLock<HashMap<&'static str, PgFunction>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        by_symbol(
            FAMILIES
                .iter()
                .flat_map(|family| family.iter())
                .map(|port| (port.symbol, port.function)),
        )
    });
    ports.get(internal_symbol(function)?).copied()
}

pub(crate) fn set_implementation(function: Oid) -> Option<PgSetFunction> {
    static PORTS: OnceLock<HashMap<&'static str, PgSetFunction>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        by_symbol(
            SET_FAMILIES
                .iter()
                .flat_map(|family| family.iter())
                .map(|port| (port.symbol, port.function)),
        )
    });
    ports.get(internal_symbol(function)?).copied()
}

/// [implementation] for a row that returns one `record` and no set.
pub(crate) fn row_implementation(function: Oid) -> Option<PgRowFunction> {
    static PORTS: OnceLock<HashMap<&'static str, PgRowFunction>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        by_symbol(
            ROW_FAMILIES
                .iter()
                .flat_map(|family| family.iter())
                .map(|port| (port.symbol, port.function)),
        )
    });
    ports.get(internal_symbol(function)?).copied()
}

/// The C function name of `function`, or None when its language is not `internal`.
fn internal_symbol(function: Oid) -> Option<&'static str> {
    let row = PgProc::by_oid(function)?;
    (row.prolang == INTERNAL_LANGUAGE).then_some(row.prosrc)
}

fn by_symbol<F>(ports: impl Iterator<Item = (&'static str, F)>) -> HashMap<&'static str, F> {
    let mut by_symbol = HashMap::new();
    for (symbol, function) in ports {
        let previous = by_symbol.insert(symbol, function);
        assert!(previous.is_none(), "two ports of {symbol}");
    }
    by_symbol
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use turso_core::LimboError;
    use turso_pg_catalog::PG_PROC;

    /// A port that no pg_proc row names cannot be called. `PORTS` and `SET_PORTS` must also match
    /// the row's `proretset`.
    #[test]
    fn every_port_is_the_function_of_a_pg_proc_row() {
        let symbols = |set: bool| -> HashSet<&str> {
            PG_PROC
                .iter()
                .filter(|row| row.prolang == INTERNAL_LANGUAGE && row.proretset == set)
                .map(|row| row.prosrc)
                .collect()
        };
        let scalar = symbols(false);
        for port in FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            assert!(scalar.contains(symbol), "no pg_proc row runs {symbol}");
        }
        let set = symbols(true);
        for port in SET_FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            assert!(
                set.contains(symbol),
                "no pg_proc row that returns a set runs {symbol}"
            );
        }
        let row: HashSet<&str> = PG_PROC
            .iter()
            .filter(|row| {
                row.prolang == INTERNAL_LANGUAGE
                    && !row.proretset
                    && row.prorettype == lsyscache::RECORDOID
            })
            .map(|row| row.prosrc)
            .collect();
        for port in ROW_FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            assert!(
                row.contains(symbol),
                "no pg_proc row that returns one record runs {symbol}"
            );
        }
    }

    /// Prints how many pg_proc rows have a port. Run with `--nocapture`.
    #[test]
    fn coverage() {
        let ported = PG_PROC
            .iter()
            .filter(|row| {
                implementation(row.oid).is_some()
                    || set_implementation(row.oid).is_some()
                    || row_implementation(row.oid).is_some()
            })
            .count();
        println!("{ported} of {} pg_proc rows have a port", PG_PROC.len());
    }

    /// The first pg_proc row that runs `symbol`.
    pub(super) fn row_of(symbol: &str) -> &'static PgProc {
        PG_PROC
            .iter()
            .find(|row| row.prolang == INTERNAL_LANGUAGE && row.prosrc == symbol)
            .unwrap_or_else(|| panic!("no pg_proc row runs {symbol}"))
    }

    /// Calls `symbol` on `args` in a default [FixedSession], with no collation and no expression.
    /// For other settings, call [oid_function_call].
    pub(super) fn call(symbol: &str, args: &[Value]) -> Result<Value> {
        oid_function_call(
            row_of(symbol).oid,
            &Site::DIRECT,
            &FixedSession::default(),
            args,
        )
    }

    pub(super) fn run(symbol: &str, args: &[Value]) -> Value {
        call(symbol, args).unwrap()
    }

    /// The SQLSTATE and message of a call's error.
    pub(super) fn error_of(symbol: &str, args: &[Value]) -> (&'static str, String) {
        match call(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    /// The rows of set-returning `symbol` on `args`, set up as in [call].
    pub(super) fn call_set(symbol: &str, args: &[Value]) -> Result<Vec<Vec<Value>>> {
        let row = PG_PROC
            .iter()
            .find(|row| row.prolang == INTERNAL_LANGUAGE && row.prosrc == symbol && row.proretset)
            .unwrap_or_else(|| panic!("no pg_proc row that returns a set runs {symbol}"));
        let port = set_implementation(row.oid).unwrap_or_else(|| panic!("no port of {symbol}"));
        let session = FixedSession::default();
        port(&Call::new(&Site::DIRECT, &session, args))?.collect()
    }

    pub(super) fn run_set(symbol: &str, args: &[Value]) -> Vec<Vec<Value>> {
        call_set(symbol, args).unwrap()
    }

    /// [error_of] for a set-returning function.
    pub(super) fn set_error_of(symbol: &str, args: &[Value]) -> (&'static str, String) {
        match call_set(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    pub(super) fn i(value: impl Into<i64>) -> Value {
        Value::from_i64(value.into())
    }

    pub(super) fn int16(value: Value) -> i16 {
        datum::get_int16(&value)
    }

    pub(super) fn int32(value: Value) -> i32 {
        datum::get_int32(&value)
    }
}
