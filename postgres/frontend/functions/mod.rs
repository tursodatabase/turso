//! Rust ports of PostgreSQL 18's built-in functions.
//!
//! Each port has the name of the C function that a pg_proc row's `prosrc` names, and gives the
//! same results and errors. [implementation] finds the port of a row. Each module ports the
//! PostgreSQL source file of the same name. [datum] defines how each type is stored.

mod call;
pub(crate) mod datum;
pub(crate) mod error;
mod numutils;
pub(crate) use numutils::pg_strtoint64;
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
pub(crate) use date::anytime_typmod_check;
mod datetime;
mod dbsize;
mod domains;
pub(crate) mod encode;
mod enum_funcs;
pub(crate) mod extension;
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
pub(crate) mod numeric;
mod oid;
mod oracle_compat;
mod orderedsetaggs;
mod partitionfuncs;
mod pg_crc;
pub(crate) mod pg_locale;
mod pg_lsn;
mod pg_publication;
mod pg_strong_random;
mod pgcrypto;
mod pqformat;
pub(crate) mod pseudorandomfuncs;
mod pseudotypes;
pub(crate) mod quote;
mod rangetypes;
mod regex;
mod regexp;
pub(crate) mod regproc;
pub(crate) mod rowtypes;
pub(crate) mod ruleutils;
mod stack_depth;
mod tid;
pub(crate) mod timestamp;
pub(crate) use timestamp::anytimestamp_typmod_check;
pub(crate) mod uuid;
mod uuid_ossp;
mod varbit;
mod varchar;
mod varlena;
mod version;
pub use version::SERVER_VERSION;
mod windowfuncs;
mod xid;

use std::collections::HashMap;
use std::sync::OnceLock;

use turso_core::dialect::{CallContext, SequenceFunction, TableFuncRows};
use turso_core::{ast, Connection, Register, Result, Value};
use turso_pg_catalog::{Oid, PgProc};

pub(crate) use call::{oid_function_call, Call, Internal, ResultColumn, Site, INVALID_OID};
pub(crate) use session::{
    CatalogLookup, EnumLabel, EnumType, FixedSession, ProcDescription, Session,
};
pub(crate) use windowfuncs::window_function;

/// A port of a C function that returns one value.
pub(crate) type PgFunction = fn(&Call<'_>) -> Result<Value>;

/// A port of a C function that returns a set: all rows of one call, in order.
/// Core reads only the rows that it needs.
pub(crate) type PgSetFunction = fn(&Call<'_>) -> Result<Rows>;

type Rows = Box<dyn Iterator<Item = Result<Vec<Value>>> + Send>;

/// A port of a C function that returns one `record`: each column's value, or None for a NULL
/// row. There is no stored composite form, so only a call in FROM runs it.
pub(crate) type PgRowFunction = fn(&Call<'_>) -> Result<Option<Vec<Value>>>;

/// A function of [crate::backend_functions], which reads the connection. It returns one value.
/// Core does not call a strict one with a NULL argument.
pub(crate) type BackendFunction = fn(&Connection, &[Register]) -> Result<Value>;

/// [BackendFunction] for a function that returns one row in FROM: the rows for the expected
/// columns.
pub(crate) type BackendRowFunction =
    fn(&CallContext<'_>, &[ast::ValueType], &[Value]) -> Result<TableFuncRows>;

/// A port, by what its C function returns and what it reads.
#[derive(Clone, Copy)]
pub(crate) enum PortFn {
    Scalar(PgFunction),
    Set(PgSetFunction),
    Row(PgRowFunction),
    Backend(BackendFunction),
    BackendRow(BackendRowFunction),
    /// nextval or setval, which core runs with its own sequence code.
    Sequence(SequenceFunction),
}

/// A port and the name of its C function (pg_proc.prosrc).
pub(crate) struct Port {
    symbol: &'static str,
    function: PortFn,
}

impl Port {
    pub(crate) const fn new(symbol: &'static str, function: PortFn) -> Self {
        Self { symbol, function }
    }
}

/// Lists ports by their Rust names, which are the C names. The functions that return one value
/// come first, then after `; set:` those that return a set, then after `; row:` those that return
/// one row: `ports![int4in, int4out; set: generate_series_int4]`.
macro_rules! ports {
    (
        $($scalar:ident),* $(,)?
        $(; set: $($set:ident),* $(,)?)?
        $(; row: $($row:ident),* $(,)?)?
    ) => {
        &[
            $($crate::functions::Port {
                symbol: stringify!($scalar),
                function: $crate::functions::PortFn::Scalar($scalar),
            },)*
            $($($crate::functions::Port {
                symbol: stringify!($set),
                function: $crate::functions::PortFn::Set($set),
            },)*)?
            $($($crate::functions::Port {
                symbol: stringify!($row),
                function: $crate::functions::PortFn::Row($row),
            },)*)?
        ]
    };
}
pub(crate) use ports;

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
    extension::PORTS,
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
    pgcrypto::PORTS,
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
    uuid_ossp::PORTS,
    varbit::PORTS,
    varchar::PORTS,
    varlena::PORTS,
    pg_publication::PORTS,
    ruleutils::PORTS,
    version::PORTS,
    xid::PORTS,
    crate::backend_functions::PORTS,
];

/// pg_language `internal`: `prosrc` names a C function of the server.
const INTERNAL_LANGUAGE: Oid = 12;

/// pg_language `c`.
pub(crate) const C_LANGUAGE: Oid = 13;

/// An extension that this build has.
pub(crate) struct Extension {
    pub(crate) name: &'static str,
    pub(crate) default_version: &'static str,
    /// The versions that PostgreSQL 18 installs and this build does not.
    pub(crate) other_versions: &'static [&'static str],
    pub(crate) comment: &'static str,
    pub(crate) relocatable: bool,
    pub(crate) members: &'static [PgProc],
}

/// The port of pg_proc row `function`. None when there is no port.
/// A built-in SQL function has no port: name binding inlines its body.
pub(crate) fn port(function: Oid) -> Option<PortFn> {
    port_of_symbol(internal_symbol(function)?)
}

/// The port of the C function `symbol`.
pub(crate) fn port_of_symbol(symbol: &str) -> Option<PortFn> {
    static PORTS: OnceLock<HashMap<&'static str, PortFn>> = OnceLock::new();
    let ports = PORTS.get_or_init(|| {
        let mut by_symbol = HashMap::new();
        for port in FAMILIES.iter().flat_map(|family| family.iter()) {
            let previous = by_symbol.insert(port.symbol, port.function);
            assert!(previous.is_none(), "two ports of {}", port.symbol);
        }
        by_symbol
    });
    ports.get(symbol).copied()
}

/// The port of pg_proc row `function` when it returns one value.
pub(crate) fn implementation(function: Oid) -> Option<PgFunction> {
    match port(function)? {
        PortFn::Scalar(function) => Some(function),
        PortFn::Set(_)
        | PortFn::Row(_)
        | PortFn::Backend(_)
        | PortFn::BackendRow(_)
        | PortFn::Sequence(_) => None,
    }
}

/// The C function name of `function`, or None when its language is not `internal`.
fn internal_symbol(function: Oid) -> Option<&'static str> {
    let row = PgProc::by_oid(function)?;
    (row.prolang == INTERNAL_LANGUAGE).then_some(row.prosrc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::PgError;
    use turso_core::LimboError;
    use turso_pg_catalog::{PG_LANGUAGE, PG_PROC};
    use turso_pg_parser::SqlState;

    /// A port that no pg_proc row or member of an extension names cannot be called. The kind of a
    /// port must also match the row's `proretset` and `prorettype`.
    #[test]
    fn every_port_is_the_function_of_a_pg_proc_row() {
        let rows = |port: &Port| {
            PG_PROC
                .iter()
                .filter(|row| row.prolang == INTERNAL_LANGUAGE && row.prosrc == port.symbol)
                .chain(
                    extension::EXTENSIONS
                        .iter()
                        .flat_map(|extension| extension.members)
                        .filter(|row| row.prosrc == port.symbol),
                )
                .collect::<Vec<_>>()
        };
        for port in FAMILIES.iter().flat_map(|family| family.iter()) {
            let symbol = port.symbol;
            let matches = |row: &&PgProc| match port.function {
                PortFn::Scalar(_) | PortFn::Backend(_) | PortFn::Sequence(_) => !row.proretset,
                PortFn::Set(_) => row.proretset,
                PortFn::Row(_) | PortFn::BackendRow(_) => {
                    !row.proretset && row.prorettype == lsyscache::RECORDOID
                }
            };
            assert!(
                rows(port).iter().any(matches),
                "no pg_proc row of the kind of the port runs {symbol}"
            );
        }
    }

    #[test]
    fn the_language_constants_are_the_oids_of_the_language_rows() {
        let oid_of = |name: &str| {
            PG_LANGUAGE
                .iter()
                .find(|row| row.lanname == name)
                .map(|row| row.oid)
        };
        assert_eq!(oid_of("internal"), Some(INTERNAL_LANGUAGE));
        assert_eq!(oid_of("c"), Some(C_LANGUAGE));
        assert_eq!(oid_of("sql"), Some(crate::type_catalog::SQL_LANGUAGE_OID));
    }

    /// Prints how many pg_proc rows have a port. Run with `--nocapture`.
    #[test]
    fn coverage() {
        let ported = PG_PROC.iter().filter(|row| port(row.oid).is_some()).count();
        println!("{ported} of {} pg_proc rows have a port", PG_PROC.len());
    }

    /// The port of the pg_proc row `function`, which returns a set.
    pub(super) fn set_port(function: Oid) -> PgSetFunction {
        match port(function) {
            Some(PortFn::Set(port)) => port,
            _ => panic!("no port of the set-returning function {function}"),
        }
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

    /// The SQLSTATE and the message of an error that a port raised. A test
    /// compares it with the pair that it expects.
    #[derive(Debug)]
    pub(super) struct Raised(pub(super) SqlState, pub(super) String);

    impl From<LimboError> for Raised {
        fn from(error: LimboError) -> Self {
            let PgError { code, message, .. } = PgError::expect(&error).clone();
            Self(code, message)
        }
    }

    impl PartialEq<(&str, String)> for Raised {
        fn eq(&self, (code, message): &(&str, String)) -> bool {
            self.0 == *code && self.1 == *message
        }
    }

    /// The SQLSTATE and message of a call's error.
    pub(super) fn error_of(symbol: &str, args: &[Value]) -> Raised {
        call(symbol, args).unwrap_err().into()
    }

    /// The rows of set-returning `symbol` on `args`, set up as in [call].
    pub(super) fn call_set(symbol: &str, args: &[Value]) -> Result<Vec<Vec<Value>>> {
        let row = PG_PROC
            .iter()
            .find(|row| row.prolang == INTERNAL_LANGUAGE && row.prosrc == symbol && row.proretset)
            .unwrap_or_else(|| panic!("no pg_proc row that returns a set runs {symbol}"));
        let port = set_port(row.oid);
        let session = FixedSession::default();
        port(&Call::new(&Site::DIRECT, &session, args))?.collect()
    }

    pub(super) fn run_set(symbol: &str, args: &[Value]) -> Vec<Vec<Value>> {
        call_set(symbol, args).unwrap()
    }

    /// [error_of] for a set-returning function.
    pub(super) fn set_error_of(symbol: &str, args: &[Value]) -> Raised {
        call_set(symbol, args).unwrap_err().into()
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
