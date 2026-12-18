//! Ports of `src/backend/utils/adt/format_type.c`.
//!
//! The C function `format_type_extended` and the functions that it calls
//! are in [crate::functions::lsyscache], because other ports call them.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{check_valid_oidvector, getarg_arraytype};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::lsyscache::{
    format_type_extended, FORMAT_TYPE_ALLOW_INVALID, FORMAT_TYPE_TYPEMOD_GIVEN,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![format_type, oidvectortypes];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `format_type(type_oid, typemod)`: the name of a type as SQL writes it.
/// The function is not strict: a NULL type modifier is no modifier.
fn format_type(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    let type_oid = call.oid(0);
    let mut flags = FORMAT_TYPE_ALLOW_INVALID;
    let typemod = if call.is_null(1) {
        -1
    } else {
        flags |= FORMAT_TYPE_TYPEMOD_GIVEN;
        call.int32(1)
    };
    Ok(datum::text(format_type_allow_invalid(
        call, type_oid, typemod, flags,
    )?))
}

/// `oidvectortypes`: the names of the types of an `oidvector`, with `, `
/// between them.
fn oidvectortypes(call: &Call<'_>) -> Result<Value> {
    let oid_array = getarg_arraytype(call, 0);
    check_valid_oidvector(&oid_array)?;
    let mut result = String::new();
    for (num, element) in oid_array.iter().enumerate() {
        let typid = Oid::try_from(element.integer()).expect("an oid is a u32");
        if num > 0 {
            result.push_str(", ");
        }
        result.push_str(&format_type_allow_invalid(
            call,
            typid,
            -1,
            FORMAT_TYPE_ALLOW_INVALID,
        )?);
    }
    Ok(datum::text(result))
}

/// `format_type_extended` with [FORMAT_TYPE_ALLOW_INVALID], which gives a
/// name for every oid. The text of a type modifier comes from the type's
/// `typmodout` function, called by its oid.
fn format_type_allow_invalid(
    call: &Call<'_>,
    type_oid: Oid,
    typemod: i32,
    flags: u16,
) -> Result<String> {
    let name = format_type_extended(
        call.session(),
        type_oid,
        typemod,
        flags,
        |typmodout, typemod| {
            let text = call.oid_function_call(typmodout, INVALID_OID, &[datum::int32(typemod)])?;
            Ok(datum::get_text(&text).to_string())
        },
    )?;
    Ok(name.expect("an invalid type is allowed"))
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{error_of, run};
    use turso_core::Value;

    fn format(type_oid: Option<u32>, typemod: Option<i32>) -> Value {
        let arg = |value: Option<Value>| value.unwrap_or(Value::Null);
        run(
            "format_type",
            &[
                arg(type_oid.map(datum::oid)),
                arg(typemod.map(datum::int32)),
            ],
        )
    }

    #[test]
    fn format_type_of_postgresql() {
        // select format_type(23, null), format_type(1043, 14), ... on
        // PostgreSQL 18.
        let cases = [
            (23, None, "integer"),
            (1043, Some(14), "character varying(10)"),
            (1043, None, "character varying"),
            (1015, Some(14), "character varying(10)[]"),
            (1042, Some(-1), "bpchar"),
            (1042, None, "character"),
            (1700, Some(655366), "numeric(10,2)"),
            (1184, Some(3), "timestamp(3) with time zone"),
            (1266, Some(2), "time(2) with time zone"),
            (1186, Some(2147418112), "interval(0)"),
            (0, None, "-"),
            (1, None, "???"),
            (25, Some(5), "text(5)"),
            (13000, None, "???"),
            (1560, Some(3), "bit(3)"),
            (1560, Some(-1), "\"bit\""),
            (1562, Some(5), "bit varying(5)"),
            (1083, None, "time without time zone"),
            (11, None, "???"),
            (30, None, "oidvector"),
            (22, None, "int2vector"),
        ];
        for (oid, typemod, name) in cases {
            assert_eq!(format(Some(oid), typemod), datum::text(name), "{oid}");
        }
        assert_eq!(format(None, Some(5)), Value::Null);
    }

    /// PostgreSQL gives `???` for the oid 999999, which no type has. The
    /// port cannot tell a type of a user from no type, and refuses.
    #[test]
    fn format_type_refuses_the_oid_of_a_user_type() {
        assert_eq!(
            error_of("format_type", &[datum::oid(999999), Value::Null]).0,
            "0A000"
        );
    }

    #[test]
    fn oidvectortypes_of_postgresql() {
        // select oidvectortypes('23 1043 0 1 1015'::oidvector),
        // oidvectortypes(''::oidvector), oidvectortypes('25'::oidvector);
        let cases = [
            (
                "23 1043 0 1 1015",
                "integer, character varying, -, ???, character varying[]",
            ),
            ("", ""),
            ("25", "text"),
        ];
        for (vector, names) in cases {
            let vector = run("oidvectorin", &[datum::cstring(vector)]);
            assert_eq!(run("oidvectortypes", &[vector]), datum::text(names));
        }
    }
}
