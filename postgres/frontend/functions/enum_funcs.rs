//! Ports of `src/backend/utils/adt/enum.c`: the functions of enums.
//!
//! An enum value is the oid of its pg_enum row. The ports read the rows of
//! pg_enum through [Session::enum_type] and [Session::enum_type_of_label].
//!
//! [Session::enum_type]: crate::functions::session::Session::enum_type
//! [Session::enum_type_of_label]: crate::functions::session::Session::enum_type_of_label

use std::cmp::Ordering;
use std::sync::Arc;

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::construct_array;
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_BINARY_REPRESENTATION,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
    ERRCODE_UNSAFE_NEW_ENUM_VALUE_USAGE,
};
use crate::functions::lsyscache::format_type_be;
use crate::functions::pqformat::pq_getmsgtext;
use crate::functions::session::{EnumLabel, EnumType, Session};
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    enum_in,
    enum_out,
    enum_recv,
    enum_send,
    enum_lt,
    enum_le,
    enum_eq,
    enum_ne,
    enum_ge,
    enum_gt,
    enum_smaller,
    enum_larger,
    enum_cmp,
    enum_first,
    enum_last,
    enum_range_bounds,
    enum_range_all,
];

/// `NAMEDATALEN`.
const NAMEDATALEN: usize = 64;

fn enum_in(call: &Call<'_>) -> Result<Value> {
    let name = call.cstring(0);
    let enumtypoid = call.oid(1);
    label_oid(call, enumtypoid, name)
}

fn enum_out(call: &Call<'_>) -> Result<Value> {
    let enumval = call.oid(0);
    Ok(datum::cstring(label_of(call, enumval)?))
}

fn enum_recv(call: &Call<'_>) -> Result<Value> {
    let name = pq_getmsgtext(call.bytea(0))?;
    let enumtypoid = call.oid(1);
    label_oid(call, enumtypoid, name)
}

fn enum_send(call: &Call<'_>) -> Result<Value> {
    let enumval = call.oid(0);
    Ok(datum::bytea(label_of(call, enumval)?.into_bytes()))
}

/// The oid of the label `name` of the enum `enumtypoid`: what `enum_in`
/// and `enum_recv` look up.
fn label_oid(call: &Call<'_>, enumtypoid: Oid, name: &str) -> Result<Value> {
    let enum_type = call.session().enum_type(enumtypoid);
    // PostgreSQL checks the length before the lookup, with the same error.
    let label = enum_type.as_ref().and_then(|enum_type| {
        (name.len() < NAMEDATALEN)
            .then(|| enum_type.labels.iter().find(|label| label.label == name))
            .flatten()
    });
    match label {
        Some(label) => safe_label(call, enum_type.as_deref().expect("it has the label"), label),
        None => Err(ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!(
                "invalid input value for enum {}: \"{name}\"",
                type_name(call.session(), enumtypoid, enum_type.as_deref())?
            ),
        )),
    }
}

/// The label of the enum value `enumval`: what `enum_out` and `enum_send`
/// read.
fn label_of(call: &Call<'_>, enumval: Oid) -> Result<String> {
    call.session()
        .enum_type_of_label(enumval)
        .and_then(|enum_type| {
            enum_type
                .label_by_oid(enumval)
                .map(|label| label.label.clone())
        })
        .ok_or_else(|| invalid_internal_value(enumval))
}

/// `format_type_be` of the type `enumtypoid`, whose enum `enum_type` is,
/// or None when `enumtypoid` is not an enum: a direct call of `enum_in`
/// can give it another type, which is then a built-in type.
fn type_name(
    session: &dyn Session,
    enumtypoid: Oid,
    enum_type: Option<&EnumType>,
) -> Result<String> {
    match enum_type {
        Some(enum_type) => Ok(enum_type.name.clone()),
        None => format_type_be(session, enumtypoid),
    }
}

fn invalid_internal_value(enumval: Oid) -> turso_core::LimboError {
    ereport(
        ERRCODE_INVALID_BINARY_REPRESENTATION,
        format!("invalid internal value for enum: {enumval}"),
    )
}

/// `enum_cmp_internal`.
fn enum_cmp_internal(call: &Call<'_>, arg1: Oid, arg2: Oid) -> Result<Ordering> {
    // Equal oids are equal no matter what.
    if arg1 == arg2 {
        return Ok(Ordering::Equal);
    }
    // Even oids were given in the order of the labels.
    if arg1 & 1 == 0 && arg2 & 1 == 0 {
        return Ok(arg1.cmp(&arg2));
    }
    compare_values_of_enum(call.session(), arg1, arg2)
}

/// `compare_values_of_enum` of `typcache.c`: the order of the sort orders
/// of the two labels.
fn compare_values_of_enum(session: &dyn Session, arg1: Oid, arg2: Oid) -> Result<Ordering> {
    let sort_order = |arg: Oid| {
        session
            .enum_sort_order(arg)
            .ok_or_else(|| invalid_internal_value(arg))
    };
    let (order1, order2) = (sort_order(arg1)?, sort_order(arg2)?);
    Ok(order1
        .partial_cmp(&order2)
        .expect("the sort order of an enum label is a number"))
}

fn enum_lt(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::bool(enum_cmp_internal(call, a, b)?.is_lt()))
}

fn enum_le(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::bool(enum_cmp_internal(call, a, b)?.is_le()))
}

fn enum_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) == call.oid(1)))
}

fn enum_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) != call.oid(1)))
}

fn enum_ge(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::bool(enum_cmp_internal(call, a, b)?.is_ge()))
}

fn enum_gt(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::bool(enum_cmp_internal(call, a, b)?.is_gt()))
}

fn enum_smaller(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::oid(if enum_cmp_internal(call, a, b)?.is_lt() {
        a
    } else {
        b
    }))
}

fn enum_larger(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::oid(if enum_cmp_internal(call, a, b)?.is_gt() {
        a
    } else {
        b
    }))
}

fn enum_cmp(call: &Call<'_>) -> Result<Value> {
    let (a, b) = (call.oid(0), call.oid(1));
    Ok(datum::int32(match enum_cmp_internal(call, a, b)? {
        Ordering::Less => -1,
        Ordering::Equal => 0,
        Ordering::Greater => 1,
    }))
}

/// The enum of the first argument of the call, which the expression gives
/// (`get_fn_expr_argtype`). The value of the argument is not read: it can
/// be NULL.
fn enum_of_argument(call: &Call<'_>) -> Result<Arc<EnumType>> {
    let enumtypoid = call.arg_type(0);
    if enumtypoid == INVALID_OID {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "could not determine actual enum type",
        ));
    }
    Ok(call.session().enum_type(enumtypoid).unwrap_or_else(|| {
        panic!("the argument of type {enumtypoid} of an enum function is an enum")
    }))
}

fn enum_first(call: &Call<'_>) -> Result<Value> {
    let enum_type = enum_of_argument(call)?;
    match enum_type.labels.first() {
        Some(label) => safe_label(call, &enum_type, label),
        None => Err(contains_no_values(&enum_type)),
    }
}

fn enum_last(call: &Call<'_>) -> Result<Value> {
    let enum_type = enum_of_argument(call)?;
    match enum_type.labels.last() {
        Some(label) => safe_label(call, &enum_type, label),
        None => Err(contains_no_values(&enum_type)),
    }
}

fn contains_no_values(enum_type: &EnumType) -> turso_core::LimboError {
    ereport(
        ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
        format!("enum {} contains no values", enum_type.name),
    )
}

/// The two-argument `enum_range`. This function is not strict: a NULL
/// bound is no bound.
fn enum_range_bounds(call: &Call<'_>) -> Result<Value> {
    let lower = if call.is_null(0) {
        INVALID_OID
    } else {
        call.oid(0)
    };
    let upper = if call.is_null(1) {
        INVALID_OID
    } else {
        call.oid(1)
    };
    let enum_type = enum_of_argument(call)?;
    enum_range_internal(call, &enum_type, lower, upper)
}

/// The one-argument `enum_range`.
fn enum_range_all(call: &Call<'_>) -> Result<Value> {
    let enum_type = enum_of_argument(call)?;
    enum_range_internal(call, &enum_type, INVALID_OID, INVALID_OID)
}

/// `enum_range_internal`: the labels from `lower` to `upper` in the order
/// of their sort orders. An invalid oid is no bound.
fn enum_range_internal(
    call: &Call<'_>,
    enum_type: &EnumType,
    lower: Oid,
    upper: Oid,
) -> Result<Value> {
    let mut elems = Vec::new();
    let mut left_found = lower == INVALID_OID;
    for label in &enum_type.labels {
        if !left_found && lower == label.oid {
            left_found = true;
        }
        if left_found {
            elems.push(safe_label(call, enum_type, label)?);
        }
        if upper != INVALID_OID && upper == label.oid {
            break;
        }
    }
    construct_array(&elems, enum_type.oid)
}

/// The value of `label`, after `check_safe_enum_use`: a label that the running transaction
/// added cannot be used before the commit, because a rollback would leave index keys whose
/// label has no row.
fn safe_label(call: &Call<'_>, enum_type: &EnumType, label: &EnumLabel) -> Result<Value> {
    if call.session().enum_row_is_uncommitted(label.oid) {
        // FIXME(pg-oid-counter): PostgreSQL accepts this, because a rollback removes the enum too.
        // Here ROLLBACK TO SAVEPOINT gives the oid of the label to the next label, which can have
        // another place. A deleted index key can still have that oid, and would then change its
        // place in the index. An oid counter that a rollback does not set back replaces this.
        if call.session().enum_row_is_uncommitted(enum_type.oid) {
            return Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "use of the new value \"{}\" of enum type {} before the commit is not \
                     supported",
                    label.label, enum_type.name
                ),
            ));
        }
        return Err(Report::new(
            ERRCODE_UNSAFE_NEW_ENUM_VALUE_USAGE,
            format!(
                "unsafe use of new value \"{}\" of enum type {}",
                label.label, enum_type.name
            ),
        )
        .hint("New enum values must be committed before they can be used.")
        .into());
    }
    Ok(datum::oid(label.oid))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::call::Site;
    use crate::functions::oid_function_call;
    use crate::functions::session::{EnumLabel, FixedSession};
    use crate::functions::tests::row_of;

    /// The enum `mood` with the labels `sad`, `ok` and `happy`. `ok` has an
    /// odd oid and sorts between the other two, as a label that ALTER TYPE
    /// adds does.
    fn mood() -> EnumType {
        EnumType {
            oid: 20000,
            name: "mood".to_string(),
            labels: vec![
                EnumLabel {
                    oid: 20002,
                    sort_order: 1.0,
                    label: "sad".to_string(),
                },
                EnumLabel {
                    oid: 20007,
                    sort_order: 1.5,
                    label: "ok".to_string(),
                },
                EnumLabel {
                    oid: 20004,
                    sort_order: 2.0,
                    label: "happy".to_string(),
                },
            ],
        }
    }

    fn call_with(symbol: &str, arg_types: &[Oid], args: &[Value]) -> Result<Value> {
        let site = Site {
            arg_types: arg_types.to_vec(),
            ..Site::DIRECT
        };
        let session = FixedSession::default().with_enum(mood());
        oid_function_call(row_of(symbol).oid, &site, &session, args)
    }

    fn call(symbol: &str, args: &[Value]) -> Result<Value> {
        call_with(symbol, &[], args)
    }

    fn code(result: Result<Value>) -> (&'static str, String) {
        match result.unwrap_err() {
            turso_core::LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn input_and_output_read_the_labels() {
        assert_eq!(
            call("enum_in", &[datum::cstring("ok"), datum::oid(20000)]).unwrap(),
            datum::oid(20007)
        );
        assert_eq!(
            call("enum_out", &[datum::oid(20004)]).unwrap(),
            datum::cstring("happy")
        );
        assert_eq!(
            code(call(
                "enum_in",
                &[datum::cstring("nope"), datum::oid(20000)]
            )),
            (
                "22P02",
                "invalid input value for enum mood: \"nope\"".to_string()
            )
        );
        assert_eq!(
            code(call("enum_out", &[datum::oid(1)])),
            ("22P03", "invalid internal value for enum: 1".to_string())
        );
        let sent = call("enum_send", &[datum::oid(20002)]).unwrap();
        let Value::Blob(bytes) = &sent else {
            panic!("enum_send gives bytea");
        };
        assert_eq!(
            call(
                "enum_recv",
                &[datum::bytea(bytes.to_vec()), datum::oid(20000)]
            )
            .unwrap(),
            datum::oid(20002)
        );
    }

    #[test]
    fn comparisons_follow_the_sort_orders() {
        let cmp = |a: Oid, b: Oid| call("enum_cmp", &[datum::oid(a), datum::oid(b)]).unwrap();
        // sad < ok < happy, where ok has an odd oid above that of happy.
        assert_eq!(cmp(20002, 20007), datum::int32(-1));
        assert_eq!(cmp(20007, 20004), datum::int32(-1));
        assert_eq!(cmp(20004, 20002), datum::int32(1));
        assert_eq!(cmp(20007, 20007), datum::int32(0));
        assert_eq!(
            call("enum_larger", &[datum::oid(20007), datum::oid(20004)]).unwrap(),
            datum::oid(20004)
        );
        assert_eq!(
            call("enum_smaller", &[datum::oid(20007), datum::oid(20004)]).unwrap(),
            datum::oid(20007)
        );
        assert_eq!(
            call("enum_lt", &[datum::oid(20004), datum::oid(20007)]).unwrap(),
            datum::bool(false)
        );
    }

    #[test]
    fn first_and_last_read_the_type_of_the_argument() {
        assert_eq!(
            call_with("enum_first", &[20000], &[Value::Null]).unwrap(),
            datum::oid(20002)
        );
        assert_eq!(
            call_with("enum_last", &[20000], &[Value::Null]).unwrap(),
            datum::oid(20004)
        );
        assert_eq!(
            code(call("enum_first", &[Value::Null])),
            ("0A000", "could not determine actual enum type".to_string())
        );
        let empty = EnumType {
            oid: 20010,
            name: "e0".to_string(),
            labels: Vec::new(),
        };
        let site = Site {
            arg_types: vec![20010],
            ..Site::DIRECT
        };
        let session = FixedSession::default().with_enum(empty);
        let result = oid_function_call(row_of("enum_last").oid, &site, &session, &[Value::Null]);
        assert_eq!(
            code(result),
            ("55000", "enum e0 contains no values".to_string())
        );
    }
}
