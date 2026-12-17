//! Ports of the SQL-callable functions of `src/backend/catalog/namespace.c`
//! that say whether the search path finds an object by its name alone.
//!
//! Not here: the other `pg_*_is_visible` functions, `pg_my_temp_schema` and
//! `pg_is_other_temp_schema`.

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![pg_type_is_visible, pg_function_is_visible];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `pg_type_is_visible(oid)`: NULL when no type has the oid
/// (`TypeIsVisibleExt` with `is_missing`).
fn pg_type_is_visible(call: &Call<'_>) -> Result<Value> {
    let oid = call.oid(0);
    let session = call.session();
    if session.type_row(oid)?.is_none() {
        return Ok(Value::Null);
    }
    Ok(datum::bool(session.type_is_visible(oid)?))
}

/// `pg_function_is_visible(oid)`: NULL when no function has the oid
/// (`FunctionIsVisibleExt` with `is_missing`).
fn pg_function_is_visible(call: &Call<'_>) -> Result<Value> {
    let oid = call.oid(0);
    let session = call.session();
    if session.get_func_name(oid)?.is_none() {
        return Ok(Value::Null);
    }
    Ok(datum::bool(session.function_is_visible(oid)?))
}
