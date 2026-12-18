//! Ports of `src/backend/foreign/foreign.c`.
//!
//! Not done: the functions that read the catalogs of foreign data
//! (`postgresql_fdw_validator`), which tursopg does not have.

use turso_core::Result;

use crate::functions::arrayfuncs::getarg_arraytype;
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_NULL_VALUE_NOT_ALLOWED};
use crate::functions::{ports, set_ports, Port, Rows, SetPort};

pub(super) const PORTS: &[Port] = ports![];

pub(super) const SET_PORTS: &[SetPort] = set_ports![pg_options_to_table];

/// `pg_options_to_table(text[])`: one row for each option of the array of
/// options, with the name of the option and its value.
fn pg_options_to_table(call: &Call<'_>) -> Result<Rows> {
    let rows = untransform_rel_options(call)?
        .into_iter()
        .map(|(defname, arg)| {
            vec![
                datum::text(defname),
                arg.map_or(turso_core::Value::Null, datum::text),
            ]
        })
        .collect::<Vec<_>>();
    Ok(Box::new(rows.into_iter().map(Ok)))
}

/// `untransformRelOptions` of `reloptions.c`: the name and the value of each
/// option `name=value` of argument 0. An option with no `=` has no value.
fn untransform_rel_options<'a>(call: &Call<'a>) -> Result<Vec<(&'a str, Option<&'a str>)>> {
    let array = getarg_arraytype(call, 0);
    // deconstruct_array_builtin with no array of nulls.
    if array.contains_nulls() {
        return Err(ereport(
            ERRCODE_NULL_VALUE_NOT_ALLOWED,
            "null array element not allowed in this context",
        ));
    }
    Ok(array
        .iter()
        .map(|element| {
            let s = element.text();
            match s.split_once('=') {
                Some((name, value)) => (name, Some(value)),
                None => (s, None),
            }
        })
        .collect())
}
