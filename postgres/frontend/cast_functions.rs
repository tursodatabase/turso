//! The functions that `pg_cast` names as the conversion of a cast
//! (`castfunc`), such as `numeric(integer)`, which the frontend does not
//! implement as a `ProcFunction` of its own. A call of one is resolved by its
//! row of `pg_proc` like any other function, and runs the conversion of the cast
//! (`casts::convert`).

use crate::casts::cast_functions;
use crate::functions::type_call_function;
use crate::proc_functions::{proc_function, register_function, Implementation};
use crate::procs::{is_resolved, PROCS};
use turso_core::OpenOptions;

/// Registers, under its `prosrc`, each resolved row of `pg_proc` that a row of
/// `pg_cast` names as its function and that the frontend does not implement as a
/// `ProcFunction`. The engine looks up the public name of a function when it
/// binds a call, so the name gets a function too, unless a row of that name has
/// it as its `prosrc`.
pub(crate) fn register_cast_functions(mut options: OpenOptions) -> OpenOptions {
    let mut public_names = Vec::new();
    for (oid, source, target) in cast_functions() {
        let Some(row) = PROCS
            .iter()
            .find(|row| row.oid == oid && is_resolved(row.name))
        else {
            continue;
        };
        let is_registered_by_its_source = PROCS
            .iter()
            .any(|other| other.name == row.name && other.source == row.name);
        if !is_registered_by_its_source && !public_names.contains(&row.name) {
            public_names.push(row.name);
            options =
                options.extension_function(type_call_function(row.name, row.volatility == "i"));
        }
        if proc_function(row.source).is_none() {
            options = register_function(options, row, Implementation::Cast { source, target });
        }
    }
    options
}
