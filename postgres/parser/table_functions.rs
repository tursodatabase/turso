//! The set-returning functions of `pg_proc` that tursopg runs, found by the
//! `prosrc` of their rows, as PostgreSQL finds the C function of a row.

/// The table function that runs a set-returning function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableFunction {
    /// The name of the table function.
    pub module: &'static str,
    /// The columns of the table function that hold the columns of the result,
    /// in the order of the result.
    pub columns: &'static [&'static str],
}

/// The table function of the set-returning function whose row of `pg_proc`
/// has this `prosrc`. None when tursopg does not have the function.
pub fn table_function(prosrc: &str) -> Option<TableFunction> {
    let (module, columns): (_, &'static [_]) = match prosrc {
        "pg_partition_ancestors" => ("pg_partition_ancestors", &["relid"]),
        // The module name is not a name that a user can write as a relation,
        // so `FROM pg_get_sequence_data` without a call finds no relation.
        "pg_get_sequence_data" => (
            "__turso_internal_sequence_data",
            &["last_value", "is_called"],
        ),
        _ => return None,
    };
    Some(TableFunction { module, columns })
}
