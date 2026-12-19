//! The set-returning functions of `pg_proc` that tursopg runs, found by the
//! `prosrc` of their rows, as PostgreSQL finds the C function of a row.

/// The table function that runs a set-returning function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableFunction {
    /// The name of the table function.
    pub(crate) module: &'static str,
    /// The columns of the table function that hold the columns of the result,
    /// in the order of the result.
    pub(crate) columns: &'static [&'static str],
}

/// The table function of the set-returning function whose row of `pg_proc`
/// has this `prosrc`. None when tursopg does not have the function.
pub fn table_function(prosrc: &str) -> Option<TableFunction> {
    let (module, columns): (_, &'static [_]) = match prosrc {
        "pg_partition_ancestors" => ("pg_partition_ancestors", &["relid"]),
        _ => return None,
    };
    Some(TableFunction { module, columns })
}
