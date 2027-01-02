//! The window functions of `src/backend/utils/adt/windowfuncs.c`. The engine runs them.

use turso_core::function::{WindowFunc, WindowFuncResult};
use turso_pg_catalog::PgProc;

use super::lsyscache::{FLOAT8OID, INT4OID, INT8OID};

/// The engine's window function for `row` of pg_proc.
pub(crate) fn window_function(row: &PgProc) -> Option<WindowFunc> {
    let function = match row.prosrc {
        "window_row_number" => WindowFunc::RowNumber,
        "window_rank" => WindowFunc::Rank,
        "window_dense_rank" => WindowFunc::DenseRank,
        "window_percent_rank" => WindowFunc::PercentRank,
        "window_cume_dist" => WindowFunc::CumeDist,
        "window_ntile" => WindowFunc::Ntile,
        "window_lag" | "window_lag_with_offset" | "window_lag_with_offset_and_default" => {
            WindowFunc::Lag
        }
        "window_lead" | "window_lead_with_offset" | "window_lead_with_offset_and_default" => {
            WindowFunc::Lead
        }
        "window_first_value" => WindowFunc::FirstValue,
        "window_last_value" => WindowFunc::LastValue,
        "window_nth_value" => WindowFunc::NthValue,
        _ => return None,
    };
    assert!(
        fits(row, &function),
        "{} in pg_proc has other arguments or another result than the engine's {}",
        row.prosrc,
        function.as_str()
    );
    Some(function)
}

/// Does the engine's `function` take the arguments and return the type that `row` declares?
fn fits(row: &PgProc, function: &WindowFunc) -> bool {
    let result_fits = match function.result() {
        WindowFuncResult::Integer => matches!(row.prorettype, INT4OID | INT8OID),
        WindowFuncResult::Float => row.prorettype == FLOAT8OID,
        // `lag(anyelement) -> anyelement`: the value keeps its type.
        WindowFuncResult::FirstArgument => row.proargtypes.first() == Some(&row.prorettype),
    };
    result_fits && function.takes_arguments(row.proargtypes.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_pg_catalog::PG_PROC;

    fn window_rows() -> impl Iterator<Item = &'static PgProc> {
        PG_PROC.iter().filter(|row| row.prokind == 'w')
    }

    #[test]
    fn the_engine_has_every_window_function_of_pg_proc() {
        for row in window_rows() {
            // window_function also checks the arguments and the result.
            let function = window_function(row).unwrap_or_else(|| panic!("no {}", row.prosrc));
            assert_eq!(function.as_str(), row.proname);
        }
    }

    #[test]
    fn a_function_with_another_result_or_other_arguments_does_not_fit() {
        let row = |symbol| *window_rows().find(|row| row.prosrc == symbol).unwrap();
        assert!(fits(&row("window_rank"), &WindowFunc::Rank));
        assert!(!fits(&row("window_rank"), &WindowFunc::PercentRank));
        assert!(!fits(&row("window_cume_dist"), &WindowFunc::Rank));
        assert!(!fits(&row("window_nth_value"), &WindowFunc::FirstValue));
        let lag = row("window_lag");
        assert!(!fits(
            &PgProc {
                prorettype: INT8OID,
                ..lag
            },
            &WindowFunc::Lag
        ));
    }
}
