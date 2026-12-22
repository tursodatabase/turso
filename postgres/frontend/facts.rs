//! The constant answers of PostgreSQL where the dialects differ.

use turso_core::dialect::{DialectFacts, NameFacts};

pub(super) const POSTGRES_FACTS: DialectFacts = DialectFacts {
    names: NameFacts {
        qualified_column_uses_nearest_table_only: true,
        join_condition_reads_only_tables_since_comma: true,
        returning_uses_table_name: false,
        cte_body_sees_queries_around_its_use: false,
        // `oid` is not a rowid name either. User tables have no `oid` column since PostgreSQL
        // 12, so `SELECT oid FROM t` fails with 42703.
        row_id_names: &[],
        binding_stops_at_first_error: true,
    },
};
