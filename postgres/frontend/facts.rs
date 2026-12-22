//! The constant answers of PostgreSQL where the dialects differ.

use turso_core::dialect::{
    CompoundOrderByTerms, DialectFacts, LimitOffsetEvaluation, NameFacts, QueryFacts, ValueFacts,
};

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
    queries: QueryFacts {
        compound_order_by_terms: CompoundOrderByTerms::FirstArmName,
        having_or_sort_aggregate_makes_query_grouped: true,
        limit_offset_evaluation: LimitOffsetEvaluation::ByDialect,
        rejects_scalar_subquery_with_several_rows: true,
    },
    values: ValueFacts {
        nan_is_a_value: true,
        evaluates_failing_constants_when_reached: false,
    },
};
