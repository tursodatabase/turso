//! The constant answers of PostgreSQL where the dialects differ.

use crate::namespace::PUBLIC_NAMESPACE;
use turso_core::dialect::{
    CompoundOrderByTerms, ConstraintIndexName, DialectFacts, ForeignKeyColumnCountCheck,
    ForeignKeyFacts, ForeignKeyOrder, FrameOffsetEvaluation, LimitOffsetEvaluation, NameFacts,
    QueryFacts, SchemaFacts, UnchangedChildKeyCheck, UpdateClause, ValueFacts,
    WindowArgumentEvaluation, WriteFacts,
};

pub(super) const POSTGRES_FACTS: DialectFacts = DialectFacts {
    names: NameFacts {
        qualified_column_uses_nearest_table_only: true,
        // transformFromClauseItem binds the condition of a JOIN after its two sides.
        binds_join_condition_at_join: true,
        returning_uses_table_name: false,
        // transformSelectStmt calls transformWithClause before all other clauses.
        binds_ctes_at_with_clause: true,
        plain_with_query_sees_itself_and_later_queries: false,
        // `rowid` and `oid` are ordinary names in PostgreSQL. User tables have no `oid` column
        // since PostgreSQL 12, so `SELECT oid FROM t` fails with 42703.
        row_id_names: &[turso_pg_parser::translator::ROW_ID_NAME],
        parenthesized_join_names_row_ids: false,
        binding_stops_at_first_error: true,
        checks_window_clause: true,
        trigger_body_looks_up_tables_as_statement: true,
    },
    queries: QueryFacts {
        compound_order_by_terms: CompoundOrderByTerms::FirstArmName,
        having_or_sort_aggregate_makes_query_grouped: true,
        limit_offset_evaluation: LimitOffsetEvaluation::ByDialect,
        // transformSelectStmt.
        binds_offset_before_limit: true,
        frame_offset_evaluation: FrameOffsetEvaluation::ByDialect,
        window_argument_evaluation: WindowArgumentEvaluation::WhenRead,
        rejects_scalar_subquery_with_several_rows: true,
    },
    values: ValueFacts {
        nan_is_a_value: true,
        evaluates_failing_constants_when_reached: false,
        and_or_stop_only_at_deciding_operand: true,
    },
    foreign_keys: ForeignKeyFacts {
        enforced_by_default: true,
        column_count_check: ForeignKeyColumnCountCheck::AfterTargetLookup,
        // FIXME(pg-catalog): PostgreSQL fires the row triggers of one event in
        // the order of their names. The trigger that a foreign key has on its
        // parent table has the name RI_ConstraintTrigger_a_<oid>, with the OID of
        // the trigger. PostgreSQL compares the names as text, so the keys apply
        // in the order in which they were created only while the OIDs have the
        // same number of digits. Turso has no such triggers. It orders the keys
        // by the place of the child table in the schema rows, and then by the
        // place of the key in the table. A pg_trigger row for each foreign key
        // would replace this.
        order: ForeignKeyOrder::OldestFirst,
        // FIXME(pg-triggers): PostgreSQL puts the triggers of the keys that
        // reference a deleted or updated row in a queue, and the triggers that an
        // action fires go to the end of that queue. So `ON DELETE RESTRICT` and
        // `ON UPDATE RESTRICT` see the actions of the older keys of the row, but
        // not the changes that those actions cascade to. Turso runs an action
        // together with all that it causes. RESTRICT at its turn would then pass
        // where PostgreSQL fails, so the check comes first. It fails where
        // PostgreSQL passes when the action of an older key changes the same
        // child row first: PostgreSQL 18.6 updates the child row of
        // `x REFERENCES p(u) ON UPDATE CASCADE` and a later
        // `x REFERENCES p(u) ON UPDATE RESTRICT` when `p.u` changes. The same
        // queue decides `ON DELETE NO ACTION`, and `ON DELETE SET DEFAULT`,
        // which checks again after it writes the default: PostgreSQL 18.7
        // checks such a key at its turn, before the actions of newer keys and
        // before the rows that older keys cascade to, so it fails when only a
        // later CASCADE deletes the child row. Turso counts the violations and
        // checks the count at the end of the statement, so it passes; the
        // differential fuzzer avoids this as `TursopgChecksNoActionAtStatementEnd`.
        // A queue of trigger events for each statement would replace this.
        checks_restrict_before_actions: true,
        table_removal_runs_actions: false,
        unchanged_child_key_check: UnchangedChildKeyCheck::RowsOfThisTransaction,
    },
    writes: WriteFacts {
        // PostgreSQL's transformUpdateStmt binds WHERE first, then RETURNING, then SET.
        update_clause_order: [
            UpdateClause::Where,
            UpdateClause::Returning,
            UpdateClause::Set,
        ],
        update_from_set_computes_aggregates: false,
        upsert_rejects_row_written_by_same_statement: true,
        upsert_target_matches_key_set: true,
        generates_integer_primary_keys: false,
        insert_counts_generated_columns: true,
        single_insert_row_reads_ctes_of_source: true,
        converts_values_before_not_null: true,
        constraint_errors_show_values: true,
        // FIXME(pg-identifiers): PostgreSQL fires the triggers of an event in the
        // byte order of their names: `tgname` has the collation C, so `"B"` and
        // `"Z_"` run before `a`. The schema keeps a quoted name of tursopg in
        // lowercase, so `"B"` runs after `a`. A schema that keeps the case of a
        // quoted name, as PostgreSQL does, makes this order the same.
        fires_triggers_in_name_order: true,
        computes_generated_columns_before_triggers: false,
    },
    schema: SchemaFacts {
        supports_namespaces: true,
        catalog_namespace_name: Some("pg_catalog"),
        default_namespaces: &[(PUBLIC_NAMESPACE, "public")],
        registers_engine_table_modules: false,
        binds_names_at_create: true,
        constraint_index_name: ConstraintIndexName::OfConstraint,
    },
};
