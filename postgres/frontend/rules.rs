//! The rules of the PostgreSQL dialect that are fixed values.

use crate::namespaces::PUBLIC_NAMESPACE;
use turso_core::dialect::{
    BindingRules, DialectRules, DropColumnInTableForeignKey, ForeignKeyColumnCountCheck,
    ForeignKeyOrder, SchemaRules, ValueRules, WriteRules,
};

/// The rules of PostgreSQL that are fixed values. The doc of each field says
/// how SQLite and PostgreSQL differ.
pub(crate) const POSTGRES_RULES: DialectRules = DialectRules {
    binding: BindingRules {
        qualified_column_uses_nearest_table_only: true,
        table_function_arguments_read_only_earlier_tables: true,
        join_condition_reads_only_tables_since_comma: true,
        unknown_qualifier_is_missing_table: true,
        returning_uses_table_name: false,
        binds_names_at_create: true,
        cte_body_sees_queries_around_its_use: false,
        binding_stops_at_first_error: true,
        sort_term_allows_aggregate: true,
        update_from_set_computes_aggregates: false,
        having_makes_query_grouped: true,
        distinct_order_by_must_be_result_column: true,
        allows_qualified_columns_in_index_terms: true,
    },
    values: ValueRules {
        errors_on_zero_divisor: true,
        evaluates_failing_constants_when_reached: false,
        mod_of_integers_is_integer: true,
        sum_counts_infinite_inputs: true,
        nan_is_a_value: true,
        rejects_scalar_subquery_with_several_rows: true,
        compares_timestamp_with_timestamptz: true,
        text_input_types_refuse_other_kinds: true,
        virtual_columns_have_declared_types: true,
        json_contains_function: Some("jsonb_contains"),
    },
    writes: WriteRules {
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
        // `x REFERENCES p(u) ON UPDATE RESTRICT` when `p.u` changes. A queue of
        // trigger events for each statement would replace this.
        checks_restrict_before_actions: true,
        upsert_rejects_row_written_by_same_statement: true,
        constraint_errors_show_values: true,
        generates_integer_primary_keys: false,
        converts_values_before_not_null: true,
        // FIXME(pg-identifiers): PostgreSQL fires the triggers of an event in the
        // byte order of their names: `tgname` has the collation C, so `"B"` and
        // `"Z_"` run before `a`. The schema keeps a quoted name of tursopg in
        // lowercase, so `"B"` runs after `a`. A schema that keeps the case of a
        // quoted name, as PostgreSQL does, makes this order the same.
        fires_triggers_in_name_order: true,
        // See the feature test_assign of turso_pg_parser.
        #[cfg(feature = "test_assign")]
        trigger_assign_function: Some(turso_pg_parser::translator::TEST_ASSIGN_FUNCTION),
        // Only a test build has the marker function.
        #[cfg(not(feature = "test_assign"))]
        trigger_assign_function: None,
        // FIXME(pg-catalog): PostgreSQL fires the row triggers of one event in
        // the order of their names. The trigger that a foreign key has on its
        // parent table has the name RI_ConstraintTrigger_a_<oid>, with the OID of
        // the trigger. PostgreSQL compares the names as text, so the keys apply
        // in the order in which they were created only while the OIDs have the
        // same number of digits. Turso has no such triggers. It orders the keys
        // by the place of the child table in the schema rows, and then by the
        // place of the key in the table. A pg_trigger row for each foreign key
        // would replace this.
        foreign_key_order: ForeignKeyOrder::OldestFirst,
    },
    schema: SchemaRules {
        requires_custom_types: true,
        supports_namespaces: true,
        relation_names_unique_across_kinds: true,
        add_column_computes_default_for_existing_rows: true,
        // FIXME(registered-types): Core types the columns of the new table with the storage types of the engine. A column of a type that converts values is refused here. A copy of a smallint, integer, bigint or varchar(n) column is accepted, because its values stay what they are, but it is a plain column: it loses the range or length check, and a copied key is not described as its type. A CREATE TABLE AS that gives each column the registered type of its expression replaces this.
        ctas_declares_registered_types: true,
        core_checks_check_constraint_types: false,
        drop_column_in_table_foreign_key: DropColumnInTableForeignKey::DropConstraint,
        foreign_key_column_count_check: ForeignKeyColumnCountCheck::AfterTargetLookup,
        default_namespaces: &[(PUBLIC_NAMESPACE, "public")],
    },
};
