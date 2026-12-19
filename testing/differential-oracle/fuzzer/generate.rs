//! SQL generation abstraction layer.
//!
//! Provides a trait-based interface to switch between different SQL generation
//! backends (sql_gen and sql_gen_prop) via a config flag.

use std::collections::BTreeMap;

use anyhow::Result;
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::TestRunner;
use sql_gen::{AvoidedGaps, Dialect, Full, KnownGap, Policy, SqlGen, StmtKind, WindowFramePolicy};

/// Output of SQL generation with metadata needed by the oracle.
#[derive(Debug, Clone)]
pub struct GeneratedStatement {
    pub sql: String,
    pub is_ddl: bool,
    pub mutates_data: bool,
    pub has_unordered_limit: bool,
    pub unordered_limit_reason: Option<String>,
    /// The generator added an outer-column dependency to a subquery, so the
    /// forced-rewrite and disabled-rewrite plans should return the same result.
    pub check_unnesting_invariant: bool,
    /// The table that the statement writes to, as it names it: the target
    /// of an INSERT, UPDATE or DELETE, or the table of a DROP TABLE. The
    /// foreign key coverage report counts these writes.
    pub written_table: Option<String>,
    /// Both engines must prepare the statement alike: an engine that
    /// refuses it alone is an oracle failure, and when both refuse it, the
    /// errors that the oracle knows must match. The generator writes such a
    /// statement so that no part of it fails in one engine only. Other
    /// statements are skipped when an engine refuses them.
    pub prepare_agreement: bool,
}

impl std::fmt::Display for GeneratedStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.sql)
    }
}

/// Which generation backend to use.
#[derive(Debug, Clone, Copy, Default, clap::ValueEnum)]
pub enum GeneratorKind {
    /// Type-state SQL generator (sql_gen crate)
    #[default]
    SqlGen,
    /// Proptest-based SQL generator (sql_gen_prop crate)
    SqlGenProp,
}

/// A named workload mix. Each profile stresses a different part of the engine
/// by changing statement weights and, when needed, SELECT generation. Profiles
/// are static, so a failing run reproduces from its seed and profile.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum WeightProfile {
    /// The general-purpose mix: mostly reads and writes, a little DDL.
    #[default]
    Balanced,
    /// Heavy schema churn: create/drop/alter tables and indexes.
    Ddl,
    /// Heavy trigger creation plus writes, so triggers fire often.
    Triggers,
    /// Heavy insert/update/delete to stress constraint and conflict paths.
    Writes,
    /// SELECT-heavy workload with every supported correlated subquery rewrite.
    CorrelatedSubqueries,
    /// SELECT-heavy workload with chained joins of every join type.
    Joins,
    OrderedAggregates,
    /// Foreign key workload: tables with foreign keys, DROP TABLE and
    /// re-creation of parents and children, parent and child writes,
    /// upserts, nested transactions and savepoints, and some triggers. It
    /// implies foreign key mode (see `requires_foreign_keys`).
    ForeignKeys,
    /// Views and triggers: views over one or two tables, INSTEAD OF
    /// triggers on them, INSERT, UPDATE and DELETE of views, triggers that
    /// fire themselves again, PRAGMA recursive_triggers, and REPLACE on
    /// tables with DELETE triggers.
    ViewsTriggers,
}

impl WeightProfile {
    /// Whether the profile runs only in foreign key mode. The foreign-keys
    /// profile does: without `PRAGMA foreign_keys=ON` its foreign keys would
    /// not be enforced, and the actions it is built to test would never run.
    pub fn requires_foreign_keys(self) -> bool {
        match self {
            WeightProfile::ForeignKeys => true,
            WeightProfile::Balanced
            | WeightProfile::Ddl
            | WeightProfile::Triggers
            | WeightProfile::Writes
            | WeightProfile::CorrelatedSubqueries
            | WeightProfile::Joins
            | WeightProfile::OrderedAggregates
            | WeightProfile::ViewsTriggers => false,
        }
    }

    /// Whether the profile creates views.
    pub(crate) fn creates_views(self) -> bool {
        self.stmt_weights().create_view > 0
    }

    /// The top-level statement weights for this profile. Transaction
    /// statements keep the sql_gen default weights, and not-yet-implemented
    /// statements stay at 0.
    fn stmt_weights(self) -> sql_gen::StmtWeights {
        let base = |select,
                    insert,
                    update,
                    delete,
                    create_table,
                    drop_table,
                    alter_table,
                    create_index,
                    drop_index,
                    pragma_foreign_key_list,
                    create_trigger,
                    drop_trigger| {
            sql_gen::StmtWeights {
                select,
                insert,
                update,
                delete,
                create_table,
                drop_table,
                alter_table,
                create_index,
                drop_index,
                pragma_foreign_key_list,
                create_trigger,
                drop_trigger,
                ..sql_gen::StmtWeights::default()
            }
        };
        match self {
            //                sel ins upd del  ct dt at  ci di pfk cg dg
            WeightProfile::Balanced => base(40, 20, 30, 10, 2, 1, 1, 2, 1, 1, 1, 1),
            WeightProfile::Ddl => base(15, 20, 10, 10, 20, 12, 20, 15, 10, 5, 5, 3),
            WeightProfile::Triggers => base(10, 25, 25, 20, 8, 3, 3, 5, 2, 2, 30, 10),
            WeightProfile::Writes => base(10, 35, 30, 20, 5, 2, 3, 5, 2, 1, 5, 3),
            WeightProfile::CorrelatedSubqueries => base(80, 8, 8, 4, 2, 1, 1, 1, 1, 1, 1, 1),
            // Keep this profile on reads, inserts, and schema creation. Unrelated
            // UPDATE or DELETE failures must not stop a fixed JOIN campaign.
            // Use fewer inserts because each row can multiply a chained join.
            WeightProfile::OrderedAggregates => base(80, 15, 0, 0, 2, 0, 0, 2, 0, 0, 0, 0),
            WeightProfile::Joins => base(80, 4, 0, 0, 3, 0, 0, 2, 0, 0, 0, 0),
            // Parents are dropped and created again often, and transactions
            // and savepoints are frequent, so that a failed DROP TABLE or a
            // deferred violation inside a transaction is common.
            WeightProfile::ForeignKeys => sql_gen::StmtWeights {
                begin: 6,
                commit: 3,
                rollback: 3,
                savepoint: 5,
                release: 3,
                ..base(8, 30, 20, 16, 12, 7, 1, 3, 1, 2, 3, 1)
            },
            // Writes fire the triggers. Views and triggers are created and
            // dropped often, so that most writes find some of them.
            WeightProfile::ViewsTriggers => sql_gen::StmtWeights {
                create_view: 5,
                drop_view: 1,
                pragma_recursive_triggers: 4,
                change_counters: 4,
                ..base(12, 30, 20, 16, 5, 1, 0, 2, 1, 0, 24, 3)
            },
        }
    }

    fn configure_policy(self, policy: &mut Policy) {
        policy.select_config.join_config.join_probability = 0.25;

        if self == WeightProfile::CorrelatedSubqueries {
            let config = &mut policy.select_config;
            config.subquery_correlation_probability = 1.0;
            config.subquery_aggregate_probability = 1.0;
            config.subquery_group_by_probability = 0.0;
            config.subquery_order_by_probability = 0.0;
            config.subquery_distinct_probability = 0.0;
            config.cte_probability = 0.0;
            config.compound_probability = 0.0;
            config.expression_count_range = 1..=2;

            policy.max_expr_depth = 2;
            policy.max_subquery_depth = 1;
            policy.max_case_branches = 1;
            policy.max_in_list_size = 3;
            policy.max_order_by_items = 2;
            policy.max_group_by_items = 2;
            policy.expr_weights.case_expr = 0;
            policy.expr_weights.subquery = 20;
            policy.expr_weights.in_subquery = 20;
            policy.expr_weights.exists = 20;
            policy.expr_config.in_subquery_negation_probability = 0.0;
            policy.expr_config.exists_negation_probability = 0.5;
            policy.literal_config.string_max_len = 20;
            policy.literal_config.blob_max_size = 16;
        }

        if self == WeightProfile::OrderedAggregates {
            policy.expr_config.aggregate_order_by_probability = 1.0;
            policy.expr_config.aggregate_distinct_probability = 0.4;
            policy.select_config.group_by_probability = 0.8;
            policy.select_config.subquery_aggregate_probability = 1.0;
            policy.select_config.cte_probability = 0.0;
            policy.select_config.compound_probability = 0.0;
            policy.max_expr_depth = 2;
            policy.max_subquery_depth = 1;
        }

        if self == WeightProfile::Joins {
            // Multi-table joins multiply their input rows. Keep each insert
            // small so one large result does not stop the join campaign.
            policy.insert_config.max_rows = 1;
            policy.max_tables = 4;
            let config = &mut policy.select_config;
            config.join_config.join_probability = 1.0;
            config.join_config.max_joins = 3;
            config.join_config.join_type_weights.inner = 25;
            config.join_config.join_type_weights.left = 25;
            config.join_config.join_type_weights.right = 25;
            config.join_config.join_type_weights.full = 25;
            config.join_config.join_type_weights.cross = 5;
            config.join_config.join_type_weights.comma = 10;
            config.join_config.natural_join_probability = 0.2;
            config.join_config.join_constraint_probability = 0.85;
            config.join_config.using_probability = 0.35;
            config.join_config.equi_join_probability = 0.5;
            config.join_config.self_join_probability = 0.25;
            config.join_config.parenthesized_group_probability = 0.3;
        }

        if self == WeightProfile::ViewsTriggers {
            let views = &mut policy.view_config;
            views.write_probability = 0.45;
            let triggers = &mut policy.trigger_config;
            // Most triggers are on views, or fire themselves again.
            triggers.timing_weights.before = 10;
            triggers.timing_weights.after = 15;
            triggers.timing_weights.instead_of = 75;
            triggers.recursive_probability = 0.4;
            triggers.unbounded_recursion_probability = 0.05;
            triggers.drop_existing_probability = 0.7;
            triggers.when_probability = 0.4;
            // INSERT OR REPLACE deletes the rows that a new row conflicts
            // with, which fires DELETE triggers when PRAGMA
            // recursive_triggers is ON. Key values come from a small range,
            // so that keys collide and conditions find existing rows.
            policy.insert_config.or_replace_probability = 0.15;
            policy.insert_config.max_rows = 3;
            let keys = &mut policy.foreign_key_config;
            keys.key_value_probability = 0.6;
            keys.max_key_value = 8;
            keys.key_where_probability = 0.5;
            // The statements test what triggers do to rows. Keep queries and
            // expressions small, so that a run reaches many triggers before
            // an unrelated expression difference stops it.
            policy.max_expr_depth = 3;
            policy.max_subquery_depth = 1;
            policy.expr_weights.window_function = 0;
        }

        if self == WeightProfile::ForeignKeys {
            // Parent keys change often so that ON UPDATE actions run.
            policy.update_config.primary_key_update_probability = 0.4;
            policy.insert_config.max_rows = 3;
            // INSERT OR REPLACE deletes the rows that a new row conflicts
            // with, which runs their ON DELETE actions; INSERT OR IGNORE
            // skips the new row instead. Rows are applied in VALUES order, so
            // both results are deterministic. The PostgreSQL dialect has no
            // OR clause and turns both off.
            policy.insert_config.or_replace_probability = 0.1;
            policy.insert_config.or_ignore_probability = 0.1;
            // This profile tests what foreign keys do to rows. Keep queries
            // and expressions small, so that a run does many foreign key
            // writes before an unrelated expression difference stops it.
            policy.max_expr_depth = 2;
            policy.max_subquery_depth = 1;
            policy.expr_weights.subquery = 0;
            policy.expr_weights.in_subquery = 0;
            policy.expr_weights.exists = 0;
            policy.expr_weights.window_function = 0;
            let select = &mut policy.select_config;
            select.group_by_probability = 0.0;
            select.distinct_probability = 0.0;
            select.join_config.join_probability = 0.0;
            if policy.dialect == Dialect::Postgres {
                keep_to_what_tursopg_handles(policy);
            }
        }
    }
}

/// Narrow the foreign-keys profile in PostgreSQL mode to what tursopg
/// handles like PostgreSQL: writes, upserts, transactions, savepoints and
/// DDL, with only literals and column references as operands and simple
/// SELECTs. tursopg still differs from PostgreSQL in many functions,
/// casts, arithmetic and compound SELECTs, and each of these would stop a
/// run after only a few foreign key writes.
fn keep_to_what_tursopg_handles(policy: &mut Policy) {
    // A condition is a predicate over column references and literals.
    policy.max_expr_depth = 1;
    policy.max_subquery_depth = 0;
    let weights = &mut policy.expr_weights;
    weights.unary_op = 0;
    weights.function_call = 0;
    weights.case_expr = 0;
    weights.cast = 0;
    let categories = &mut policy.expr_config.binop_category_weights;
    categories.arithmetic = 0;
    categories.bitwise = 0;
    let binops = &mut policy.binop_weights;
    binops.add = 0;
    binops.sub = 0;
    binops.mul = 0;
    binops.div = 0;
    binops.modulo = 0;
    let select = &mut policy.select_config;
    select.expression_list_weight = 0;
    select.order_by_expr_weight = 0;
    select.compound_probability = 0.0;
    select.having_probability = 0.0;
    select.subquery_where_probability = 0.0;
}

/// Trait abstracting SQL generation backends.
pub trait SqlGenerator {
    /// Generate the next SQL statement given the current schema.
    fn generate(&mut self, schema: &sql_gen::Schema) -> Result<GeneratedStatement>;

    /// Tell the backend whether the connection has a transaction open, so that
    /// it generates only transaction statements that are valid in that state.
    fn set_transaction_open(&mut self, _open: bool) {}

    /// Take accumulated coverage data, if the backend supports it.
    fn take_coverage(&mut self) -> Option<sql_gen::Coverage> {
        None
    }

    /// For each known gap that the backend avoids, how often avoiding it
    /// changed a choice so far.
    fn avoided_gap_counts(&self) -> BTreeMap<KnownGap, usize> {
        BTreeMap::new()
    }
}

/// sql_gen (type-state) backend.
pub struct SqlGenBackend {
    ctx: sql_gen::Context,
    policy: Policy,
    /// The engines enforce foreign keys, so DROP TABLE changes data too.
    foreign_keys: bool,
}

/// How [`SqlGenBackend`] generates statements.
#[derive(Debug, Clone)]
pub(crate) struct SqlGenOptions {
    /// Probability that each expression-list SELECT column is a window
    /// function.
    pub(crate) window_function_probability: f64,
    /// Named statement-weight mix.
    pub(crate) profile: WeightProfile,
    /// Leave out DROP TABLE and ALTER TABLE, which materialized views do not
    /// follow.
    pub(crate) ivm: bool,
    /// Generate foreign keys, upserts and values that hit parent keys.
    pub(crate) foreign_keys: bool,
    /// The SQL dialect to generate.
    pub(crate) dialect: Dialect,
    /// The known gaps that generation steers around.
    pub(crate) avoided_gaps: AvoidedGaps,
    /// Turso runs in MVCC mode, where some known gaps show.
    pub(crate) mvcc: bool,
}

impl Default for SqlGenOptions {
    fn default() -> Self {
        Self {
            window_function_probability: 0.0,
            profile: WeightProfile::default(),
            ivm: false,
            foreign_keys: false,
            dialect: Dialect::Sqlite,
            avoided_gaps: AvoidedGaps::all(),
            mvcc: false,
        }
    }
}

fn disable_alter_actions_that_revalidate_schema(policy: &mut Policy) {
    policy.alter_table_config.action_weights.rename_table = 0;
    policy.alter_table_config.action_weights.drop_column = 0;
    policy.alter_table_config.action_weights.rename_column = 0;
}

fn disable_prop_alter_actions_that_revalidate_schema(profile: &mut sql_gen_prop::StatementProfile) {
    profile.alter_table.extra.rename_to = 0;
    profile.alter_table.extra.drop_column = 0;
    profile.alter_table.extra.rename_column = 0;
}

/// True when two tables share a name in different database scopes, e.g. a TEMP
/// table shadowing a permanent table of the same name. SQLite resolves the
/// shared name to the temp table, so re-validating an index or trigger that
/// belongs to the permanent table can fail against the temp table's columns.
fn schema_has_a_shadowed_table_name(schema: &sql_gen::Schema) -> bool {
    schema.tables.iter().any(|table| {
        schema
            .tables
            .iter()
            .any(|other| other.name == table.name && other.database != table.database)
    })
}

impl SqlGenBackend {
    /// Record the declared type name of `column` of the table with
    /// qualified name `table`, which limits the values generated for it.
    pub(crate) fn set_column_type_name(&mut self, table: &str, column: &str, type_name: &str) {
        self.ctx.set_column_type_name(table, column, type_name);
    }

    pub fn new(seed: u64) -> Self {
        Self::new_with_window_weight(seed, 0.0, WeightProfile::default())
    }

    /// Construct with a non-zero probability that each expression-list
    /// result column is a window function (used by the window-function-
    /// focused fuzzing path) and a chosen statement-weight profile.
    fn new_with_window_weight(
        seed: u64,
        window_function_probability: f64,
        profile: WeightProfile,
    ) -> Self {
        Self::new_with_options(
            seed,
            SqlGenOptions {
                window_function_probability,
                profile,
                ..SqlGenOptions::default()
            },
        )
    }

    pub(crate) fn new_with_options(seed: u64, options: SqlGenOptions) -> Self {
        let SqlGenOptions {
            window_function_probability,
            profile,
            ivm,
            foreign_keys,
            dialect,
            avoided_gaps,
            mvcc,
        } = options;
        let ctx = sql_gen::Context::new_with_seed(seed);
        let mut stmt_weights = profile.stmt_weights();
        if ivm {
            // Schema changes under a table with dependent materialized views
            // diverge from SQLite by design: Turso rejects ALTER TABLE
            // outright, and DROP TABLE would orphan the view. Disable both so
            // IVM runs exercise maintenance, not that asymmetry.
            stmt_weights.drop_table = 0;
            stmt_weights.alter_table = 0;
        }
        tracing::info!("Statement weight profile {profile:?}: {stmt_weights:?}");
        let mut policy = Policy::default()
            .with_dialect(dialect)
            .with_stmt_weights(stmt_weights)
            .with_function_config(
                sql_gen::FunctionConfig::deterministic()
                    .disable(&["LIKELY", "UNLIKELY"])
                    .without_order_dependent_aggregates(),
            );
        policy.select_config.require_order_by_with_limit = true;
        if foreign_keys {
            policy = policy.with_foreign_keys();
        }
        policy.avoided_gaps = avoided_gaps;
        policy.mvcc = mvcc;
        policy.select_config.window_function_probability = window_function_probability;
        if window_function_probability > 0.0 {
            policy.select_config.window_frame_policy = WindowFramePolicy::Exclude;
        }
        // Disable expression values for inserts, enable conflict clauses for updates
        policy.insert_config.expression_value_probability = 0.0;
        policy.insert_config.or_replace_probability = 0.0;
        policy.insert_config.or_ignore_probability = 0.0;
        policy.update_config.expression_value_probability = 0.0;
        policy.update_config.or_replace_probability = 0.1;
        // If several rows try to set the same UNIQUE value, OR IGNORE keeps
        // whichever row is visited first. SQLite and Turso may visit the rows
        // in a different order. Both results are allowed, but the final tables
        // do not match.
        policy.update_config.or_ignore_probability = 0.0;
        // Generate UPDATE ... FROM often in SQLite. In PostgreSQL, when
        // several source rows match a target row, PostgreSQL updates the row
        // from any one of them, and it has no NOT INDEXED to fix which one
        // (see below), so the engines may differ without a bug.
        policy.update_config.from_probability = match dialect {
            Dialect::Sqlite => 0.4,
            Dialect::Postgres => 0.0,
        };
        policy.update_config.returning_probability = 0.2;
        // An UPDATE ... FROM whose source matches a target row several times
        // uses one of them, chosen by scan order. For a single source table the
        // generator forces NOT INDEXED so both engines do a rowid-order table
        // scan and agree. That does not extend to joins: Turso builds an
        // ephemeral index to evaluate a JOIN while SQLite scans, so the match
        // order still differs and NOT INDEXED (which only pins base-table
        // access) cannot align them. Keep UPDATE FROM to a single real table:
        // no joins, no self-joins, and no subquery sources.
        policy.update_config.self_join_probability = 0.0;
        policy.update_config.join_in_from_probability = 0.0;
        policy.update_config.subquery_from_probability = 0.0;
        policy.update_config.target_alias_probability = 0.2;
        policy.update_config.from_set_reference_probability = 0.5;
        // The profile comes last, so that it can change any setting above.
        profile.configure_policy(&mut policy);
        Self {
            ctx,
            policy,
            foreign_keys,
        }
    }
}

impl SqlGenerator for SqlGenBackend {
    fn set_transaction_open(&mut self, open: bool) {
        self.ctx.transaction_mut().set_open(open);
    }

    fn generate(&mut self, schema: &sql_gen::Schema) -> Result<GeneratedStatement> {
        let mut policy = self.policy.clone();
        // The reasons below are SQLite's; PostgreSQL resolves a table name
        // through its schema, and the PostgreSQL dialect has no triggers.
        let revalidates = self.policy.dialect == Dialect::Sqlite
            && (!schema.triggers.is_empty() || schema_has_a_shadowed_table_name(schema));
        if revalidates {
            // SQLite re-resolves every stored index and trigger during a table
            // rename, column rename, or column drop. Turso does not, so it may
            // accept an ALTER that SQLite rejects. Two situations hit this:
            //   - A trigger body refers to a table that was dropped earlier.
            //     The fuzzer records the table a trigger belongs to, but not
            //     every table and column its body uses, so it cannot tell
            //     whether a DROP left a trigger broken.
            //   - A TEMP table shadows a permanent table of the same name.
            //     SQLite re-resolves an index or trigger on the permanent table
            //     against the temp table, which lacks the column.
            // Do not generate these ALTER actions in either case. Separate
            // tests still cover them with schemas that are known to be valid.
            disable_alter_actions_that_revalidate_schema(&mut policy);
        }
        let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
        let stmt = generator
            .statement(&mut self.ctx)
            .map_err(|e| anyhow::anyhow!("Failed to generate statement: {e}"))?;
        let sql = stmt.to_string();
        let stmt_kind = StmtKind::from(&stmt);
        // ROLLBACK and ROLLBACK TO undo changes to data and to the schema, so
        // the tables are compared and the schema is read again after them.
        let undoes_changes = stmt_kind == StmtKind::Rollback;
        let is_ddl = stmt_kind.is_ddl() || undoes_changes;
        // With foreign keys on, DROP TABLE first deletes the rows of the
        // table, which runs the ON DELETE actions of the foreign keys that
        // reference it.
        let mutates_data = undoes_changes
            || matches!(
                stmt_kind,
                StmtKind::Insert | StmtKind::Update | StmtKind::Delete
            )
            || (self.foreign_keys && stmt_kind == StmtKind::DropTable);
        let has_unordered_limit =
            stmt.has_unordered_limit() || stmt.non_unique_order_by_reason(schema).is_some();
        let unordered_limit_reason = stmt
            .unordered_limit_reason()
            .or_else(|| stmt.non_unique_order_by_reason(schema))
            .map(str::to_string);
        let check_unnesting_invariant = self.ctx.take_generated_correlated_subquery();
        Ok(GeneratedStatement {
            sql,
            is_ddl,
            mutates_data,
            has_unordered_limit,
            unordered_limit_reason,
            check_unnesting_invariant,
            written_table: stmt.written_table().map(str::to_string),
            prepare_agreement: self.ctx.take_prepare_agreement(),
        })
    }

    fn take_coverage(&mut self) -> Option<sql_gen::Coverage> {
        Some(self.ctx.take_coverage())
    }

    fn avoided_gap_counts(&self) -> BTreeMap<KnownGap, usize> {
        self.policy
            .avoided_gaps
            .iter()
            .filter(|gap| self.policy.avoids(*gap))
            .map(|gap| (gap, self.ctx.avoided_gap_count(gap)))
            .collect()
    }
}

/// sql_gen_prop (proptest) backend.
pub struct PropTestBackend {
    test_runner: TestRunner,
    profile: sql_gen_prop::StatementProfile,
    recursive_cte_focus: bool,
}

impl PropTestBackend {
    pub fn new(seed_bytes: [u8; 32], recursive_cte_focus: bool) -> Self {
        Self::new_with_options(seed_bytes, recursive_cte_focus, false)
    }

    pub(crate) fn new_with_options(
        seed_bytes: [u8; 32],
        recursive_cte_focus: bool,
        ivm: bool,
    ) -> Self {
        let test_runner = TestRunner::new_with_rng(
            proptest::test_runner::Config::default(),
            proptest::test_runner::TestRng::from_seed(
                proptest::test_runner::RngAlgorithm::ChaCha,
                &seed_bytes,
            ),
        );
        let mut profile = sql_gen_prop::StatementProfile::default();
        profile
            .generation
            .expression
            .base
            .order_by_allow_integer_positions = false;
        profile
            .generation
            .expression
            .base
            .function_profile
            .allow_order_dependent_aggregates = false;
        if recursive_cte_focus {
            profile = profile.read_only();
            profile.generation.expression = profile.generation.expression.clone().simple();
            profile.select.extra.allow_aggregates = false;
            let cte = &mut profile.select.extra.cte_profile;
            cte.cte_weight = 100;
            cte.no_cte_weight = 0;
            cte.cte_count_range = 1..=3;
            cte.recursive_weight = 100;
            cte.non_recursive_weight = 0;
        }
        if ivm {
            // See SqlGenBackend::new_with_options: DROP/ALTER TABLE on base tables of
            // materialized views diverge from SQLite by design.
            profile.drop_table_weight = 0;
            profile.alter_table = sql_gen_prop::WeightedProfile::new(0);
        }
        Self {
            test_runner,
            profile,
            recursive_cte_focus,
        }
    }
}

impl SqlGenerator for PropTestBackend {
    fn generate(&mut self, schema: &sql_gen::Schema) -> Result<GeneratedStatement> {
        let prop_schema = to_prop_schema(schema);
        let mut profile = if self.recursive_cte_focus && prop_schema.tables.is_empty() {
            sql_gen_prop::StatementProfile::default()
        } else {
            self.profile.clone()
        };
        if !schema.triggers.is_empty() || schema_has_a_shadowed_table_name(schema) {
            disable_prop_alter_actions_that_revalidate_schema(&mut profile);
        }
        let strategy = sql_gen_prop::strategies::statement_for_schema(&prop_schema, &profile);
        let value_tree = strategy
            .new_tree(&mut self.test_runner)
            .map_err(|e| anyhow::anyhow!("Failed to generate statement: {e}"))?;
        let mut stmt = value_tree.current();
        // SQLite 3.50.2, currently bundled by rusqlite in this workspace,
        // has an ORDER BY elision regression for recursive CTEs that was
        // fixed in later SQLite versions. Avoid an outer LIMIT/OFFSET on any
        // statement with a recursive CTE - the default profile generates them
        // too - so that this oracle bug cannot change the compared row set.
        // Recursive LIMIT/OFFSET and priority ordering remain fully generated
        // inside the CTE.
        if let sql_gen_prop::SqlStatement::Select(select) = &mut stmt {
            if select.has_recursive_cte() {
                select.limit = None;
                select.offset = None;
            }
        }
        let sql = stmt.to_string();
        let stmt_kind = sql_gen_prop::StatementKind::from(&stmt);
        let is_ddl = stmt_kind.is_ddl();
        let mutates_data = matches!(
            stmt_kind,
            sql_gen_prop::StatementKind::Insert
                | sql_gen_prop::StatementKind::Update
                | sql_gen_prop::StatementKind::Delete
        );
        let has_unordered_limit = stmt.has_unordered_limit();
        Ok(GeneratedStatement {
            sql,
            is_ddl,
            mutates_data,
            has_unordered_limit,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
            prepare_agreement: false,
        })
    }
}

/// Convert a `sql_gen::Schema` to a `sql_gen_prop::Schema`.
fn to_prop_schema(schema: &sql_gen::Schema) -> sql_gen_prop::Schema {
    let mut builder = sql_gen_prop::SchemaBuilder::new();
    for db in &schema.attached_databases {
        builder = builder.add_database(db.clone());
    }
    for table in &schema.tables {
        let columns: Vec<sql_gen_prop::ColumnDef> = table
            .columns
            .iter()
            .map(|c| {
                let dt = match c.data_type {
                    sql_gen::DataType::Integer => sql_gen_prop::DataType::Integer,
                    sql_gen::DataType::Real => sql_gen_prop::DataType::Real,
                    sql_gen::DataType::Text => sql_gen_prop::DataType::Text,
                    sql_gen::DataType::Blob => sql_gen_prop::DataType::Blob,
                    sql_gen::DataType::Null => sql_gen_prop::DataType::Null,
                    // SQLite introspection never reports Boolean; PostgreSQL mode
                    // does not use the prop generator.
                    sql_gen::DataType::Boolean => sql_gen_prop::DataType::Integer,
                    sql_gen::DataType::Numeric => sql_gen_prop::DataType::Real,
                    sql_gen::DataType::Any => sql_gen_prop::DataType::Blob,
                    // Array types have no prop equivalent — map to Blob
                    sql_gen::DataType::IntegerArray
                    | sql_gen::DataType::RealArray
                    | sql_gen::DataType::TextArray => sql_gen_prop::DataType::Blob,
                };
                let mut col = sql_gen_prop::ColumnDef::new(c.name.clone(), dt);
                if !c.nullable {
                    col = col.not_null();
                }
                if c.primary_key {
                    col = col.primary_key();
                }
                if c.unique {
                    col = col.unique();
                }
                if let Some(ref default) = c.default {
                    col = col.default_value(default.clone());
                }
                col
            })
            .collect();
        let prop_table = if table.strict {
            sql_gen_prop::Table::new_strict(table.name.clone(), columns)
        } else {
            sql_gen_prop::Table::new(table.name.clone(), columns)
        };
        let prop_table = match &table.database {
            Some(db) => prop_table.in_database(db.clone()),
            None => prop_table,
        };
        builder = builder.add_table(prop_table);
    }
    for index in &schema.indexes {
        let mut idx = sql_gen_prop::Index::new(
            index.name.clone(),
            index.table_name.clone(),
            index.columns.clone(),
        );
        if index.unique {
            idx = idx.unique();
        }
        if let Some(db) = &index.database {
            idx = idx.in_database(db.clone());
        }
        builder = builder.add_index(idx);
    }
    for trigger in &schema.triggers {
        let mut prop_trigger =
            sql_gen_prop::Trigger::new(trigger.name.clone(), trigger.table_name.clone());
        if let Some(db) = &trigger.database {
            prop_trigger = prop_trigger.in_database(db.clone());
        }
        builder = builder.add_trigger(prop_trigger);
    }
    // The prop generator uses only the names of views.
    for view in &schema.views {
        builder = builder.add_view(sql_gen_prop::View::new(view.qualified_name(), ""));
    }
    builder.build()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_json_aggregates_accept_blob_columns() {
        use crate::shrink::{EnginePair, query_results_differ};
        use sql_gen::{ColumnDef, DataType, Schema, Table};

        let pair = EnginePair::build_strict(
            "CREATE TABLE t(x BLOB);\nINSERT INTO t VALUES (x'00'), (x'FF'), (NULL);",
        )
        .unwrap();
        let schema = Schema {
            tables: vec![Table::new("t", vec![ColumnDef::new("x", DataType::Blob)])],
            ..Default::default()
        };
        for seed in 0..100 {
            let mut generator =
                SqlGenBackend::new_with_window_weight(seed, 0.0, WeightProfile::OrderedAggregates);
            generator.policy.stmt_weights = sql_gen::StmtWeights::select_only();
            generator
                .policy
                .function_config
                .aggregate_function_weights
                .retain(|(function, _)| function.name == "JSON_GROUP_ARRAY");
            generator.policy.expr_config.aggregate_filter_probability = 0.0;
            generator.policy.select_config.group_by_probability = 1.0;
            generator.policy.select_config.where_probability = 0.0;
            generator.policy.select_config.having_probability = 0.0;
            generator.policy.select_config.join_config.join_probability = 0.0;
            let statement = generator.generate(&schema).unwrap();
            let (turso, sqlite) = pair.run_both(&statement.sql);
            assert!(
                !turso.is_error() && !sqlite.is_error(),
                "seed {seed}: {}: {turso:?} / {sqlite:?}",
                statement.sql
            );
            assert!(!query_results_differ(&turso, &sqlite), "{}", statement.sql);
        }
    }

    #[test]
    fn ordered_aggregates_match_sqlite_and_ignore_input_scan_order() {
        use crate::oracle::QueryResult;
        use crate::shrink::{EnginePair, query_results_differ};
        use sql_gen::{ColumnDef, DataType, Schema, Table};

        let rows = [
            "(1, 1, 'a')",
            "(1, 1.5, 'a')",
            "(1, NULL, 'A')",
            "(2, -2, 'b')",
            "(2, 3, '')",
            "(2, 3, '')",
        ];
        let state = format!(
            "CREATE TABLE t(g, v, s);\nINSERT INTO t VALUES {};",
            rows.join(",")
        );
        let forward = EnginePair::build_strict(&state).unwrap();
        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![
                    ColumnDef::new("g", DataType::Integer),
                    ColumnDef::new("v", DataType::Real),
                    ColumnDef::new("s", DataType::Text),
                ],
            )],
            ..Default::default()
        };
        let mut outcomes = Vec::new();
        for seed in 0..200 {
            let mut generator =
                SqlGenBackend::new_with_window_weight(seed, 0.0, WeightProfile::OrderedAggregates);
            generator.policy.stmt_weights = sql_gen::StmtWeights::select_only();
            generator.policy.select_config.group_by_probability = 1.0;
            generator.policy.select_config.limit_probability = 0.0;
            generator.policy.select_config.join_config.join_probability = 0.0;
            let statement = generator.generate(&schema).unwrap();
            if statement.is_ddl || statement.mutates_data || statement.has_unordered_limit {
                continue;
            }
            let (turso, sqlite) = forward.run_both(&statement.sql);
            if matches!(
                (&turso, &sqlite),
                (QueryResult::Error(_), QueryResult::Error(_))
            ) {
                continue;
            }
            assert!(
                !turso.is_error() && !sqlite.is_error(),
                "seed {seed}: {}: {turso:?} / {sqlite:?}",
                statement.sql
            );
            assert!(
                !query_results_differ(&turso, &sqlite),
                "seed {seed}: {}",
                statement.sql
            );
            outcomes.push((seed, statement.sql, turso, sqlite));
        }
        assert!(
            outcomes.len() > 100,
            "only {} successful comparisons",
            outcomes.len()
        );
        let (turso, sqlite) = forward.run_both("DELETE FROM t");
        assert!(!turso.is_error() && !sqlite.is_error());
        let insert = format!(
            "INSERT INTO t VALUES {}",
            rows.into_iter().rev().collect::<Vec<_>>().join(",")
        );
        let (turso, sqlite) = forward.run_both(&insert);
        assert!(!turso.is_error() && !sqlite.is_error());
        for (seed, sql, turso, sqlite) in outcomes {
            let (reversed_turso, reversed_sqlite) = forward.run_both(&sql);
            assert!(
                !query_results_differ(&turso, &reversed_turso),
                "seed {seed}: {sql}"
            );
            assert!(
                !query_results_differ(&sqlite, &reversed_sqlite),
                "seed {seed}: {sql}"
            );
        }
    }

    #[test]
    fn updates_that_can_choose_different_rows_are_disabled() {
        let sql_gen = SqlGenBackend::new(1);
        assert_eq!(sql_gen.policy.update_config.or_ignore_probability, 0.0);
        assert_eq!(sql_gen.policy.update_config.self_join_probability, 0.0);
    }

    /// The INSERT conflict clauses (`OR REPLACE`, `OR IGNORE`) that
    /// `options` generates on a one-table schema, each once.
    fn insert_conflict_clauses(options: SqlGenOptions) -> std::collections::BTreeSet<String> {
        use sql_gen::{ColumnDef, DataType, Schema, Table};
        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![ColumnDef::new("id", DataType::Integer).primary_key()],
            )],
            ..Default::default()
        };
        let mut generator = SqlGenBackend::new_with_options(1, options);
        let weights = &mut generator.policy.stmt_weights;
        *weights = sql_gen::StmtWeights::select_only();
        weights.select = 0;
        weights.insert = 1;
        (0..500)
            .filter_map(|_| {
                let sql = generator.generate(&schema).unwrap().sql;
                ["OR REPLACE", "OR IGNORE"]
                    .into_iter()
                    .find(|clause| sql.starts_with(&format!("INSERT {clause}")))
                    .map(str::to_string)
            })
            .collect()
    }

    #[test]
    fn only_the_sqlite_foreign_keys_profile_inserts_or_replace_and_or_ignore() {
        let foreign_keys = |dialect| SqlGenOptions {
            profile: WeightProfile::ForeignKeys,
            foreign_keys: true,
            dialect,
            ..SqlGenOptions::default()
        };
        assert_eq!(
            insert_conflict_clauses(foreign_keys(Dialect::Sqlite)),
            ["OR IGNORE", "OR REPLACE"].map(str::to_string).into()
        );
        assert!(insert_conflict_clauses(foreign_keys(Dialect::Postgres)).is_empty());
        for profile in [WeightProfile::Writes, WeightProfile::Balanced] {
            let options = SqlGenOptions {
                profile,
                ..SqlGenOptions::default()
            };
            assert!(insert_conflict_clauses(options).is_empty(), "{profile:?}");
        }
    }

    #[test]
    fn drop_table_changes_data_only_with_foreign_keys_on() {
        use sql_gen::{ColumnDef, DataType, Schema, Table};
        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![ColumnDef::new("id", DataType::Integer).primary_key()],
            )],
            ..Default::default()
        };
        let drop_table = |foreign_keys| {
            let options = SqlGenOptions {
                foreign_keys,
                ..SqlGenOptions::default()
            };
            let mut generator = SqlGenBackend::new_with_options(1, options);
            let weights = &mut generator.policy.stmt_weights;
            *weights = sql_gen::StmtWeights::select_only();
            weights.select = 0;
            weights.drop_table = 1;
            let stmt = generator.generate(&schema).unwrap();
            assert!(stmt.sql.starts_with("DROP TABLE"), "{}", stmt.sql);
            stmt
        };
        // With foreign keys on, DROP TABLE runs the ON DELETE actions of the
        // foreign keys that reference the table, so the oracle must compare
        // the tables after it.
        assert!(drop_table(true).mutates_data);
        assert!(!drop_table(false).mutates_data);
    }

    #[test]
    fn postgres_updates_have_no_from_clause() {
        use sql_gen::ast::Stmt;
        use sql_gen::generate::stmt::generate_update;
        use sql_gen::{ColumnDef, Context, DataType, Full, Schema, SqlGen, Table};
        let table = |name: &str| {
            Table::new(
                name,
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            )
        };
        let schema = Schema {
            tables: vec![table("s"), table("t")],
            ..Default::default()
        };
        for profile in [
            WeightProfile::Balanced,
            WeightProfile::Writes,
            WeightProfile::ForeignKeys,
        ] {
            let options = SqlGenOptions {
                profile,
                foreign_keys: profile.requires_foreign_keys(),
                dialect: Dialect::Postgres,
                ..SqlGenOptions::default()
            };
            let policy = SqlGenBackend::new_with_options(1, options).policy;
            let generator: SqlGen<Full> = SqlGen::new(schema.clone(), policy);
            let mut updates = 0;
            for seed in 0..200 {
                let mut ctx = Context::new_with_seed(seed);
                // When several rows of a FROM clause match a target row,
                // PostgreSQL updates it from any one of them.
                if let Ok(Stmt::Update(update)) = generate_update(&generator, &mut ctx) {
                    assert!(update.from.is_none(), "{profile:?}: {update}");
                    updates += 1;
                }
            }
            assert!(updates > 150, "{profile:?}: only {updates} UPDATEs");
        }
    }

    #[test]
    fn foreign_key_triggers_write_to_the_other_key_table_in_sqlite() {
        use crate::shrink::EnginePair;
        use sql_gen::{ColumnDef, DataType, FkAction, ForeignKey, Schema, Table};
        let state = "PRAGMA foreign_keys=ON;
            CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER);
            CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id));";
        let schema = Schema {
            tables: vec![
                Table::new(
                    "p",
                    vec![
                        ColumnDef::new("id", DataType::Integer).primary_key(),
                        ColumnDef::new("v", DataType::Integer),
                    ],
                ),
                Table::new(
                    "c",
                    vec![
                        ColumnDef::new("id", DataType::Integer).primary_key(),
                        ColumnDef::new("pid", DataType::Integer),
                    ],
                )
                .with_foreign_key(ForeignKey {
                    columns: vec!["pid".to_string()],
                    parent_database: None,
                    parent_table: "p".to_string(),
                    parent_columns: vec!["id".to_string()],
                    on_delete: FkAction::NoAction,
                    on_update: FkAction::NoAction,
                    deferred: false,
                }),
            ],
            ..Default::default()
        };
        let mut generator = SqlGenBackend::new_with_options(
            1,
            SqlGenOptions {
                profile: WeightProfile::ForeignKeys,
                foreign_keys: true,
                ..SqlGenOptions::default()
            },
        );
        generator
            .policy
            .foreign_key_config
            .key_table_trigger_probability = 1.0;
        let weights = &mut generator.policy.stmt_weights;
        *weights = sql_gen::StmtWeights::select_only();
        weights.select = 0;
        weights.create_trigger = 1;
        // Each kind of trigger, and statements that the foreign key fails
        // without the trigger.
        let kinds = [
            (
                "BEFORE DELETE ON p",
                "DELETE FROM c WHERE pid = OLD.id",
                &[
                    "INSERT INTO p VALUES (1, 0)",
                    "INSERT INTO c VALUES (1, 1)",
                    "DELETE FROM p",
                ][..],
            ),
            (
                "AFTER INSERT ON c",
                "INTO p (id) VALUES (NEW.pid)",
                &["INSERT INTO c VALUES (1, 5)"][..],
            ),
            (
                "ON c FOR EACH ROW WHEN NEW.pid IS NOT NULL",
                "UPDATE p SET ",
                &[][..],
            ),
            ("BEFORE UPDATE", "SELECT RAISE(", &[][..]),
        ];
        let mut seen = [false; 4];
        for _ in 0..100 {
            let sql = generator.generate(&schema).unwrap().sql;
            let kind = kinds
                .iter()
                .position(|(head, body, _)| sql.contains(head) && sql.contains(body))
                .unwrap_or_else(|| panic!("not a trigger on a key table: {sql}"));
            seen[kind] = true;
            let pair = EnginePair::build_strict(state).unwrap();
            for statement in std::iter::once(sql.as_str()).chain(kinds[kind].2.iter().copied()) {
                let (_, sqlite) = pair.run_both(statement);
                assert!(!sqlite.is_error(), "{sql}: {statement}: {sqlite:?}");
            }
        }
        assert_eq!(seen, [true; 4]);
    }

    #[test]
    fn aggregates_that_depend_on_input_order_are_disabled() {
        let sql_gen = SqlGenBackend::new(1);
        assert!(
            !sql_gen
                .policy
                .function_config
                .allow_order_dependent_aggregates
        );

        let prop = PropTestBackend::new([1; 32], false);
        assert!(
            !prop
                .profile
                .generation
                .expression
                .base
                .function_profile
                .allow_order_dependent_aggregates
        );
    }

    #[test]
    fn disabling_alter_actions_leaves_add_column_enabled() {
        let mut policy = Policy::default();
        disable_alter_actions_that_revalidate_schema(&mut policy);
        assert_eq!(policy.alter_table_config.action_weights.rename_table, 0);
        assert_eq!(policy.alter_table_config.action_weights.drop_column, 0);
        assert_eq!(policy.alter_table_config.action_weights.rename_column, 0);
        assert_ne!(policy.alter_table_config.action_weights.add_column, 0);

        let mut profile = sql_gen_prop::StatementProfile::default();
        disable_prop_alter_actions_that_revalidate_schema(&mut profile);
        assert_eq!(profile.alter_table.extra.rename_to, 0);
        assert_eq!(profile.alter_table.extra.drop_column, 0);
        assert_eq!(profile.alter_table.extra.rename_column, 0);
        assert_ne!(profile.alter_table.extra.add_column, 0);
    }

    #[test]
    fn a_temp_table_shadowing_a_permanent_one_counts_as_shadowed() {
        use sql_gen::{ColumnDef, DataType, Table};
        let make = |name: &str, database: Option<&str>| Table {
            name: name.to_string(),
            columns: vec![ColumnDef::new("x", DataType::Integer)],
            database: database.map(str::to_string),
            foreign_keys: Vec::new(),
            unique_keys: Vec::new(),
            strict: false,
        };

        // Same name in main and temp scopes: shadowed.
        let schema = sql_gen::Schema {
            tables: vec![make("t", None), make("t", Some("temp"))],
            ..Default::default()
        };
        assert!(schema_has_a_shadowed_table_name(&schema));

        // Distinct names, and the same name in one scope only: not shadowed.
        let schema = sql_gen::Schema {
            tables: vec![make("t", None), make("u", Some("temp"))],
            ..Default::default()
        };
        assert!(!schema_has_a_shadowed_table_name(&schema));
    }

    #[test]
    fn every_profile_can_select_and_insert() {
        // SELECT exercises each theme. INSERT gives SELECT statements rows to read.
        for profile in [
            WeightProfile::Balanced,
            WeightProfile::Ddl,
            WeightProfile::Triggers,
            WeightProfile::Writes,
            WeightProfile::CorrelatedSubqueries,
            WeightProfile::OrderedAggregates,
            WeightProfile::Joins,
            WeightProfile::ForeignKeys,
        ] {
            let w = profile.stmt_weights();
            assert!(w.select > 0, "{profile:?} never selects");
            assert!(w.insert > 0, "{profile:?} never inserts");
        }
    }

    #[test]
    fn general_profiles_can_update_and_delete() {
        for profile in [
            WeightProfile::Balanced,
            WeightProfile::Ddl,
            WeightProfile::Triggers,
            WeightProfile::Writes,
            WeightProfile::CorrelatedSubqueries,
            WeightProfile::ForeignKeys,
        ] {
            let w = profile.stmt_weights();
            assert!(w.update > 0, "{profile:?} never updates");
            assert!(w.delete > 0, "{profile:?} never deletes");
        }
    }

    #[test]
    fn profiles_emphasize_their_theme() {
        let ddl = WeightProfile::Ddl.stmt_weights();
        assert!(
            ddl.create_table > WeightProfile::Balanced.stmt_weights().create_table,
            "ddl profile should create tables more often than balanced"
        );
        let triggers = WeightProfile::Triggers.stmt_weights();
        assert!(
            triggers.create_trigger > WeightProfile::Balanced.stmt_weights().create_trigger,
            "triggers profile should create triggers more often than balanced"
        );

        let mut balanced = Policy::default();
        WeightProfile::Balanced.configure_policy(&mut balanced);
        let mut joins = Policy::default();
        WeightProfile::Joins.configure_policy(&mut joins);
        let balanced_join_weights = &balanced.select_config.join_config.join_type_weights;
        assert!(
            balanced.select_config.join_config.join_probability > 0.0,
            "balanced profile should generate joins"
        );
        assert!(
            balanced_join_weights.right > 0 && balanced_join_weights.full > 0,
            "balanced profile should generate right and full joins"
        );
        assert!(
            joins.select_config.join_config.join_probability
                > balanced.select_config.join_config.join_probability,
            "joins profile should generate joins more often than balanced"
        );
    }

    #[test]
    fn join_profile_disables_order_dependent_aggregates() {
        let generator = SqlGenBackend::new_with_window_weight(1, 0.0, WeightProfile::Joins);
        assert!(
            !generator
                .policy
                .function_config
                .allow_order_dependent_aggregates
        );
    }

    #[test]
    fn join_profile_limits_table_growth() {
        let generator = SqlGenBackend::new_with_window_weight(1, 0.0, WeightProfile::Joins);

        assert_eq!(generator.policy.insert_config.max_rows, 1);
        assert!(
            WeightProfile::Joins.stmt_weights().insert
                < WeightProfile::Balanced.stmt_weights().insert
        );
    }

    #[test]
    fn views_triggers_profile_writes_statements_that_sqlite_runs() {
        use crate::schema::{Keys, SchemaIntrospector};
        use std::collections::BTreeMap;

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute("ATTACH ':memory:' AS aux", []).unwrap();
        let mut generator = SqlGenBackend::new_with_options(
            3,
            SqlGenOptions {
                profile: WeightProfile::ViewsTriggers,
                ..SqlGenOptions::default()
            },
        );
        // (ran, succeeded) for each kind of statement.
        let mut outcomes: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
        for _ in 0..600 {
            let schema = SchemaIntrospector::from_sqlite_with_attached(&conn, Keys::Skip).unwrap();
            generator.set_transaction_open(!conn.is_autocommit());
            let stmt = generator.generate(&schema).unwrap();
            let sql = &stmt.sql;
            let kind = if sql.contains("INSTEAD OF") && sql.contains(" ON view_") {
                "instead of trigger"
            } else if sql.starts_with("CREATE TEMP VIEW") || sql.starts_with("CREATE VIEW") {
                "create view"
            } else if sql.starts_with("PRAGMA recursive_triggers") {
                "pragma"
            } else if sql.starts_with("SELECT changes(), total_changes()") {
                "change counters"
            } else if stmt.mutates_data && stmt.prepare_agreement {
                "write of a view"
            } else {
                "other"
            };
            let ok = conn.execute_batch(sql).is_ok();
            let entry = outcomes.entry(kind).or_default();
            entry.0 += 1;
            entry.1 += usize::from(ok);
        }
        let rate = |kind: &str| {
            let (ran, succeeded) = outcomes.get(kind).copied().unwrap_or_default();
            assert!(ran > 5, "{kind}: only {ran} statements in {outcomes:?}");
            succeeded as f64 / ran as f64
        };
        assert!(rate("create view") > 0.9, "{outcomes:?}");
        assert!(rate("instead of trigger") > 0.8, "{outcomes:?}");
        assert!(rate("pragma") == 1.0, "{outcomes:?}");
        assert!(rate("change counters") == 1.0, "{outcomes:?}");
        // A write of a view fails when no trigger serves it.
        assert!(rate("write of a view") > 0.3, "{outcomes:?}");
    }
}
