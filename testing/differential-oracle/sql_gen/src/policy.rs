//! Runtime policy for controlling generation weights and parameters.
//!
//! The Policy struct provides soft constraints through weights that control
//! the probability of generating different SQL constructs. Unlike capabilities
//! which are enforced at compile time, policy weights can be adjusted at runtime.

use crate::Schema;
use crate::context::Context;
use crate::error::GenError;
use crate::fk_shape::{ShapeBuilder, missing_shapes};
use crate::functions::{
    AGGREGATE_FUNCTIONS, FunctionCategory, FunctionDef, SCALAR_FUNCTIONS,
    aggregate_result_depends_on_input_order,
};
use crate::known_gap::{AvoidedGaps, KnownGap};
use crate::trace::StmtKind;

/// The SQL dialect the generator writes. The dialect decides which statements,
/// types, operators and functions the generator may produce, and how the AST
/// prints.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub enum Dialect {
    /// SQLite, run against Turso's SQLite frontend.
    #[default]
    Sqlite,
    /// PostgreSQL, run against Turso's PostgreSQL frontend. Every generated
    /// statement must be valid and type-correct PostgreSQL.
    Postgres,
}

/// Configuration that only the PostgreSQL dialect uses.
#[derive(Debug, Clone)]
pub struct PostgresConfig {
    /// Probability [0.0, 1.0] that CREATE TABLE uses the name of a table in
    /// another schema, so that two schemas have a table of the same name.
    pub same_name_table_probability: f64,
    /// Probability [0.0, 1.0] that a column gets a type with a range or length
    /// limit (smallint, integer, varchar(n), numeric(p,s)) instead of bigint,
    /// text or numeric.
    pub limited_type_probability: f64,
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self {
            same_name_table_probability: 0.3,
            limited_type_probability: 0.5,
        }
    }
}

/// Runtime policy controlling generation weights and limits.
#[derive(Debug, Clone)]
pub struct Policy {
    /// The SQL dialect to generate.
    pub dialect: Dialect,

    /// Weights for statement types (0 = disabled).
    pub stmt_weights: StmtWeights,

    /// Weights for expression types.
    pub expr_weights: ExprWeights,

    /// Weights for binary operators.
    pub binop_weights: BinOpWeights,

    /// Weights for unary operators.
    pub unary_weights: UnaryOpWeights,

    /// Configuration for literal generation.
    pub literal_config: LiteralConfig,

    /// Configuration for SELECT statement generation.
    pub select_config: SelectConfig,

    /// Configuration for INSERT statement generation.
    pub insert_config: InsertConfig,

    /// Configuration for UPDATE statement generation.
    pub update_config: UpdateConfig,

    /// Configuration for DELETE statement generation.
    pub delete_config: DeleteConfig,

    /// Configuration for identifier generation.
    pub identifier_config: IdentifierConfig,

    /// Configuration for expression generation.
    pub expr_config: ExprConfig,

    /// Configuration for ALTER TABLE statement generation.
    pub alter_table_config: AlterTableConfig,

    /// Configuration for CREATE TABLE statement generation.
    pub create_table_config: CreateTableConfig,

    /// Configuration for DROP TABLE statement generation.
    pub drop_table_config: DropTableConfig,
    /// Configuration for foreign keys and the values that hit their keys.
    pub foreign_key_config: ForeignKeyConfig,

    /// Configuration for CREATE INDEX statement generation.
    pub create_index_config: CreateIndexConfig,

    /// Configuration for DROP INDEX statement generation.
    pub drop_index_config: DropIndexConfig,

    /// Configuration for trigger generation.
    pub trigger_config: TriggerConfig,

    /// Configuration for views and the statements that write them.
    pub view_config: ViewConfig,

    /// Configuration for function call generation.
    pub function_config: FunctionConfig,

    /// Configuration that only the PostgreSQL dialect uses.
    pub postgres_config: PostgresConfig,

    /// The known engine gaps that the generator steers around. By default
    /// it avoids all of them.
    pub avoided_gaps: AvoidedGaps,

    /// Whether the engine under test runs in MVCC mode, where some known
    /// gaps show (`KnownGap::needs_mvcc`).
    pub mvcc: bool,

    /// Maximum recursion depth for expressions.
    pub max_expr_depth: usize,

    /// Maximum recursion depth for subqueries.
    pub max_subquery_depth: usize,

    /// Maximum number of tables in FROM/JOIN.
    pub max_tables: usize,

    /// Maximum LIMIT value.
    pub max_limit: u64,

    /// Maximum number of values in IN list.
    pub max_in_list_size: usize,

    /// Maximum number of WHEN clauses in CASE expression.
    pub max_case_branches: usize,

    /// Maximum number of items in ORDER BY clause.
    pub max_order_by_items: usize,

    /// Maximum number of items in GROUP BY clause.
    pub max_group_by_items: usize,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            dialect: Dialect::default(),
            postgres_config: PostgresConfig::default(),
            avoided_gaps: AvoidedGaps::default(),
            mvcc: false,
            stmt_weights: StmtWeights::default(),
            expr_weights: ExprWeights::default(),
            binop_weights: BinOpWeights::default(),
            unary_weights: UnaryOpWeights::default(),
            literal_config: LiteralConfig::default(),
            select_config: SelectConfig::default(),
            insert_config: InsertConfig::default(),
            update_config: UpdateConfig::default(),
            delete_config: DeleteConfig::default(),
            identifier_config: IdentifierConfig::default(),
            expr_config: ExprConfig::default(),
            alter_table_config: AlterTableConfig::default(),
            create_table_config: CreateTableConfig::default(),
            drop_table_config: DropTableConfig::default(),
            foreign_key_config: ForeignKeyConfig::default(),
            create_index_config: CreateIndexConfig::default(),
            drop_index_config: DropIndexConfig::default(),
            trigger_config: TriggerConfig::default(),
            view_config: ViewConfig::default(),
            function_config: FunctionConfig::default(),
            max_expr_depth: 6,
            max_subquery_depth: 3,
            max_tables: 3,
            max_limit: 1000,
            max_in_list_size: 10,
            max_case_branches: 3,
            max_order_by_items: 3,
            max_group_by_items: 3,
        }
    }
}

impl Policy {
    /// Create a new policy with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    // =========================================================================
    // Builder methods
    // =========================================================================

    /// Builder method to set the SQL dialect.
    pub fn with_dialect(mut self, dialect: Dialect) -> Self {
        self.dialect = dialect;
        self
    }

    /// Turn off the features that have no type-correct form in the dialect.
    /// `SqlGen::new` calls this, so no weight that a caller sets can bring
    /// them back. It does nothing for SQLite.
    ///
    /// For PostgreSQL, these are off:
    /// - window functions, CTEs and subqueries in FROM: the generator does not
    ///   know the type of an expression result column, so the outer query
    ///   cannot use it with the right type;
    /// - array expressions and operators, COLLATE and RAISE: SQLite or Turso
    ///   forms;
    /// - GLOB, the comma join (a later `JOIN ... ON` cannot see the tables
    ///   before the comma), `OR <conflict>` clauses, STRICT tables and array
    ///   columns: PostgreSQL has no such syntax;
    /// - generated columns: PostgreSQL requires an immutable expression that
    ///   does not read another generated column.
    pub(crate) fn restrict_to_dialect(mut self) -> Self {
        match self.dialect {
            Dialect::Sqlite => {}
            Dialect::Postgres => {
                let expr_weights = &mut self.expr_weights;
                expr_weights.array_literal = 0;
                expr_weights.array_subscript = 0;
                expr_weights.window_function = 0;
                expr_weights.collate = 0;
                expr_weights.raise = 0;
                self.binop_weights.glob = 0;
                self.binop_weights.array_contains = 0;
                self.binop_weights.contained_by = 0;
                self.binop_weights.array_overlap = 0;
                self.expr_config.binop_category_weights.array = 0;
                let select_config = &mut self.select_config;
                select_config.window_function_probability = 0.0;
                select_config.cte_probability = 0.0;
                select_config.derived_table_probability = 0.0;
                select_config.join_config.join_type_weights.comma = 0;
                let insert_config = &mut self.insert_config;
                insert_config.or_replace_probability = 0.0;
                insert_config.or_ignore_probability = 0.0;
                insert_config.cte_probability = 0.0;
                let update_config = &mut self.update_config;
                update_config.or_replace_probability = 0.0;
                update_config.or_ignore_probability = 0.0;
                update_config.cte_probability = 0.0;
                self.delete_config.cte_probability = 0.0;
                let create_table_config = &mut self.create_table_config;
                create_table_config.strict_probability = 0.0;
                create_table_config.generated_column_probability = 0.0;
                create_table_config.array_column_probability = 0.0;
            }
        }
        self
    }

    /// Builder method to set statement weights.
    pub fn with_stmt_weights(mut self, weights: StmtWeights) -> Self {
        self.stmt_weights = weights;
        self
    }

    /// Builder method to set expression weights.
    pub fn with_expr_weights(mut self, weights: ExprWeights) -> Self {
        self.expr_weights = weights;
        self
    }

    /// Builder method to set binary operator weights.
    pub fn with_binop_weights(mut self, weights: BinOpWeights) -> Self {
        self.binop_weights = weights;
        self
    }

    /// Builder method to set unary operator weights.
    pub fn with_unary_weights(mut self, weights: UnaryOpWeights) -> Self {
        self.unary_weights = weights;
        self
    }

    /// Builder method to set literal configuration.
    pub fn with_literal_config(mut self, config: LiteralConfig) -> Self {
        self.literal_config = config;
        self
    }

    /// Builder method to set SELECT configuration.
    pub fn with_select_config(mut self, config: SelectConfig) -> Self {
        self.select_config = config;
        self
    }

    /// Builder method to set INSERT configuration.
    pub fn with_insert_config(mut self, config: InsertConfig) -> Self {
        self.insert_config = config;
        self
    }

    /// Builder method to set UPDATE configuration.
    pub fn with_update_config(mut self, config: UpdateConfig) -> Self {
        self.update_config = config;
        self
    }

    /// Builder method to set DELETE configuration.
    pub fn with_delete_config(mut self, config: DeleteConfig) -> Self {
        self.delete_config = config;
        self
    }

    /// Builder method to set identifier configuration.
    pub fn with_identifier_config(mut self, config: IdentifierConfig) -> Self {
        self.identifier_config = config;
        self
    }

    /// Builder method to set expression configuration.
    pub fn with_expr_config(mut self, config: ExprConfig) -> Self {
        self.expr_config = config;
        self
    }

    /// Builder method to set trigger configuration.
    pub fn with_trigger_config(mut self, config: TriggerConfig) -> Self {
        self.trigger_config = config;
        self
    }

    /// Builder method to set ALTER TABLE configuration.
    pub fn with_alter_table_config(mut self, config: AlterTableConfig) -> Self {
        self.alter_table_config = config;
        self
    }

    /// Builder method to set CREATE TABLE configuration.
    pub fn with_create_table_config(mut self, config: CreateTableConfig) -> Self {
        self.create_table_config = config;
        self
    }

    /// Builder method to set DROP TABLE configuration.
    pub fn with_drop_table_config(mut self, config: DropTableConfig) -> Self {
        self.drop_table_config = config;
        self
    }

    /// Builder method to set CREATE INDEX configuration.
    pub fn with_create_index_config(mut self, config: CreateIndexConfig) -> Self {
        self.create_index_config = config;
        self
    }

    /// Builder method to set DROP INDEX configuration.
    pub fn with_drop_index_config(mut self, config: DropIndexConfig) -> Self {
        self.drop_index_config = config;
        self
    }

    /// Builder method to set function configuration.
    pub fn with_function_config(mut self, config: FunctionConfig) -> Self {
        self.function_config = config;
        self
    }

    /// Builder method to set max expression depth.
    pub fn with_max_expr_depth(mut self, depth: usize) -> Self {
        self.max_expr_depth = depth;
        self
    }

    /// Builder method to set max subquery depth.
    pub fn with_max_subquery_depth(mut self, depth: usize) -> Self {
        self.max_subquery_depth = depth;
        self
    }

    /// Builder method to set null probability.
    pub fn with_null_probability(mut self, prob: f64) -> Self {
        self.literal_config.null_probability = prob.clamp(0.0, 1.0);
        self
    }

    /// Builder method to disable aliases.
    pub fn without_aliases(mut self) -> Self {
        self.identifier_config.generate_table_aliases = false;
        self.identifier_config.generate_column_aliases = false;
        self
    }

    /// Enable array type support with reasonable defaults.
    /// Forces STRICT tables (arrays require STRICT).
    pub fn with_array_support(mut self) -> Self {
        self.expr_weights.array_literal = 10;
        self.expr_weights.array_subscript = 8;
        self.binop_weights.array_contains = 5;
        self.binop_weights.contained_by = 5;
        self.binop_weights.array_overlap = 5;
        self.expr_config.binop_category_weights.array = 15;
        self.create_table_config.array_column_probability = 0.4;
        self.create_table_config.strict_probability = 1.0;
        self.literal_config.array_min_size = 0;
        self.literal_config.array_max_size = 10;
        self.function_config = self
            .function_config
            .enable_category(FunctionCategory::Array);
        self
    }

    /// Generate foreign keys, upserts, and values that hit parent keys, with
    /// the weights that `ForeignKeyConfig::enabled` tunes for FK coverage.
    pub fn with_foreign_keys(mut self) -> Self {
        self.foreign_key_config = ForeignKeyConfig::enabled();
        self.create_table_config.foreign_key_probability = 0.6;
        self.insert_config.upsert_probability = 0.25;
        self.stmt_weights.pragma_defer_foreign_keys = 2;
        self
    }

    /// Whether the generator steers around `gap`: the policy avoids it and
    /// it can show in a run of the policy.
    pub fn avoids(&self, gap: KnownGap) -> bool {
        gap.can_show(self.dialect, self.mvcc) && self.avoided_gaps.contains(gap)
    }

    // =========================================================================
    // Selection methods
    // =========================================================================

    /// Select a statement kind from candidates based on weights.
    pub(crate) fn select_stmt_kind(
        &self,
        ctx: &mut Context,
        candidates: &[StmtKind],
        schema: &Schema,
    ) -> Result<StmtKind, GenError> {
        let mut weights = self.stmt_weights.clone();
        if schema.tables.is_empty() {
            // More chance to generate tables
            weights.create_table *= 100;
        }
        let fk_config = &self.foreign_key_config;
        if fk_config.build_missing_shapes {
            let missing = missing_shapes(self, schema);
            let builds = |builder| missing.iter().any(|shape| shape.builder() == builder);
            let factor = fk_config.missing_shape_weight_factor;
            if builds(ShapeBuilder::CreateTable) {
                weights.create_table *= factor;
            }
            if builds(ShapeBuilder::CreateTrigger) {
                weights.create_trigger *= factor;
            }
        }
        let weights: Vec<u32> = candidates.iter().map(|k| weights.weight_for(*k)).collect();

        let idx = ctx.weighted_index(&weights).ok_or_else(|| {
            GenError::exhausted(
                ctx.current_scope(),
                "all statement candidates have zero weight",
            )
        })?;
        Ok(candidates[idx])
    }

    /// Select from weighted items.
    pub(crate) fn select_weighted<T: Clone>(
        &self,
        ctx: &mut Context,
        items: &[(T, u32)],
    ) -> Result<T, GenError> {
        let weights: Vec<u32> = items.iter().map(|(_, w)| *w).collect();

        let idx = ctx.weighted_index(&weights).ok_or_else(|| {
            GenError::exhausted(ctx.current_scope(), "all candidates have zero weight")
        })?;
        Ok(items[idx].0.clone())
    }

    // =========================================================================
    // Convenience accessors (for backwards compatibility)
    // =========================================================================

    /// Get null probability.
    pub fn null_probability(&self) -> f64 {
        self.literal_config.null_probability
    }

    /// Get max select columns.
    pub fn max_select_columns(&self) -> usize {
        self.select_config.max_columns
    }

    /// Get max insert rows.
    pub fn max_insert_rows(&self) -> usize {
        self.insert_config.max_rows
    }

    /// Whether to generate aliases.
    pub fn generate_aliases(&self) -> bool {
        self.identifier_config.generate_table_aliases
            || self.identifier_config.generate_column_aliases
    }
}

// =============================================================================
// Statement Weights
// =============================================================================

/// Weights for statement types.
#[derive(Debug, Clone)]
pub struct StmtWeights {
    // DML
    pub select: u32,
    pub insert: u32,
    pub update: u32,
    pub delete: u32,

    // DDL
    pub create_table: u32,
    pub drop_table: u32,
    pub alter_table: u32,
    pub create_index: u32,
    pub drop_index: u32,
    pub pragma_foreign_key_list: u32,
    /// `PRAGMA defer_foreign_keys`, read or set. Zero by default; foreign key
    /// mode (`Policy::with_foreign_keys`) gives it a weight.
    pub pragma_defer_foreign_keys: u32,
    /// `PRAGMA recursive_triggers`, read or set. Zero by default.
    pub pragma_recursive_triggers: u32,
    /// `SELECT changes(), total_changes(), last_insert_rowid()`. Zero by
    /// default.
    pub change_counters: u32,
    pub create_trigger: u32,
    pub drop_trigger: u32,
    /// CREATE VIEW. Zero by default.
    pub create_view: u32,
    /// DROP VIEW. Zero by default.
    pub drop_view: u32,

    // Transactions
    pub begin: u32,
    pub commit: u32,
    /// Covers both ROLLBACK and ROLLBACK TO.
    pub rollback: u32,
    pub savepoint: u32,
    pub release: u32,

    // Stubs (not yet implemented, weight 0)
    pub vacuum: u32,
    pub reindex: u32,
    pub analyze: u32,
}

impl Default for StmtWeights {
    fn default() -> Self {
        Self {
            // DML (higher weights for more common statements)
            select: 40,
            insert: 20,
            update: 15,
            delete: 10,
            // DDL (lower weights - less common)
            create_table: 2,
            drop_table: 1,
            alter_table: 1,
            create_index: 2,
            drop_index: 1,
            pragma_foreign_key_list: 1,
            pragma_defer_foreign_keys: 0,
            pragma_recursive_triggers: 0,
            change_counters: 0,
            create_trigger: 1,
            drop_trigger: 1,
            create_view: 0,
            drop_view: 0,
            // Transactions. The generator emits only the ones that are valid
            // in the current transaction state, so these weights apply among
            // the valid ones.
            begin: 2,
            commit: 1,
            rollback: 1,
            savepoint: 1,
            release: 1,
            // Stubs (not yet implemented)
            vacuum: 0,
            reindex: 0,
            analyze: 0,
        }
    }
}

impl StmtWeights {
    /// Whether these weights create views.
    pub fn creates_views(&self) -> bool {
        self.create_view > 0
    }

    /// Create weights for DML-only generation.
    pub fn dml_only() -> Self {
        Self {
            select: 40,
            insert: 30,
            update: 20,
            delete: 10,
            ..Self::all_zero()
        }
    }

    /// Create weights for SELECT-only generation.
    pub fn select_only() -> Self {
        Self {
            select: 100,
            ..Self::all_zero()
        }
    }

    /// All weights set to zero.
    fn all_zero() -> Self {
        Self {
            select: 0,
            insert: 0,
            update: 0,
            delete: 0,
            create_table: 0,
            drop_table: 0,
            alter_table: 0,
            create_index: 0,
            drop_index: 0,
            pragma_foreign_key_list: 0,
            pragma_defer_foreign_keys: 0,
            pragma_recursive_triggers: 0,
            change_counters: 0,
            create_trigger: 0,
            drop_trigger: 0,
            begin: 0,
            commit: 0,
            rollback: 0,
            create_view: 0,
            drop_view: 0,
            vacuum: 0,
            reindex: 0,
            analyze: 0,
            savepoint: 0,
            release: 0,
        }
    }

    /// Get the weight for a statement kind.
    pub(crate) fn weight_for(&self, kind: StmtKind) -> u32 {
        match kind {
            StmtKind::Select => self.select,
            StmtKind::Insert => self.insert,
            StmtKind::Update => self.update,
            StmtKind::Delete => self.delete,
            StmtKind::CreateTable => self.create_table,
            StmtKind::DropTable => self.drop_table,
            StmtKind::AlterTable => self.alter_table,
            StmtKind::CreateIndex => self.create_index,
            StmtKind::DropIndex => self.drop_index,
            StmtKind::PragmaForeignKeyList => self.pragma_foreign_key_list,
            StmtKind::PragmaDeferForeignKeys => self.pragma_defer_foreign_keys,
            StmtKind::PragmaRecursiveTriggers => self.pragma_recursive_triggers,
            StmtKind::ChangeCounters => self.change_counters,
            StmtKind::CreateTrigger => self.create_trigger,
            StmtKind::DropTrigger => self.drop_trigger,
            StmtKind::Begin => self.begin,
            StmtKind::Commit => self.commit,
            StmtKind::Rollback => self.rollback,
            StmtKind::CreateView => self.create_view,
            StmtKind::DropView => self.drop_view,
            // Stubs
            StmtKind::Vacuum => self.vacuum,
            StmtKind::Reindex => self.reindex,
            StmtKind::Analyze => self.analyze,
            StmtKind::Savepoint => self.savepoint,
            StmtKind::Release => self.release,
        }
    }

    /// Returns an iterator over enabled statement kinds with their weights.
    pub fn enabled(&self) -> impl Iterator<Item = (StmtKind, u32)> {
        [
            (StmtKind::Select, self.select),
            (StmtKind::Insert, self.insert),
            (StmtKind::Update, self.update),
            (StmtKind::Delete, self.delete),
            (StmtKind::CreateTable, self.create_table),
            (StmtKind::DropTable, self.drop_table),
            (StmtKind::AlterTable, self.alter_table),
            (StmtKind::CreateIndex, self.create_index),
            (StmtKind::DropIndex, self.drop_index),
            (StmtKind::PragmaForeignKeyList, self.pragma_foreign_key_list),
            (
                StmtKind::PragmaDeferForeignKeys,
                self.pragma_defer_foreign_keys,
            ),
            (
                StmtKind::PragmaRecursiveTriggers,
                self.pragma_recursive_triggers,
            ),
            (StmtKind::ChangeCounters, self.change_counters),
            (StmtKind::CreateTrigger, self.create_trigger),
            (StmtKind::DropTrigger, self.drop_trigger),
            (StmtKind::Begin, self.begin),
            (StmtKind::Commit, self.commit),
            (StmtKind::Rollback, self.rollback),
            (StmtKind::CreateView, self.create_view),
            (StmtKind::DropView, self.drop_view),
            // Stubs
            (StmtKind::Vacuum, self.vacuum),
            (StmtKind::Reindex, self.reindex),
            (StmtKind::Analyze, self.analyze),
            (StmtKind::Savepoint, self.savepoint),
            (StmtKind::Release, self.release),
        ]
        .into_iter()
        .filter(|(_, w)| *w > 0)
    }
}

// =============================================================================
// Expression Weights
// =============================================================================

/// Weights for expression types.
#[derive(Debug, Clone)]
pub struct ExprWeights {
    pub(crate) column_ref: u32,
    pub(crate) literal: u32,
    pub(crate) binary_op: u32,
    pub unary_op: u32,
    pub function_call: u32,
    pub subquery: u32,
    pub case_expr: u32,
    pub cast: u32,
    pub(crate) between: u32,
    pub(crate) in_list: u32,
    pub in_subquery: u32,
    pub(crate) is_null: u32,
    pub exists: u32,
    // Array expressions (default 0 — only enabled for array fuzzer)
    pub(crate) array_literal: u32,
    pub(crate) array_subscript: u32,
    // Stubs (not yet implemented, weight 0)
    pub window_function: u32,
    pub(crate) collate: u32,
    pub(crate) raise: u32,
}

impl Default for ExprWeights {
    fn default() -> Self {
        Self {
            column_ref: 20,
            literal: 15,
            binary_op: 20,
            unary_op: 8,
            function_call: 15,
            subquery: 5,
            case_expr: 7,
            cast: 5,
            between: 2,
            in_list: 2,
            in_subquery: 5,
            is_null: 1,
            exists: 5,
            // Array
            array_literal: 0,
            array_subscript: 0,
            // Stubs
            window_function: 0,
            collate: 0,
            raise: 0,
        }
    }
}

impl ExprWeights {
    /// Get the weight for an expression kind.
    pub(crate) fn weight_for(&self, kind: crate::trace::ExprKind) -> u32 {
        use crate::trace::ExprKind;
        match kind {
            ExprKind::ColumnRef => self.column_ref,
            ExprKind::Literal => self.literal,
            ExprKind::BinaryOp => self.binary_op,
            ExprKind::UnaryOp => self.unary_op,
            ExprKind::FunctionCall => self.function_call,
            ExprKind::Subquery => self.subquery,
            ExprKind::Case => self.case_expr,
            ExprKind::Cast => self.cast,
            ExprKind::Between => self.between,
            ExprKind::InList => self.in_list,
            ExprKind::InSubquery => self.in_subquery,
            ExprKind::IsNull => self.is_null,
            ExprKind::Exists => self.exists,
            ExprKind::Parenthesized => 0, // Never generated directly
            // Array
            ExprKind::ArrayLiteral => self.array_literal,
            ExprKind::ArraySubscript => self.array_subscript,
            // Stubs
            ExprKind::WindowFunction => self.window_function,
            ExprKind::Collate => self.collate,
            ExprKind::Raise => self.raise,
        }
    }

    /// Create simple expression weights (only column refs and literals).
    pub fn simple() -> Self {
        Self {
            column_ref: 50,
            literal: 50,
            ..Self::all_zero()
        }
    }

    /// Create complex expression weights (even heavier on subqueries and nesting).
    pub fn complex() -> Self {
        Self {
            column_ref: 15,
            literal: 10,
            binary_op: 20,
            unary_op: 8,
            function_call: 15,
            subquery: 8,
            case_expr: 8,
            cast: 5,
            between: 2,
            in_list: 2,
            in_subquery: 8,
            is_null: 1,
            exists: 8,
            array_literal: 0,
            array_subscript: 0,
            window_function: 0,
            collate: 0,
            raise: 0,
        }
    }

    /// All weights set to zero.
    fn all_zero() -> Self {
        Self {
            column_ref: 0,
            literal: 0,
            binary_op: 0,
            unary_op: 0,
            function_call: 0,
            subquery: 0,
            case_expr: 0,
            cast: 0,
            between: 0,
            in_list: 0,
            in_subquery: 0,
            is_null: 0,
            exists: 0,
            array_literal: 0,
            array_subscript: 0,
            window_function: 0,
            collate: 0,
            raise: 0,
        }
    }
}

// =============================================================================
// Binary Operator Weights
// =============================================================================

/// Weights for binary operators.
#[derive(Debug, Clone)]
pub struct BinOpWeights {
    // Comparison
    pub eq: u32,
    pub ne: u32,
    pub lt: u32,
    pub le: u32,
    pub gt: u32,
    pub ge: u32,

    // Logical
    pub(crate) and: u32,
    pub(crate) or: u32,

    // Arithmetic
    pub add: u32,
    pub sub: u32,
    pub mul: u32,
    pub div: u32,
    pub modulo: u32,

    // Bitwise
    pub(crate) bit_and: u32,
    pub(crate) bit_or: u32,
    pub(crate) left_shift: u32,
    pub(crate) right_shift: u32,

    // String
    pub(crate) concat: u32,
    pub(crate) like: u32,
    pub glob: u32,

    // Array (default 0 — only enabled for array fuzzer)
    pub array_contains: u32,
    pub contained_by: u32,
    pub array_overlap: u32,
}

impl Default for BinOpWeights {
    fn default() -> Self {
        Self {
            // Comparison (most common)
            eq: 20,
            ne: 10,
            lt: 10,
            le: 8,
            gt: 10,
            ge: 8,
            // Logical
            and: 15,
            or: 10,
            // Arithmetic
            add: 8,
            sub: 6,
            mul: 4,
            div: 3,
            modulo: 2,
            // Bitwise
            bit_and: 3,
            bit_or: 3,
            left_shift: 2,
            right_shift: 2,
            // String
            concat: 5,
            like: 8,
            glob: 3,
            // Array
            array_contains: 0,
            contained_by: 0,
            array_overlap: 0,
        }
    }
}

impl BinOpWeights {
    /// Create weights for comparison-only operations.
    pub fn comparison_only() -> Self {
        Self {
            eq: 30,
            ne: 15,
            lt: 15,
            le: 10,
            gt: 15,
            ge: 10,
            and: 0,
            or: 0,
            add: 0,
            sub: 0,
            mul: 0,
            div: 0,
            modulo: 0,
            bit_and: 0,
            bit_or: 0,
            left_shift: 0,
            right_shift: 0,
            concat: 0,
            like: 0,
            glob: 0,
            array_contains: 0,
            contained_by: 0,
            array_overlap: 0,
        }
    }

    /// Create weights that include bitwise operations.
    pub fn with_bitwise() -> Self {
        Self {
            bit_and: 3,
            bit_or: 3,
            left_shift: 2,
            right_shift: 2,
            ..Default::default()
        }
    }
}

// =============================================================================
// Unary Operator Weights
// =============================================================================

/// Weights for unary operators.
#[derive(Debug, Clone)]
pub struct UnaryOpWeights {
    pub(crate) neg: u32,
    pub not: u32,
    pub(crate) bit_not: u32,
    pub plus: u32,
}

impl Default for UnaryOpWeights {
    fn default() -> Self {
        Self {
            neg: 30,
            not: 40,
            bit_not: 10,
            plus: 20,
        }
    }
}

// =============================================================================
// Literal Configuration
// =============================================================================

/// Configuration for literal value generation.
#[derive(Debug, Clone)]
pub struct LiteralConfig {
    /// Probability of generating NULL literal [0.0, 1.0].
    pub null_probability: f64,

    /// Minimum integer value.
    pub(crate) int_min: i64,

    /// Maximum integer value.
    pub(crate) int_max: i64,

    /// Minimum real value.
    pub(crate) real_min: f64,

    /// Maximum real value.
    pub(crate) real_max: f64,

    /// Minimum string length.
    pub(crate) string_min_len: usize,

    /// Maximum string length.
    pub string_max_len: usize,

    /// Minimum blob size.
    pub(crate) blob_min_size: usize,

    /// Maximum blob size.
    pub blob_max_size: usize,

    /// Character set for generated strings.
    pub(crate) string_charset: StringCharset,

    /// Weights for literal types.
    pub type_weights: LiteralTypeWeights,

    /// Minimum array size for array literal generation.
    pub(crate) array_min_size: usize,

    /// Maximum array size for array literal generation.
    pub(crate) array_max_size: usize,

    /// Probability [0.0, 1.0] of generating a boundary value (empty string,
    /// 1e308, -0.0, multibyte text, ...) instead of a random one.
    pub(crate) edge_probability: f64,
}

impl Default for LiteralConfig {
    fn default() -> Self {
        Self {
            null_probability: 0.05,
            int_min: -1_000_000,
            int_max: 1_000_000,
            real_min: -1_000_000.0,
            real_max: 1_000_000.0,
            string_min_len: 1,
            string_max_len: 50,
            blob_min_size: 1,
            blob_max_size: 100,
            string_charset: StringCharset::Alphanumeric,
            type_weights: LiteralTypeWeights::default(),
            array_min_size: 0,
            array_max_size: 10,
            edge_probability: 0.1,
        }
    }
}

impl LiteralConfig {
    /// Create config for small integer ranges (useful for testing).
    pub fn small_integers() -> Self {
        Self {
            int_min: -100,
            int_max: 100,
            real_min: -100.0,
            real_max: 100.0,
            ..Default::default()
        }
    }

    /// Create config for positive integers only.
    pub fn positive_integers() -> Self {
        Self {
            int_min: 0,
            int_max: 1_000_000,
            real_min: 0.0,
            real_max: 1_000_000.0,
            ..Default::default()
        }
    }

    /// Create config with higher null probability.
    pub fn nullable(probability: f64) -> Self {
        Self {
            null_probability: probability.clamp(0.0, 1.0),
            ..Default::default()
        }
    }
}

/// Character set options for string generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StringCharset {
    /// a-zA-Z0-9
    Alphanumeric,
    /// a-zA-Z
    Alpha,
    /// 0-9
    Numeric,
    /// ASCII printable characters
    AsciiPrintable,
    /// Include some unicode characters
    Unicode,
}

/// Weights for choosing literal types when type is not constrained.
#[derive(Debug, Clone)]
pub struct LiteralTypeWeights {
    pub integer: u32,
    pub real: u32,
    pub text: u32,
    pub blob: u32,
    pub null: u32,
}

impl Default for LiteralTypeWeights {
    fn default() -> Self {
        Self {
            integer: 40,
            real: 20,
            text: 30,
            blob: 5,
            null: 5,
        }
    }
}

// =============================================================================
// JOIN Configuration
// =============================================================================

/// Configuration for JOIN generation in SELECT statements.
#[derive(Debug, Clone)]
pub struct JoinConfig {
    /// Probability of generating JOINs in a SELECT [0.0, 1.0].
    pub join_probability: f64,

    /// Maximum number of JOINs per SELECT.
    pub max_joins: usize,

    /// Weights for choosing which type of JOIN to generate.
    pub join_type_weights: JoinTypeWeights,

    /// Probability that NATURAL modifies a non-CROSS join [0.0, 1.0].
    pub natural_join_probability: f64,

    /// Probability that a non-NATURAL join has ON or USING [0.0, 1.0].
    pub join_constraint_probability: f64,

    /// Probability that a join constraint uses USING when columns permit it.
    pub using_probability: f64,

    /// Probability that a JOIN ON condition uses `left.col = right.col`.
    /// Other conditions compare these columns with a non-equality operator.
    pub equi_join_probability: f64,

    /// Probability of joining the same table again (self-join).
    pub self_join_probability: f64,

    /// Probability of wrapping the FROM table and some of the joins after it
    /// in parentheses, as in `(t1 JOIN t2 ON ...) AS g JOIN t3 ON ...`.
    pub parenthesized_group_probability: f64,
}

impl Default for JoinConfig {
    fn default() -> Self {
        Self {
            join_probability: 0.0,
            max_joins: 2,
            join_type_weights: JoinTypeWeights::default(),
            natural_join_probability: 0.15,
            join_constraint_probability: 0.9,
            using_probability: 0.25,
            equi_join_probability: 0.7,
            self_join_probability: 0.15,
            parenthesized_group_probability: 0.0,
        }
    }
}

/// Weights for choosing JOIN types.
#[derive(Debug, Clone)]
pub struct JoinTypeWeights {
    pub inner: u32,
    pub left: u32,
    pub right: u32,
    pub full: u32,
    pub cross: u32,
    pub comma: u32,
}

impl Default for JoinTypeWeights {
    fn default() -> Self {
        Self {
            inner: 40,
            left: 30,
            right: 30,
            full: 30,
            cross: 15,
            comma: 15,
        }
    }
}

// =============================================================================
// CTE Configuration
// =============================================================================

/// Configuration for CTE (Common Table Expression) generation.
#[derive(Debug, Clone)]
pub struct CteConfig {
    /// Maximum number of CTEs in a single WITH clause.
    pub(crate) max_ctes: usize,

    /// Probability of generating column aliases for a CTE.
    pub(crate) column_aliases_probability: f64,

    /// Weights for CTE materialization hints.
    pub(crate) materialization_weights: CteMaterializationWeights,
}

impl Default for CteConfig {
    fn default() -> Self {
        Self {
            max_ctes: 2,
            column_aliases_probability: 0.2,
            materialization_weights: CteMaterializationWeights::default(),
        }
    }
}

/// Weights for CTE materialization hints.
#[derive(Debug, Clone)]
pub struct CteMaterializationWeights {
    pub default: u32,
    pub(crate) materialized: u32,
    pub(crate) not_materialized: u32,
}

impl Default for CteMaterializationWeights {
    fn default() -> Self {
        Self {
            default: 50,
            materialized: 25,
            not_materialized: 25,
        }
    }
}

// =============================================================================
// SELECT Configuration
// =============================================================================

/// Window-frame syntax the generator may emit.
///
/// Keep this aligned with the frame modes accepted by the planner so the
/// differential fuzzer does not spend its budget on intentionally rejected
/// statements.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WindowFramePolicy {
    /// Generate built-in window functions without an explicit frame.
    #[default]
    CoercedOnly,
    /// Generate aggregate window functions over any valid `ROWS` frame.
    Rows,
    /// Also generate all `GROUPS` frames and offset-free `RANGE` frames.
    GroupsAndOffsetFreeRange,
    /// Also generate numeric-offset `RANGE` frames.
    RangeOffsets,
    /// Also generate every explicit frame-exclusion variant while retaining
    /// unexcluded frames for xInverse coverage.
    Exclude,
}

/// Configuration for SELECT statement generation.
#[derive(Debug, Clone)]
pub struct SelectConfig {
    /// Minimum number of columns in SELECT (0 means SELECT * is possible).
    pub(crate) min_columns: usize,

    /// Maximum number of columns in SELECT.
    pub(crate) max_columns: usize,

    /// Weight for SELECT * strategy.
    pub(crate) select_star_weight: u32,

    /// Weight for selecting a subset of table columns.
    pub(crate) column_list_weight: u32,

    /// Weight for selecting generated expressions.
    pub expression_list_weight: u32,

    /// Range for the number of expressions in expression list strategy.
    pub expression_count_range: std::ops::RangeInclusive<usize>,

    /// Probability of generating WHERE clause.
    pub where_probability: f64,

    /// Probability of generating ORDER BY clause.
    pub(crate) order_by_probability: f64,

    /// Probability of generating LIMIT clause.
    pub limit_probability: f64,

    /// When true, any SELECT that has a LIMIT will also include ORDER BY.
    /// This avoids undefined row-order behavior from unordered LIMIT queries.
    pub require_order_by_with_limit: bool,

    /// Probability of generating OFFSET clause (only if LIMIT exists).
    pub(crate) offset_probability: f64,

    /// Probability of generating GROUP BY clause.
    pub group_by_probability: f64,

    /// Probability of generating HAVING clause (only if GROUP BY exists).
    pub having_probability: f64,

    /// Probability of generating DISTINCT.
    pub distinct_probability: f64,

    /// Probability of generating table alias.
    pub(crate) table_alias_probability: f64,

    /// Probability of generating column alias.
    pub column_alias_probability: f64,

    /// Maximum offset value.
    pub(crate) max_offset: u64,

    /// Probability of WHERE clause in simple/subquery SELECT.
    pub subquery_where_probability: f64,

    /// Probability that a subquery adds an equality to a compatible column
    /// from its immediately enclosing SELECT.
    pub subquery_correlation_probability: f64,

    /// Probability that a scalar subquery without GROUP BY returns one
    /// aggregate row instead of selecting one input row with LIMIT 1.
    pub subquery_aggregate_probability: f64,

    /// Order direction weights.
    pub(crate) order_direction_weights: OrderDirectionWeights,

    /// Nulls ordering weights.
    pub(crate) nulls_order_weights: NullsOrderWeights,

    /// Weight for ORDER BY using column references.
    pub(crate) order_by_column_weight: u32,

    /// Weight for ORDER BY using full expressions.
    pub order_by_expr_weight: u32,

    /// Probability of adding ORDER BY in scalar subqueries.
    pub subquery_order_by_probability: f64,

    /// Probability of adding GROUP BY in scalar subqueries.
    pub subquery_group_by_probability: f64,

    /// Probability of adding DISTINCT in scalar subqueries (non-grouped only).
    pub subquery_distinct_probability: f64,

    /// When true, non-grouped SELECT result columns will not mix aggregate
    /// functions with bare column references.  For example, this prevents
    /// generating `SELECT COUNT(a) + b FROM t` which requires `b` to appear
    /// in a GROUP BY clause.  Default: `true`.
    pub(crate) restrict_mixed_aggregates: bool,

    /// Configuration for JOIN generation.
    pub join_config: JoinConfig,

    /// Configuration for CTE generation.
    pub(crate) cte_config: CteConfig,

    /// Probability of generating a CTE (WITH clause).
    pub cte_probability: f64,

    /// Probability of generating a compound SELECT (UNION/INTERSECT/EXCEPT).
    pub compound_probability: f64,

    /// Maximum number of compound arms (each arm is a UNION/INTERSECT/EXCEPT SELECT).
    pub(crate) compound_max_arms: usize,

    /// Probability of generating ORDER BY on a compound SELECT.
    pub(crate) compound_order_by_probability: f64,

    /// Probability of generating LIMIT on a compound SELECT.
    pub(crate) compound_limit_probability: f64,

    /// Probability of generating WHERE on each compound arm.
    pub(crate) compound_where_probability: f64,

    /// Weights for compound operator selection.
    pub(crate) compound_operator_weights: CompoundOperatorWeights,

    /// Probability that each expression-list result column is generated
    /// as a window function (`func(...) OVER (...)`) rather than a
    /// generic expression. 0.0 disables window-function generation in
    /// the SELECT list. Window functions live outside the recursive
    /// expression dispatch, so this gate keeps them out of WHERE /
    /// HAVING / function args / subqueries.
    pub window_function_probability: f64,

    /// Highest window-frame feature set the generator may use.
    pub window_frame_policy: WindowFramePolicy,

    /// Probability that a top-level SELECT has no FROM clause.
    pub(crate) tableless_probability: f64,

    /// Probability that a SELECT without FROM has a WHERE clause.
    pub(crate) tableless_where_probability: f64,

    /// Probability that a top-level SELECT reads from a subquery in FROM
    /// instead of a table.
    pub derived_table_probability: f64,
}

impl Default for SelectConfig {
    fn default() -> Self {
        Self {
            min_columns: 0,
            max_columns: 10,
            select_star_weight: 2,
            column_list_weight: 5,
            expression_list_weight: 3,
            expression_count_range: 1..=5,
            where_probability: 0.9,
            order_by_probability: 0.7,
            limit_probability: 0.6,
            require_order_by_with_limit: false,
            offset_probability: 0.4,
            group_by_probability: 0.3,
            having_probability: 0.5,
            distinct_probability: 0.2,
            table_alias_probability: 0.3,
            column_alias_probability: 0.2,
            max_offset: 100,
            subquery_where_probability: 0.5,
            subquery_correlation_probability: 0.0,
            subquery_aggregate_probability: 0.0,
            order_direction_weights: OrderDirectionWeights::default(),
            nulls_order_weights: NullsOrderWeights::default(),
            order_by_column_weight: 6,
            order_by_expr_weight: 4,
            subquery_order_by_probability: 0.3,
            subquery_group_by_probability: 0.2,
            subquery_distinct_probability: 0.15,
            restrict_mixed_aggregates: true,
            join_config: JoinConfig::default(),
            cte_config: CteConfig::default(),
            cte_probability: 0.15,
            compound_probability: 0.15,
            compound_max_arms: 4,
            compound_order_by_probability: 0.7,
            compound_limit_probability: 0.3,
            compound_where_probability: 0.5,
            compound_operator_weights: CompoundOperatorWeights::default(),
            tableless_probability: 0.05,
            tableless_where_probability: 0.3,
            derived_table_probability: 0.1,
            // Off by default — the differential fuzzer's window_fuzzer
            // mode and any explicit window-function test should set
            // this themselves.
            window_function_probability: 0.0,
            window_frame_policy: WindowFramePolicy::CoercedOnly,
        }
    }
}

impl SelectConfig {
    /// Create config for simple queries (no optional clauses).
    pub fn simple() -> Self {
        Self {
            where_probability: 0.0,
            order_by_probability: 0.0,
            limit_probability: 0.0,
            require_order_by_with_limit: false,
            offset_probability: 0.0,
            group_by_probability: 0.0,
            having_probability: 0.0,
            distinct_probability: 0.0,
            subquery_order_by_probability: 0.0,
            subquery_group_by_probability: 0.0,
            subquery_distinct_probability: 0.0,
            cte_probability: 0.0,
            compound_probability: 0.0,
            ..Default::default()
        }
    }

    /// Create config with all optional clauses highly likely.
    pub fn complex() -> Self {
        Self {
            where_probability: 0.95,
            order_by_probability: 0.8,
            limit_probability: 0.7,
            require_order_by_with_limit: false,
            offset_probability: 0.5,
            group_by_probability: 0.5,
            having_probability: 0.6,
            distinct_probability: 0.3,
            order_by_column_weight: 5,
            order_by_expr_weight: 5,
            subquery_order_by_probability: 0.5,
            subquery_group_by_probability: 0.4,
            subquery_distinct_probability: 0.25,
            ..Default::default()
        }
    }
}

/// Weights for ORDER BY direction.
#[derive(Debug, Clone)]
pub struct OrderDirectionWeights {
    pub(crate) asc: u32,
    pub(crate) desc: u32,
    pub unspecified: u32,
}

impl Default for OrderDirectionWeights {
    fn default() -> Self {
        Self {
            asc: 40,
            desc: 40,
            unspecified: 20,
        }
    }
}

/// Weights for NULLS ordering.
#[derive(Debug, Clone)]
pub struct NullsOrderWeights {
    pub(crate) first: u32,
    pub(crate) last: u32,
    pub(crate) unspecified: u32,
}

impl Default for NullsOrderWeights {
    fn default() -> Self {
        Self {
            first: 10,
            last: 10,
            unspecified: 80,
        }
    }
}

/// Weights for compound SELECT operator selection (UNION/INTERSECT/EXCEPT).
#[derive(Debug, Clone)]
pub struct CompoundOperatorWeights {
    pub(crate) union: u32,
    pub(crate) union_all: u32,
    pub(crate) intersect: u32,
    pub(crate) except: u32,
}

impl Default for CompoundOperatorWeights {
    fn default() -> Self {
        Self {
            union: 30,
            union_all: 40,
            intersect: 15,
            except: 15,
        }
    }
}

// =============================================================================
// INSERT Configuration
// =============================================================================

/// Configuration for INSERT statement generation.
#[derive(Debug, Clone)]
pub struct InsertConfig {
    /// Minimum number of rows to insert.
    pub(crate) min_rows: usize,

    /// Maximum number of rows to insert.
    pub max_rows: usize,

    /// Probability of specifying all columns explicitly.
    pub(crate) explicit_columns_probability: f64,

    /// Probability of using DEFAULT for a nullable column.
    pub default_probability: f64,

    /// Probability of using INSERT OR REPLACE.
    pub or_replace_probability: f64,

    /// Probability of using INSERT OR IGNORE.
    pub or_ignore_probability: f64,

    /// Probability each cell in VALUES uses an expression instead of a literal.
    pub expression_value_probability: f64,

    /// Maximum expression nesting depth for VALUES expressions.
    pub(crate) expression_value_max_depth: usize,

    /// Probability of generating a CTE (WITH clause) for INSERT.
    pub cte_probability: f64,

    // Stubs (not yet implemented, probability 0.0)
    /// Probability of INSERT ... SELECT instead of VALUES.
    pub(crate) insert_select_probability: f64,

    /// Probability of ON CONFLICT clause.
    pub upsert_probability: f64,

    /// Probability of DEFAULT VALUES.
    pub(crate) default_values_probability: f64,

    /// Probability of RETURNING clause.
    pub(crate) returning_probability: f64,

    /// Probability that an upsert is `DO NOTHING` instead of `DO UPDATE`.
    pub upsert_do_nothing_probability: f64,

    /// Probability that a `DO UPDATE` assignment takes the value from
    /// `excluded` instead of a literal.
    pub(crate) upsert_excluded_probability: f64,

    /// Probability that a `DO UPDATE` has a WHERE clause.
    pub(crate) upsert_where_probability: f64,

    /// Maximum number of `DO UPDATE` assignments.
    pub(crate) upsert_max_set_clauses: usize,
}

impl Default for InsertConfig {
    fn default() -> Self {
        Self {
            min_rows: 1,
            max_rows: 5,
            explicit_columns_probability: 0.7,
            default_probability: 0.1,
            or_replace_probability: 0.0,
            or_ignore_probability: 0.0,
            expression_value_probability: 0.3,
            expression_value_max_depth: 2,
            cte_probability: 0.1,
            // Stubs
            insert_select_probability: 0.0,
            upsert_probability: 0.0,
            default_values_probability: 0.0,
            returning_probability: 0.0,
            upsert_do_nothing_probability: 0.3,
            upsert_excluded_probability: 0.6,
            upsert_where_probability: 0.3,
            upsert_max_set_clauses: 2,
        }
    }
}

impl InsertConfig {
    /// Create config for single-row inserts.
    pub fn single_row() -> Self {
        Self {
            min_rows: 1,
            max_rows: 1,
            ..Default::default()
        }
    }

    /// Create config for bulk inserts.
    pub fn bulk(max_rows: usize) -> Self {
        Self {
            min_rows: 1,
            max_rows,
            ..Default::default()
        }
    }
}

// =============================================================================
// UPDATE Configuration
// =============================================================================

/// Configuration for UPDATE statement generation.
#[derive(Debug, Clone)]
pub struct UpdateConfig {
    /// Minimum number of SET clauses.
    pub(crate) min_set_clauses: usize,

    /// Maximum number of SET clauses.
    pub(crate) max_set_clauses: usize,

    /// Probability of generating WHERE clause.
    pub(crate) where_probability: f64,

    /// Probability of using UPDATE OR REPLACE.
    pub or_replace_probability: f64,

    /// Probability of using UPDATE OR IGNORE.
    pub or_ignore_probability: f64,

    /// Probability of including a primary key column in SET clauses.
    pub primary_key_update_probability: f64,

    /// Probability each SET assignment uses an expression instead of a literal.
    pub expression_value_probability: f64,

    /// Maximum expression nesting depth for SET expressions.
    pub(crate) expression_value_max_depth: usize,

    /// Probability of generating a CTE (WITH clause) for UPDATE.
    pub(crate) cte_probability: f64,

    /// Probability of UPDATE ... FROM.
    pub from_probability: f64,

    /// Probability of RETURNING clause.
    pub returning_probability: f64,

    /// Probability of self-join (target table in FROM with alias).
    pub self_join_probability: f64,

    /// Probability of adding JOINs after the FROM table.
    pub join_in_from_probability: f64,

    /// Probability of using a subquery in FROM instead of a bare table.
    pub subquery_from_probability: f64,

    /// Probability of aliasing the target table (UPDATE t AS x).
    pub target_alias_probability: f64,

    /// Probability that a SET clause references a FROM-side column.
    pub from_set_reference_probability: f64,
}

impl Default for UpdateConfig {
    fn default() -> Self {
        Self {
            min_set_clauses: 1,
            max_set_clauses: 3,
            where_probability: 0.8,
            or_replace_probability: 0.0,
            or_ignore_probability: 0.0,
            primary_key_update_probability: 0.1,
            expression_value_probability: 0.4,
            expression_value_max_depth: 2,
            cte_probability: 0.1,
            from_probability: 0.15,
            returning_probability: 0.0,
            self_join_probability: 0.0,
            join_in_from_probability: 0.0,
            subquery_from_probability: 0.0,
            target_alias_probability: 0.0,
            from_set_reference_probability: 0.0,
        }
    }
}

// =============================================================================
// DELETE Configuration
// =============================================================================

/// Configuration for DELETE statement generation.
#[derive(Debug, Clone)]
pub struct DeleteConfig {
    /// Probability of generating WHERE clause (high by default to avoid deleting everything).
    pub(crate) where_probability: f64,

    /// Probability of generating LIMIT clause.
    pub limit_probability: f64,

    /// Maximum LIMIT value for DELETE.
    pub max_limit: u64,

    /// Probability of generating a CTE (WITH clause) for DELETE.
    pub(crate) cte_probability: f64,

    // Stubs (not yet implemented, probability 0.0)
    /// Probability of RETURNING clause.
    pub(crate) returning_probability: f64,
}

impl Default for DeleteConfig {
    fn default() -> Self {
        Self {
            where_probability: 0.95,
            limit_probability: 0.1,
            max_limit: 100,
            cte_probability: 0.1,
            // Stubs
            returning_probability: 0.0,
        }
    }
}

impl DeleteConfig {
    /// Create config that always has WHERE clause.
    pub fn safe() -> Self {
        Self {
            where_probability: 1.0,
            ..Default::default()
        }
    }
}

// =============================================================================
// ALTER TABLE Configuration
// =============================================================================

/// Configuration for ALTER TABLE statement generation.
#[derive(Debug, Clone)]
pub struct AlterTableConfig {
    /// Weights for ALTER TABLE actions.
    pub action_weights: AlterTableActionWeights,

    /// Probability of NOT NULL constraint when adding a column.
    pub not_null_probability: f64,
}

impl Default for AlterTableConfig {
    fn default() -> Self {
        Self {
            action_weights: AlterTableActionWeights::default(),
            not_null_probability: 0.3,
        }
    }
}

/// Weights for ALTER TABLE actions.
#[derive(Debug, Clone)]
pub struct AlterTableActionWeights {
    pub rename_table: u32,
    pub add_column: u32,
    pub drop_column: u32,
    pub rename_column: u32,
}

impl Default for AlterTableActionWeights {
    fn default() -> Self {
        Self {
            rename_table: 20,
            add_column: 40,
            drop_column: 20,
            rename_column: 20,
        }
    }
}

// =============================================================================
// CREATE TABLE Configuration
// =============================================================================

/// Configuration for CREATE TABLE statement generation.
#[derive(Debug, Clone)]
pub struct CreateTableConfig {
    /// Minimum number of columns (excluding the primary key).
    pub(crate) min_columns: usize,

    /// Maximum number of columns (excluding the primary key).
    pub(crate) max_columns: usize,

    /// Probability of NOT NULL constraint on a column.
    pub(crate) not_null_probability: f64,

    /// Probability of UNIQUE constraint on a column.
    pub(crate) unique_probability: f64,

    /// Probability of DEFAULT value on a column.
    pub(crate) default_probability: f64,

    /// Probability of IF NOT EXISTS clause.
    pub(crate) if_not_exists_probability: f64,

    /// Probability of CHECK constraint on a column.
    pub(crate) check_constraint_probability: f64,

    /// Probability of generating a STRICT table.
    pub strict_probability: f64,

    // Stubs (not yet implemented, probability 0.0)
    /// Probability of FOREIGN KEY.
    pub foreign_key_probability: f64,

    /// Probability of AUTOINCREMENT.
    pub autoincrement_probability: f64,

    /// Probability of generated column.
    pub generated_column_probability: f64,

    /// Probability of CREATE TABLE ... AS SELECT.
    pub(crate) as_select_probability: f64,

    /// Probability of an array column type (INTEGER[], REAL[], TEXT[]).
    /// Default 0.0 — only enabled for array fuzzer.
    pub(crate) array_column_probability: f64,
}

impl Default for CreateTableConfig {
    fn default() -> Self {
        Self {
            min_columns: 2,
            max_columns: 6,
            not_null_probability: 0.3,
            unique_probability: 0.15,
            default_probability: 0.2,
            if_not_exists_probability: 0.5,
            check_constraint_probability: 0.15,
            strict_probability: 0.2,
            // Stubs
            foreign_key_probability: 0.0,
            autoincrement_probability: 0.0,
            generated_column_probability: 0.15,
            as_select_probability: 0.0,
            array_column_probability: 0.0,
        }
    }
}

// =============================================================================
// DROP TABLE Configuration
// =============================================================================

/// Configuration for DROP TABLE statement generation.
#[derive(Debug, Clone)]
pub struct DropTableConfig {
    /// Probability of IF EXISTS clause.
    pub(crate) if_exists_probability: f64,
}

impl Default for DropTableConfig {
    fn default() -> Self {
        Self {
            if_exists_probability: 0.5,
        }
    }
}

// =============================================================================
// Foreign Key Configuration
// =============================================================================

/// Configuration for foreign keys, upserts that touch keys, and the values
/// that INSERT, UPDATE and DELETE use for key columns. The default turns all
/// of it off, so generation without foreign keys does not change.
/// `CreateTableConfig::foreign_key_probability` decides whether a CREATE
/// TABLE declares foreign keys at all.
#[derive(Debug, Clone)]
pub struct ForeignKeyConfig {
    /// Maximum number of foreign keys that one CREATE TABLE declares.
    pub max_per_table: usize,

    /// Probability that a single-column foreign key is a column REFERENCES
    /// clause instead of a table FOREIGN KEY constraint.
    pub column_constraint_probability: f64,

    /// Probability that the parent is the table being created.
    pub self_reference_probability: f64,

    /// Probability that a foreign key prefers a composite parent key when
    /// the parent has one.
    pub(crate) composite_key_probability: f64,

    /// Probability that a CREATE TABLE declares a composite UNIQUE
    /// constraint, so that composite parent keys exist.
    pub(crate) composite_unique_probability: f64,

    /// Probability that a reference to the parent's primary key omits the
    /// parent column list.
    pub(crate) omit_parent_columns_probability: f64,

    /// Probability that ON DELETE or ON UPDATE is omitted (NO ACTION).
    pub(crate) omit_action_probability: f64,

    /// Weights of the actions when ON DELETE or ON UPDATE is written.
    pub(crate) action_weights: FkActionWeights,

    /// Probability that a foreign key to a parent that already has a
    /// CASCADE child gets RESTRICT, and the reverse. Both actions on one
    /// parent test the order in which the engines apply them.
    pub restrict_cascade_pair_probability: f64,

    /// Probability of `DEFERRABLE INITIALLY DEFERRED`. Only the SQLite
    /// dialect uses it, because the PostgreSQL frontend rejects it.
    pub deferred_probability: f64,

    /// Probability that a child column has another type than its parent
    /// column (TEXT or REAL against INTEGER, and the reverse). Only the
    /// SQLite dialect uses it: in PostgreSQL a child column keeps the type
    /// family of its parent column.
    pub(crate) cross_type_probability: f64,

    /// Probability that a SET DEFAULT child column gets a DEFAULT that the
    /// parent key holds.
    pub(crate) set_default_parent_value_probability: f64,

    /// Probability that a CREATE TABLE creates again a dropped parent that a
    /// foreign key still references.
    pub recreate_parent_probability: f64,

    /// Probability that a value for a child column is a value the parent key
    /// is known to hold.
    pub(crate) parent_value_probability: f64,

    /// Probability that a value for a child column is NULL.
    pub(crate) null_value_probability: f64,

    /// Probability that a value for a key column (a parent key or a child
    /// column) comes from the small range `1..=max_key_value`, so that keys
    /// collide and parent writes hit referenced rows.
    pub key_value_probability: f64,

    /// The largest value of the small key range.
    pub max_key_value: i64,

    /// Probability that a key value is written in another form of the same
    /// number, such as '01', ' 1', '+1', '1.0' or 1.0 for 1, or 1 for '1' in
    /// a TEXT column, so that the affinity conversions of foreign key
    /// checks run. Only the SQLite dialect uses it.
    pub(crate) number_like_key_probability: f64,

    /// Probability that the WHERE clause of a DELETE or UPDATE compares a
    /// key column with a key value.
    pub key_where_probability: f64,

    /// Probability that a CREATE TRIGGER targets the parent or the child
    /// of a foreign key and its body writes to the other table of it (see
    /// `FkShape::TriggerOnKeyTable`). Only the SQLite dialect generates
    /// triggers.
    pub key_table_trigger_probability: f64,

    /// Whether CREATE TABLE and CREATE TRIGGER build a foreign key shape
    /// (`FkShape`) that the run must reach and the schema lacks. The schema
    /// is read again after DDL, so a shape that a DROP TABLE or ROLLBACK
    /// removed is built again.
    pub build_missing_shapes: bool,

    /// With `build_missing_shapes`, the factor by which the weight of the
    /// statement that builds a missing shape grows while it is missing.
    missing_shape_weight_factor: u32,
}

impl Default for ForeignKeyConfig {
    fn default() -> Self {
        Self {
            max_per_table: 0,
            column_constraint_probability: 0.0,
            self_reference_probability: 0.0,
            composite_key_probability: 0.0,
            composite_unique_probability: 0.0,
            omit_parent_columns_probability: 0.0,
            omit_action_probability: 0.0,
            action_weights: FkActionWeights::default(),
            restrict_cascade_pair_probability: 0.0,
            deferred_probability: 0.0,
            cross_type_probability: 0.0,
            set_default_parent_value_probability: 0.0,
            recreate_parent_probability: 0.0,
            parent_value_probability: 0.0,
            null_value_probability: 0.0,
            key_value_probability: 0.0,
            max_key_value: 0,
            number_like_key_probability: 0.0,
            key_where_probability: 0.0,
            key_table_trigger_probability: 0.0,
            build_missing_shapes: false,
            missing_shape_weight_factor: 1,
        }
    }
}

impl ForeignKeyConfig {
    /// Settings tuned for foreign key coverage: several foreign keys per
    /// table, all actions, and key values in a small range.
    fn enabled() -> Self {
        Self {
            max_per_table: 3,
            column_constraint_probability: 0.5,
            self_reference_probability: 0.15,
            composite_key_probability: 0.5,
            composite_unique_probability: 0.3,
            omit_parent_columns_probability: 0.2,
            omit_action_probability: 0.2,
            action_weights: FkActionWeights {
                no_action: 20,
                restrict: 25,
                set_null: 15,
                set_default: 15,
                cascade: 25,
            },
            restrict_cascade_pair_probability: 0.6,
            deferred_probability: 0.2,
            cross_type_probability: 0.15,
            set_default_parent_value_probability: 0.7,
            recreate_parent_probability: 0.5,
            parent_value_probability: 0.7,
            null_value_probability: 0.1,
            key_value_probability: 0.8,
            max_key_value: 8,
            number_like_key_probability: 0.15,
            key_where_probability: 0.6,
            key_table_trigger_probability: 0.7,
            build_missing_shapes: true,
            missing_shape_weight_factor: 4,
        }
    }
}

/// Weights of the foreign key actions.
#[derive(Debug, Clone)]
pub struct FkActionWeights {
    pub(crate) no_action: u32,
    pub(crate) restrict: u32,
    pub(crate) set_null: u32,
    pub(crate) set_default: u32,
    pub(crate) cascade: u32,
}

impl Default for FkActionWeights {
    fn default() -> Self {
        Self {
            no_action: 1,
            restrict: 1,
            set_null: 1,
            set_default: 1,
            cascade: 1,
        }
    }
}

// =============================================================================
// CREATE INDEX Configuration
// =============================================================================

/// Configuration for CREATE INDEX statement generation.
#[derive(Debug, Clone)]
pub struct CreateIndexConfig {
    /// Maximum number of columns in the index.
    pub(crate) max_columns: usize,

    /// Probability of UNIQUE index.
    pub(crate) unique_probability: f64,

    /// Probability of IF NOT EXISTS clause.
    pub(crate) if_not_exists_probability: f64,

    // Stubs (not yet implemented, probability 0.0)
    /// Probability of WHERE clause on index.
    pub(crate) partial_index_probability: f64,

    /// Probability of expression in index columns.
    pub(crate) expression_index_probability: f64,
}

impl Default for CreateIndexConfig {
    fn default() -> Self {
        Self {
            max_columns: 3,
            unique_probability: 0.2,
            if_not_exists_probability: 0.5,
            // Stubs
            partial_index_probability: 0.0,
            expression_index_probability: 0.0,
        }
    }
}

// =============================================================================
// DROP INDEX Configuration
// =============================================================================

/// Configuration for DROP INDEX statement generation.
#[derive(Debug, Clone)]
pub struct DropIndexConfig {
    /// Probability of IF EXISTS clause.
    pub(crate) if_exists_probability: f64,
}

impl Default for DropIndexConfig {
    fn default() -> Self {
        Self {
            if_exists_probability: 0.7,
        }
    }
}

// =============================================================================
// Trigger Configuration
// =============================================================================

/// Configuration for trigger generation.
#[derive(Debug, Clone)]
pub struct TriggerConfig {
    /// Minimum number of statements in trigger body.
    pub(crate) min_body_statements: usize,

    /// Maximum number of statements in trigger body.
    pub(crate) max_body_statements: usize,

    /// Probability of generating WHEN clause.
    pub when_probability: f64,

    /// Probability of using FOR EACH ROW.
    pub(crate) for_each_row_probability: f64,

    /// Probability of using IF NOT EXISTS.
    pub(crate) if_not_exists_probability: f64,

    /// Probability of using IF EXISTS in DROP TRIGGER.
    pub(crate) if_exists_probability: f64,

    /// Weights for trigger timing (BEFORE, AFTER, INSTEAD OF).
    pub timing_weights: TriggerTimingWeights,

    /// Weights for trigger events (INSERT, UPDATE, DELETE).
    pub event_weights: TriggerEventWeights,

    /// Weights for statement types in trigger body.
    pub body_stmt_weights: TriggerBodyStmtWeights,

    /// Probability of UPDATE OF specifying columns.
    pub(crate) update_of_columns_probability: f64,

    /// Maximum number of columns in UPDATE OF clause.
    pub(crate) max_update_of_columns: usize,

    /// Probability that a CREATE TRIGGER builds a trigger whose body fires
    /// itself again, alone or with another trigger (`RecursiveTrigger`).
    /// Zero by default.
    pub recursive_probability: f64,

    /// Probability that such a recursive trigger has no bound. With PRAGMA
    /// recursive_triggers ON, a statement that fires it fails with "too
    /// many levels of trigger recursion" after many levels, which is slow.
    pub unbounded_recursion_probability: f64,

    /// Probability that a DROP TRIGGER names an existing trigger. Zero by
    /// default: DROP TRIGGER names a made-up trigger.
    pub drop_existing_probability: f64,

    /// Probability that a statement in the body of an INSTEAD OF trigger
    /// on a view is `SELECT RAISE(IGNORE)` with a condition, which skips
    /// the rest of the body for some rows.
    pub(crate) raise_ignore_probability: f64,
}

impl Default for TriggerConfig {
    fn default() -> Self {
        Self {
            min_body_statements: 1,
            max_body_statements: 3,
            when_probability: 0.3,
            for_each_row_probability: 0.8,
            if_not_exists_probability: 0.5,
            if_exists_probability: 0.7,
            timing_weights: TriggerTimingWeights::default(),
            event_weights: TriggerEventWeights::default(),
            body_stmt_weights: TriggerBodyStmtWeights::default(),
            update_of_columns_probability: 0.3,
            max_update_of_columns: 3,
            recursive_probability: 0.0,
            unbounded_recursion_probability: 0.0,
            drop_existing_probability: 0.0,
            raise_ignore_probability: 0.15,
        }
    }
}

/// Weights for trigger timing.
#[derive(Debug, Clone)]
pub struct TriggerTimingWeights {
    pub before: u32,
    pub after: u32,
    pub instead_of: u32,
}

impl Default for TriggerTimingWeights {
    fn default() -> Self {
        Self {
            before: 40,
            after: 50,
            instead_of: 10,
        }
    }
}

/// Weights for trigger events.
#[derive(Debug, Clone)]
pub struct TriggerEventWeights {
    pub insert: u32,
    pub update: u32,
    pub delete: u32,
}

impl Default for TriggerEventWeights {
    fn default() -> Self {
        Self {
            insert: 35,
            update: 35,
            delete: 30,
        }
    }
}

/// Weights for statement types in trigger body.
#[derive(Debug, Clone)]
pub struct TriggerBodyStmtWeights {
    pub insert: u32,
    pub update: u32,
    pub delete: u32,
    pub select: u32,
}

impl Default for TriggerBodyStmtWeights {
    fn default() -> Self {
        Self {
            insert: 30,
            update: 25,
            delete: 20,
            select: 25,
        }
    }
}

// =============================================================================
// View Configuration
// =============================================================================

/// Configuration for CREATE VIEW, DROP VIEW, and the INSERT, UPDATE and
/// DELETE statements that write a view. It has an effect only when the
/// statement weights create views (`StmtWeights::create_view`), or when the
/// schema already has views.
#[derive(Debug, Clone)]
pub struct ViewConfig {
    /// Probability that a CREATE VIEW reads a join of two tables.
    pub(crate) join_probability: f64,

    /// Probability that a CREATE VIEW reads another view.
    pub(crate) view_source_probability: f64,

    /// Probability that a CREATE VIEW has a WHERE clause.
    pub(crate) where_probability: f64,

    /// Probability that a CREATE VIEW names its columns after the view
    /// name, instead of with aliases in the query.
    pub(crate) column_list_probability: f64,

    /// Probability that the first result column of a CREATE VIEW is the
    /// primary key of the first table it reads, so that a trigger of the
    /// view can find the row of the table that a row of the view shows.
    pub(crate) key_column_probability: f64,

    /// The most result columns of a CREATE VIEW besides that key.
    pub(crate) max_columns: usize,

    /// Probability that a result column of a CREATE VIEW is an expression
    /// of a column instead of the column.
    pub(crate) expression_column_probability: f64,

    /// Probability of CREATE TEMP VIEW.
    pub(crate) temporary_probability: f64,

    /// Probability of IF NOT EXISTS in CREATE VIEW.
    pub(crate) if_not_exists_probability: f64,

    /// Probability of IF EXISTS in DROP VIEW.
    pub(crate) if_exists_probability: f64,

    /// Probability that an INSERT, UPDATE or DELETE writes a view instead
    /// of a table, when the schema has a view.
    pub write_probability: f64,

    /// Probability that a write of a view is a statement that an INSTEAD OF
    /// trigger of the view serves, when a view has such a trigger.
    /// Otherwise the write picks any view, and a statement that no trigger
    /// serves fails.
    pub(crate) triggered_write_probability: f64,

    /// Probability that an INSERT into a view takes its rows from a SELECT.
    pub(crate) insert_select_probability: f64,

    /// Probability of a RETURNING clause on a write of a view.
    pub(crate) returning_probability: f64,

    /// Probability of an OR conflict clause on a write of a view. The
    /// clause replaces the conflict clauses of the statements in the
    /// triggers that the write fires.
    pub(crate) conflict_probability: f64,
}

impl Default for ViewConfig {
    fn default() -> Self {
        Self {
            join_probability: 0.3,
            view_source_probability: 0.1,
            where_probability: 0.4,
            column_list_probability: 0.3,
            key_column_probability: 0.8,
            max_columns: 4,
            expression_column_probability: 0.2,
            temporary_probability: 0.1,
            if_not_exists_probability: 0.2,
            if_exists_probability: 0.5,
            write_probability: 0.0,
            triggered_write_probability: 0.8,
            insert_select_probability: 0.2,
            returning_probability: 0.2,
            conflict_probability: 0.15,
        }
    }
}

// =============================================================================
// Identifier Configuration
// =============================================================================

/// Configuration for identifier generation.
#[derive(Debug, Clone)]
pub struct IdentifierConfig {
    /// Whether to generate table aliases.
    pub(crate) generate_table_aliases: bool,

    /// Whether to generate column aliases.
    pub(crate) generate_column_aliases: bool,

    /// Prefix for generated table aliases.
    pub(crate) table_alias_prefix: String,

    /// Prefix for generated column aliases.
    pub column_alias_prefix: String,

    /// Prefix for generated expression aliases.
    pub(crate) expr_alias_prefix: String,

    /// Maximum length for generated identifiers.
    pub max_identifier_length: usize,

    /// Range for alias suffix numbers (e.g., t0-t999 with range 1000).
    pub(crate) alias_suffix_range: usize,

    /// Range for generated name suffix numbers (e.g., trg_users_0 to trg_users_9999 with range 10000).
    pub(crate) name_suffix_range: usize,
}

impl Default for IdentifierConfig {
    fn default() -> Self {
        Self {
            generate_table_aliases: true,
            generate_column_aliases: true,
            table_alias_prefix: "t".to_string(),
            column_alias_prefix: "col".to_string(),
            expr_alias_prefix: "expr".to_string(),
            max_identifier_length: 64,
            alias_suffix_range: 1000,
            name_suffix_range: 10000,
        }
    }
}

impl IdentifierConfig {
    /// Create config with no aliases.
    pub fn no_aliases() -> Self {
        Self {
            generate_table_aliases: false,
            generate_column_aliases: false,
            ..Default::default()
        }
    }
}

// =============================================================================
// Expression Configuration
// =============================================================================

/// Configuration for expression generation.
#[derive(Debug, Clone)]
pub struct ExprConfig {
    /// Probability of negating IS NULL expressions (IS NOT NULL).
    pub(crate) is_null_negation_probability: f64,

    /// Probability of negating BETWEEN expressions (NOT BETWEEN).
    pub(crate) between_negation_probability: f64,

    /// Probability of negating IN expressions (NOT IN).
    pub(crate) in_list_negation_probability: f64,

    /// Probability of negating IN subquery expressions (NOT IN (SELECT ...)).
    pub in_subquery_negation_probability: f64,

    /// Probability of negating EXISTS expressions (NOT EXISTS).
    pub exists_negation_probability: f64,

    /// Probability of generating ELSE clause in CASE expressions.
    pub(crate) case_else_probability: f64,

    /// Minimum number of WHEN clauses in CASE expression.
    pub(crate) case_min_branches: usize,

    /// Maximum depth for compound conditions (AND/OR nesting).
    pub max_compound_condition_depth: usize,

    /// Weights for binary operator categories (comparison, logical, arithmetic).
    pub binop_category_weights: BinOpCategoryWeights,

    /// Weights for compound condition operators (AND vs OR).
    pub compound_op_weights: CompoundOpWeights,

    /// Probability that a WHERE condition compares indexed columns with
    /// literals (`col = lit AND col2 > lit`, BETWEEN, IN list, IS NULL)
    /// instead of being a random expression, so that index seeks are tested.
    pub(crate) indexed_column_condition_probability: f64,

    /// Probability that a LIKE expression has an ESCAPE clause.
    pub(crate) like_escape_probability: f64,

    /// Probability that a LIKE or GLOB expression compares a column in scope
    /// with a pattern built from a value stored in that column, instead of
    /// comparing two random expressions.
    pub(crate) pattern_from_column_probability: f64,

    /// Probability that an aggregate call is `COUNT(*)` instead of an
    /// aggregate function over a column.
    pub(crate) count_star_probability: f64,

    /// Probability of COUNT(DISTINCT ...).
    pub aggregate_distinct_probability: f64,

    /// Probability of aggregate FILTER clause.
    pub aggregate_filter_probability: f64,
    pub aggregate_order_by_probability: f64,
}

impl Default for ExprConfig {
    fn default() -> Self {
        Self {
            is_null_negation_probability: 0.5,
            between_negation_probability: 0.3,
            in_list_negation_probability: 0.3,
            in_subquery_negation_probability: 0.3,
            exists_negation_probability: 0.3,
            case_else_probability: 0.5,
            case_min_branches: 1,
            max_compound_condition_depth: 3,
            binop_category_weights: BinOpCategoryWeights::default(),
            compound_op_weights: CompoundOpWeights::default(),
            indexed_column_condition_probability: 0.25,
            like_escape_probability: 0.25,
            pattern_from_column_probability: 0.7,
            count_star_probability: 0.25,
            aggregate_distinct_probability: 0.2,
            aggregate_filter_probability: 0.3,
            aggregate_order_by_probability: 0.3,
        }
    }
}

impl ExprConfig {
    /// Create config that never negates expressions.
    pub fn no_negation() -> Self {
        Self {
            is_null_negation_probability: 0.0,
            between_negation_probability: 0.0,
            in_list_negation_probability: 0.0,
            ..Default::default()
        }
    }

    /// Create config that always negates expressions.
    pub fn always_negate() -> Self {
        Self {
            is_null_negation_probability: 1.0,
            between_negation_probability: 1.0,
            in_list_negation_probability: 1.0,
            ..Default::default()
        }
    }
}

/// Weights for binary operator categories.
#[derive(Debug, Clone)]
pub struct BinOpCategoryWeights {
    pub(crate) comparison: u32,
    pub(crate) logical: u32,
    pub arithmetic: u32,
    /// `||`, LIKE and GLOB; `BinOpWeights` picks among them.
    pub(crate) string: u32,
    /// `&`, `|`, `<<` and `>>`; `BinOpWeights` picks among them.
    pub bitwise: u32,
    pub(crate) array: u32,
}

impl Default for BinOpCategoryWeights {
    fn default() -> Self {
        Self {
            comparison: 40,
            logical: 30,
            arithmetic: 30,
            string: 15,
            bitwise: 6,
            array: 0,
        }
    }
}

impl BinOpCategoryWeights {
    /// Create weights for comparison-only operations.
    pub fn comparison_only() -> Self {
        Self {
            comparison: 100,
            logical: 0,
            arithmetic: 0,
            string: 0,
            bitwise: 0,
            array: 0,
        }
    }
}

/// Weights for compound condition operators (AND/OR).
#[derive(Debug, Clone)]
pub struct CompoundOpWeights {
    pub and: u32,
    pub or: u32,
}

impl Default for CompoundOpWeights {
    fn default() -> Self {
        Self { and: 60, or: 40 }
    }
}

// =============================================================================
// Function Configuration
// =============================================================================

/// Configuration for function call generation.
#[derive(Debug, Clone)]
pub struct FunctionConfig {
    /// Available scalar functions with their weights. A weight of 0 disables a function.
    function_weights: Vec<(&'static FunctionDef, u32)>,
    /// Available aggregate functions with their weights.
    pub aggregate_function_weights: Vec<(&'static FunctionDef, u32)>,
    /// Whether to only use deterministic functions.
    deterministic_only: bool,
    pub allow_order_dependent_aggregates: bool,
    /// Category weights for selecting function categories.
    pub category_weights: FunctionCategoryWeights,
}

impl Default for FunctionConfig {
    fn default() -> Self {
        Self {
            function_weights: SCALAR_FUNCTIONS
                .iter()
                .map(|f| {
                    // Array functions are disabled by default (Turso-only, not in SQLite)
                    let weight = if f.category == FunctionCategory::Array {
                        0
                    } else {
                        10
                    };
                    (f, weight)
                })
                .collect(),
            aggregate_function_weights: default_aggregate_function_weights(),
            deterministic_only: false,
            allow_order_dependent_aggregates: true,
            category_weights: FunctionCategoryWeights::default(),
        }
    }
}

impl FunctionConfig {
    /// Create a config with only math functions.
    pub fn math_only() -> Self {
        Self {
            function_weights: SCALAR_FUNCTIONS
                .iter()
                .map(|f| {
                    let weight = if f.category == FunctionCategory::Math {
                        10
                    } else {
                        0
                    };
                    (f, weight)
                })
                .collect(),
            aggregate_function_weights: default_aggregate_function_weights(),
            deterministic_only: false,
            allow_order_dependent_aggregates: true,
            category_weights: FunctionCategoryWeights::default(),
        }
    }

    /// Create a config with only string functions.
    pub fn string_only() -> Self {
        Self {
            function_weights: SCALAR_FUNCTIONS
                .iter()
                .map(|f| {
                    let weight = if f.category == FunctionCategory::String {
                        10
                    } else {
                        0
                    };
                    (f, weight)
                })
                .collect(),
            aggregate_function_weights: default_aggregate_function_weights(),
            deterministic_only: false,
            allow_order_dependent_aggregates: true,
            category_weights: FunctionCategoryWeights::default(),
        }
    }

    /// Create a config with only deterministic functions.
    ///
    /// Array functions are excluded by default (Turso-only, not in SQLite).
    pub fn deterministic() -> Self {
        Self {
            function_weights: SCALAR_FUNCTIONS
                .iter()
                .map(|f| {
                    let weight = if !f.is_deterministic || f.category == FunctionCategory::Array {
                        0
                    } else {
                        10
                    };
                    (f, weight)
                })
                .collect(),
            aggregate_function_weights: default_aggregate_function_weights(),
            deterministic_only: true,
            allow_order_dependent_aggregates: true,
            category_weights: FunctionCategoryWeights::default(),
        }
    }

    pub fn without_order_dependent_aggregates(mut self) -> Self {
        self.allow_order_dependent_aggregates = false;
        self
    }

    /// Disable specific functions by name (sets their weight to 0).
    pub fn disable(mut self, names: &[&str]) -> Self {
        let all_weights = self
            .function_weights
            .iter_mut()
            .chain(&mut self.aggregate_function_weights);
        for (f, w) in all_weights {
            if names.contains(&f.name) {
                *w = 0;
            }
        }
        self
    }

    /// Enable all functions in a category (sets their weight to 10).
    fn enable_category(mut self, category: FunctionCategory) -> Self {
        let all_weights = self
            .function_weights
            .iter_mut()
            .chain(&mut self.aggregate_function_weights);
        for (f, w) in all_weights {
            if f.category == category {
                *w = 10;
            }
        }
        self
    }

    /// Select a function based on weights.
    pub(crate) fn select_function(
        &self,
        ctx: &mut Context,
    ) -> Result<&'static FunctionDef, GenError> {
        let eligible: Vec<_> = self
            .function_weights
            .iter()
            .filter(|(f, w)| *w > 0 && (!self.deterministic_only || f.is_deterministic))
            .collect();
        choose_weighted_function(
            ctx,
            &eligible,
            "function_call",
            "no functions configured or all have zero weight",
        )
    }

    /// Select an aggregate function based on weights.
    pub(crate) fn select_aggregate_function(
        &self,
        ctx: &mut Context,
    ) -> Result<&'static FunctionDef, GenError> {
        let eligible: Vec<_> = self
            .aggregate_function_weights
            .iter()
            .filter(|(f, w)| {
                *w > 0
                    && (!self.deterministic_only || f.is_deterministic)
                    && (self.allow_order_dependent_aggregates
                        || !aggregate_result_depends_on_input_order(f.name))
            })
            .collect();
        choose_weighted_function(
            ctx,
            &eligible,
            "aggregate_function_call",
            "no aggregate functions configured or all have zero weight",
        )
    }
}

fn choose_weighted_function(
    ctx: &mut Context,
    eligible: &[&(&'static FunctionDef, u32)],
    scope: &str,
    empty_reason: &str,
) -> Result<&'static FunctionDef, GenError> {
    if eligible.is_empty() {
        return Err(GenError::exhausted(scope, empty_reason));
    }

    let weights: Vec<u32> = eligible.iter().map(|(_, w)| *w).collect();
    let idx = ctx
        .weighted_index(&weights)
        .ok_or_else(|| GenError::exhausted(scope, "all functions have zero weight"))?;

    Ok(eligible[idx].0)
}

/// Give each SQLite aggregate the same starting weight. Array aggregates stay
/// disabled because SQLite does not support them.
fn default_aggregate_function_weights() -> Vec<(&'static FunctionDef, u32)> {
    AGGREGATE_FUNCTIONS
        .iter()
        .map(|function| {
            let weight = if function.category == FunctionCategory::Array {
                0
            } else {
                10
            };
            (function, weight)
        })
        .collect()
}

/// Weights for function categories.
#[derive(Debug, Clone)]
pub struct FunctionCategoryWeights {
    pub math: u32,
    pub string: u32,
    pub type_fn: u32,
    pub null_fn: u32,
    pub blob: u32,
    pub misc: u32,
}

impl Default for FunctionCategoryWeights {
    fn default() -> Self {
        Self {
            math: 25,
            string: 30,
            type_fn: 10,
            null_fn: 20,
            blob: 5,
            misc: 10,
        }
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_policy() {
        let policy = Policy::default();
        assert_eq!(policy.max_expr_depth, 6);
        assert_eq!(policy.max_subquery_depth, 3);
        assert!(policy.generate_aliases());
    }

    #[test]
    fn test_stmt_weights_enabled() {
        let weights = StmtWeights::default();
        let enabled: Vec<_> = weights.enabled().collect();
        assert!(!enabled.is_empty());
        assert!(enabled.iter().any(|(k, _)| *k == StmtKind::Select));
    }

    #[test]
    fn test_stmt_weights_dml_only() {
        let weights = StmtWeights::dml_only();
        assert!(weights.select > 0);
        assert!(weights.insert > 0);
        assert_eq!(weights.create_table, 0);
        assert_eq!(weights.begin, 0);
    }

    #[test]
    fn test_expr_weights_simple() {
        let weights = ExprWeights::simple();
        assert!(weights.column_ref > 0);
        assert!(weights.literal > 0);
        assert_eq!(weights.binary_op, 0);
        assert_eq!(weights.subquery, 0);
    }

    #[test]
    fn test_policy_builder() {
        let policy = Policy::default()
            .with_max_expr_depth(2)
            .with_null_probability(0.1)
            .without_aliases();

        assert_eq!(policy.max_expr_depth, 2);
        assert!((policy.null_probability() - 0.1).abs() < f64::EPSILON);
        assert!(!policy.generate_aliases());
    }

    #[test]
    fn test_literal_config() {
        let config = LiteralConfig::small_integers();
        assert_eq!(config.int_min, -100);
        assert_eq!(config.int_max, 100);
    }

    #[test]
    fn test_select_config() {
        let config = SelectConfig::simple();
        assert_eq!(config.where_probability, 0.0);
        assert_eq!(config.order_by_probability, 0.0);
        assert!(!config.require_order_by_with_limit);

        let complex = SelectConfig::complex();
        assert!(complex.where_probability > 0.5);
        assert!(!complex.require_order_by_with_limit);
    }

    #[test]
    fn test_insert_config() {
        let config = InsertConfig::single_row();
        assert_eq!(config.min_rows, 1);
        assert_eq!(config.max_rows, 1);

        let bulk = InsertConfig::bulk(100);
        assert_eq!(bulk.max_rows, 100);
    }

    #[test]
    fn test_delete_config() {
        let config = DeleteConfig::safe();
        assert_eq!(config.where_probability, 1.0);
    }

    #[test]
    fn test_identifier_config() {
        let config = IdentifierConfig::no_aliases();
        assert!(!config.generate_table_aliases);
        assert!(!config.generate_column_aliases);
    }

    #[test]
    fn test_granular_policy_construction() {
        let policy = Policy::default()
            .with_literal_config(LiteralConfig::small_integers())
            .with_select_config(SelectConfig::complex())
            .with_insert_config(InsertConfig::single_row())
            .with_delete_config(DeleteConfig::safe())
            .with_binop_weights(BinOpWeights::comparison_only());

        assert_eq!(policy.literal_config.int_min, -100);
        assert!(policy.select_config.where_probability > 0.5);
        assert_eq!(policy.insert_config.max_rows, 1);
        assert_eq!(policy.delete_config.where_probability, 1.0);
        assert_eq!(policy.binop_weights.add, 0);
    }

    #[test]
    fn test_expr_config() {
        let config = ExprConfig::default();
        assert!((config.is_null_negation_probability - 0.5).abs() < f64::EPSILON);
        assert!((config.case_else_probability - 0.5).abs() < f64::EPSILON);
        assert_eq!(config.case_min_branches, 1);

        let no_neg = ExprConfig::no_negation();
        assert_eq!(no_neg.is_null_negation_probability, 0.0);
        assert_eq!(no_neg.between_negation_probability, 0.0);
        assert_eq!(no_neg.in_list_negation_probability, 0.0);

        let always_neg = ExprConfig::always_negate();
        assert_eq!(always_neg.is_null_negation_probability, 1.0);
        assert_eq!(always_neg.between_negation_probability, 1.0);
        assert_eq!(always_neg.in_list_negation_probability, 1.0);
    }

    #[test]
    fn test_binop_category_weights() {
        let weights = BinOpCategoryWeights::default();
        assert!(weights.comparison > 0);
        assert!(weights.logical > 0);
        assert!(weights.arithmetic > 0);

        let comp_only = BinOpCategoryWeights::comparison_only();
        assert_eq!(comp_only.comparison, 100);
        assert_eq!(comp_only.logical, 0);
        assert_eq!(comp_only.arithmetic, 0);
    }
}
