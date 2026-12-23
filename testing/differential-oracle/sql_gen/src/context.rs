//! Generation context with RNG and coverage.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use anarchist_readable_name_generator_lib::readable_name_custom;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::ast::{Literal, Stmt};
use crate::known_gap::KnownGap;
use crate::schema::Table;
use crate::trace::{Coverage, ExprKind, Origin, OriginPath, StmtKind};

/// A table in the current query scope, with its qualifier for column references.
#[derive(Debug, Clone)]
pub struct ScopedTable {
    pub table: Table,
    /// The qualifier used to prefix column references: either an alias (e.g. "t0")
    /// or the table name when no alias is assigned.
    pub(crate) qualifier: String,
}

/// The transaction state that the statements generated so far leave the
/// connection in. The generator reads it so that every transaction statement
/// it emits is valid: no COMMIT without a transaction, no BEGIN inside one, and
/// no RELEASE or ROLLBACK TO of a savepoint that does not exist.
#[derive(Debug, Clone, Default)]
pub struct TransactionState {
    open: bool,
    /// Whether SAVEPOINT, not BEGIN, opened the transaction. Then releasing
    /// the outermost savepoint commits the transaction.
    opened_by_savepoint: bool,
    /// The open savepoints, outermost first.
    savepoints: Vec<OpenSavepoint>,
    /// The number used in the next savepoint name, so that names are unique.
    next_savepoint_number: usize,
    /// Whether `PRAGMA defer_foreign_keys` can be ON. The engines turn it off
    /// when a transaction ends, and also after a statement in autocommit
    /// mode, which this state does not see. So outside a transaction the
    /// value can be ON when the engines have it OFF. In a transaction, only
    /// a generated PRAGMA changes it. A COMMIT or RELEASE that fails leaves
    /// the transaction and the pragma as they were, though `apply` took the
    /// statement as the end of the transaction; [`Self::set_open`] then sets
    /// the value to ON.
    defers_foreign_keys: bool,
}

/// A savepoint that the transaction has open.
#[derive(Debug, Clone)]
pub(crate) struct OpenSavepoint {
    pub(crate) name: String,
    /// Whether `PRAGMA defer_foreign_keys` could be ON when the savepoint
    /// started (see [`KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite`]).
    pub(crate) started_while_deferring: bool,
}

impl TransactionState {
    pub(crate) fn is_open(&self) -> bool {
        self.open
    }

    pub(crate) fn savepoints(&self) -> &[OpenSavepoint] {
        &self.savepoints
    }

    pub(crate) fn defers_foreign_keys(&self) -> bool {
        self.defers_foreign_keys
    }

    /// A savepoint name that no earlier SAVEPOINT used.
    pub fn new_savepoint_name(&mut self) -> String {
        let name = format!("sp{}", self.next_savepoint_number);
        self.next_savepoint_number += 1;
        name
    }

    /// Update the state for a generated statement, assuming it succeeds.
    pub fn apply(&mut self, stmt: &Stmt) {
        match stmt {
            Stmt::Begin => {
                self.open = true;
                self.opened_by_savepoint = false;
            }
            Stmt::Commit | Stmt::Rollback(None) => self.close(),
            Stmt::Rollback(Some(name)) => {
                // ROLLBACK TO keeps the named savepoint open and removes the
                // newer ones. It does not change PRAGMA defer_foreign_keys.
                if let Some(position) = self.savepoints.iter().rposition(|s| s.name == *name) {
                    self.savepoints.truncate(position + 1);
                }
            }
            Stmt::Savepoint(name) => {
                if !self.open {
                    self.open = true;
                    self.opened_by_savepoint = true;
                }
                self.savepoints.push(OpenSavepoint {
                    name: name.clone(),
                    started_while_deferring: self.defers_foreign_keys,
                });
            }
            Stmt::Release(name) => {
                if let Some(position) = self.savepoints.iter().rposition(|s| s.name == *name) {
                    self.savepoints.truncate(position);
                }
                if self.savepoints.is_empty() && self.opened_by_savepoint {
                    self.close();
                }
            }
            Stmt::PragmaDeferForeignKeys(Some(on)) => self.defers_foreign_keys = *on,
            _ => {}
        }
    }

    /// Set whether the connection has a transaction open. A statement can end
    /// a transaction without a generated COMMIT or ROLLBACK, for example
    /// through a conflict resolved with ROLLBACK, so a caller that executes
    /// the statements calls this before generating each one.
    pub fn set_open(&mut self, open: bool) {
        if !open {
            self.close();
        } else if !self.open {
            // A COMMIT or RELEASE failed, for example on deferred foreign key
            // violations. The engines kept the transaction, and the pragma
            // can still be ON.
            self.open = true;
            self.opened_by_savepoint = false;
            self.defers_foreign_keys = true;
        }
    }

    fn close(&mut self) {
        if self.open {
            self.defers_foreign_keys = false;
        }
        self.open = false;
        self.opened_by_savepoint = false;
        self.savepoints.clear();
    }
}

/// Context for SQL generation.
///
/// The context holds the RNG, coverage tracker, and current
/// scope information. It is passed to all generation functions.
pub struct Context {
    rng: StdRng,
    coverage: Coverage,
    origin_stack: OriginPath,
    depth: usize,
    subquery_depth: usize,
    /// Stack of table scope frames. Each frame contains the tables visible
    /// in the current SELECT/UPDATE/DELETE. Subqueries push a new frame.
    table_scope: Vec<Vec<ScopedTable>>,
    /// Counter for generating unique table aliases (t0, t1, t2, ...).
    alias_counter: usize,
    generated_correlated_subquery: bool,
    /// A subquery expression (scalar, EXISTS or IN) was generated since the
    /// last `take_generated_expression_subquery`.
    generated_expression_subquery: bool,
    transaction: TransactionState,
    /// The most recent literals that INSERT values and UPDATE SET clauses
    /// wrote to each column, keyed by table name and column name, newest
    /// last, at most `STORED_LITERALS_PER_COLUMN` per column. A condition that
    /// compares a column with one of them can match existing rows.
    stored_literals: HashMap<(String, String), VecDeque<Literal>>,
    /// The qualified names of the tables that an INSERT in a generated
    /// trigger body writes. Such a body keeps its column list when the table
    /// is dropped and created again with other columns.
    trigger_insert_targets: HashSet<String>,
    /// Whether the generator writes the body of a trigger now. The body
    /// runs later, maybe in a transaction and for many rows of a statement.
    writes_trigger_body: bool,
    /// The declared type name of each column, such as `smallint` or
    /// `varchar(8)`, keyed by qualified table name and column name. The schema
    /// keeps only the type family, so value generation reads the range or
    /// length limit of a column from here.
    column_type_names: HashMap<(String, String), String>,
    /// How often avoiding each known gap changed what the generator wrote,
    /// so that a run shows what each avoidance costs in coverage.
    avoided_gaps: BTreeMap<KnownGap, usize>,
}

/// How many stored literals the context keeps for each column.
const STORED_LITERALS_PER_COLUMN: usize = 16;

impl Context {
    /// Create a new context with a random seed.
    pub fn new() -> Self {
        Self::new_with_seed(rand::rng().random())
    }

    /// Create a new context with a specific seed.
    pub fn new_with_seed(seed: u64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            coverage: Coverage::new(),
            origin_stack: OriginPath::new(),
            depth: 0,
            subquery_depth: 0,
            table_scope: Vec::new(),
            alias_counter: 0,
            generated_correlated_subquery: false,
            generated_expression_subquery: false,
            trigger_insert_targets: HashSet::new(),
            writes_trigger_body: false,
            transaction: TransactionState::default(),
            stored_literals: HashMap::new(),
            column_type_names: HashMap::new(),
            avoided_gaps: BTreeMap::new(),
        }
    }

    /// Get the current scope as a string.
    pub(crate) fn current_scope(&self) -> &str {
        // Return a static string based on current origin
        match self.origin_stack.current() {
            Origin::Root => "root",
            Origin::Select => "select",
            Origin::From => "from",
            Origin::Where => "where",
            Origin::GroupBy => "group_by",
            Origin::Having => "having",
            Origin::OrderBy => "order_by",
            Origin::Limit => "limit",
            Origin::Insert => "insert",
            Origin::InsertValues => "insert_values",
            Origin::Update => "update",
            Origin::UpdateSet => "update_set",
            Origin::Delete => "delete",
            Origin::AlterTable => "alter_table",
            Origin::AlterTableAction => "alter_table_action",
            Origin::Subquery => "subquery",
            Origin::CaseWhen => "case_when",
            Origin::CaseThen => "case_then",
            Origin::CaseElse => "case_else",
            Origin::FunctionArg => "function_arg",
            Origin::BinaryOpLeft => "binary_op_left",
            Origin::BinaryOpRight => "binary_op_right",
            Origin::CreateTrigger => "create_trigger",
            Origin::TriggerWhen => "trigger_when",
            Origin::TriggerBody => "trigger_body",
            Origin::Join => "join",
            Origin::LeftJoin => "left_join",
            Origin::RightJoin => "right_join",
            Origin::FullJoin => "full_join",
            Origin::CrossJoin => "cross_join",
            Origin::CommaJoin => "comma_join",
            Origin::CountStar => "count_star",
            Origin::NaturalJoin => "natural_join",
            Origin::ParenthesizedJoin => "parenthesized_join",
            Origin::CompoundUnion => "compound_union",
            Origin::CompoundUnionAll => "compound_union_all",
            Origin::CompoundIntersect => "compound_intersect",
            Origin::CompoundExcept => "compound_except",
            Origin::Cte => "cte",
            Origin::RecursiveCte => "recursive_cte",
            Origin::DerivedTable => "derived_table",
            Origin::InsertSelect => "insert_select",
            Origin::Upsert => "upsert",
            Origin::InsertDefaultValues => "insert_default_values",
            Origin::InsertReturning => "insert_returning",
            Origin::UpdateFrom => "update_from",
            Origin::UpdateReturning => "update_returning",
            Origin::DeleteReturning => "delete_returning",
            Origin::AggregateDistinct => "aggregate_distinct",
            Origin::AggregateFilter => "aggregate_filter",
            Origin::CheckConstraint => "check_constraint",
            Origin::ForeignKey => "foreign_key",
            Origin::Autoincrement => "autoincrement",
            Origin::GeneratedColumn => "generated_column",
            Origin::CreateTableAsSelect => "create_table_as_select",
            Origin::PartialIndex => "partial_index",
            Origin::ExpressionIndex => "expression_index",
            Origin::LikeEscape => "like_escape",
        }
    }

    /// Get the current origin path.
    pub fn current_origin_path(&self) -> &OriginPath {
        &self.origin_stack
    }

    /// Get the current expression depth.
    pub fn depth(&self) -> usize {
        self.depth
    }

    /// Get the current subquery depth.
    pub(crate) fn subquery_depth(&self) -> usize {
        self.subquery_depth
    }

    /// Record an expression kind (automatically tracked by origin).
    pub(crate) fn record(&mut self, kind: ExprKind) {
        self.coverage.record_expr(&self.origin_stack, kind);
    }

    /// Record a statement kind.
    pub(crate) fn record_stmt(&mut self, kind: StmtKind) {
        self.coverage.record_stmt(kind);
    }

    /// Run the closure under the given scope. Should only be used for generation
    pub(crate) fn scope<T>(&mut self, origin: Origin, func: impl FnOnce(&mut Self) -> T) -> T {
        self.enter_scope(origin);
        let t = func(self);
        self.exit_scope();
        t
    }

    /// Enter a named scope.
    fn enter_scope(&mut self, origin: Origin) {
        self.origin_stack.push(origin);
        self.depth += 1;
        self.coverage.record_scope(&self.origin_stack);

        if matches!(origin, Origin::Subquery) {
            self.subquery_depth += 1;
        }
    }

    /// Exit the current scope.
    fn exit_scope(&mut self) {
        let origin = self.origin_stack.current();
        if matches!(origin, Origin::Subquery) {
            self.subquery_depth = self.subquery_depth.saturating_sub(1);
        }

        self.origin_stack.pop();
        self.depth = self.depth.saturating_sub(1);
    }

    // =========================================================================
    // Table scope methods
    // =========================================================================

    /// Run `func` inside a new table scope frame. The frame is pushed before
    /// and popped after, ensuring balanced scoping even if `func` returns early.
    ///
    /// `tables` is an iterator of `(Table, Option<String>)` pairs that are
    /// pushed into the new frame before `func` runs. Pass `[]` for an empty frame.
    pub(crate) fn with_table_scope<T>(
        &mut self,
        tables: impl IntoIterator<Item = (Table, Option<String>)>,
        func: impl FnOnce(&mut Self) -> T,
    ) -> T {
        self.table_scope.push(Vec::new());
        for (table, alias) in tables {
            self.push_table(table, alias);
        }
        let t = func(self);
        self.table_scope.pop();
        t
    }

    /// Push a table into the current (topmost) scope frame.
    ///
    /// `alias` is used as the qualifier when present; otherwise the table name is used.
    pub(crate) fn push_table(&mut self, table: Table, alias: Option<String>) {
        let qualifier = alias.unwrap_or_else(|| table.name.clone());
        let scoped = ScopedTable { table, qualifier };
        if let Some(frame) = self.table_scope.last_mut() {
            frame.push(scoped);
        }
    }

    /// Returns the tables visible in the current (topmost) scope frame.
    pub(crate) fn tables_in_scope(&self) -> &[ScopedTable] {
        self.table_scope.last().map_or(&[], |f| f.as_slice())
    }

    /// Returns true if more than one table is in the current scope (i.e. a join).
    pub(crate) fn has_multiple_tables(&self) -> bool {
        self.tables_in_scope().len() > 1
    }

    /// Generate the next unique table alias (t0, t1, t2, ...).
    pub(crate) fn next_table_alias(&mut self) -> String {
        let alias = format!("t{}", self.alias_counter);
        self.alias_counter += 1;
        alias
    }

    /// Returns the tables from the outer scope frame (one level up), if any.
    /// Useful for future correlated subquery support.
    pub(crate) fn outer_tables(&self) -> Option<&[ScopedTable]> {
        if self.table_scope.len() >= 2 {
            Some(&self.table_scope[self.table_scope.len() - 2])
        } else {
            None
        }
    }

    pub(crate) fn record_correlated_subquery(&mut self) {
        self.generated_correlated_subquery = true;
    }

    pub fn take_generated_correlated_subquery(&mut self) -> bool {
        std::mem::take(&mut self.generated_correlated_subquery)
    }

    pub(crate) fn record_expression_subquery(&mut self) {
        self.generated_expression_subquery = true;
    }

    pub fn take_generated_expression_subquery(&mut self) -> bool {
        std::mem::take(&mut self.generated_expression_subquery)
    }

    pub(crate) fn transaction(&self) -> &TransactionState {
        &self.transaction
    }

    pub fn transaction_mut(&mut self) -> &mut TransactionState {
        &mut self.transaction
    }

    /// Get a reference to the coverage data.
    pub fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    /// Take the coverage data, leaving an empty Coverage in place.
    pub fn take_coverage(&mut self) -> Coverage {
        std::mem::take(&mut self.coverage)
    }

    /// Record that avoiding `gap` changed a choice of the generator: it
    /// left out a candidate or replaced a value it had drawn. Recording does
    /// not use the RNG.
    pub(crate) fn record_avoided_gap(&mut self, gap: KnownGap) {
        *self.avoided_gaps.entry(gap).or_default() += 1;
    }

    /// Remember that a generated trigger body inserts into `table`, a
    /// qualified table name.
    pub(crate) fn remember_trigger_insert_target(&mut self, table: String) {
        self.trigger_insert_targets.insert(table);
    }

    /// Whether a generated trigger body inserts into `table`, a qualified
    /// table name.
    pub(crate) fn trigger_inserts_into(&self, table: &str) -> bool {
        self.trigger_insert_targets.contains(table)
    }

    /// Run `func` while the generator writes the body of a trigger.
    pub(crate) fn in_trigger_body<T>(&mut self, func: impl FnOnce(&mut Self) -> T) -> T {
        let outer = std::mem::replace(&mut self.writes_trigger_body, true);
        let result = func(self);
        self.writes_trigger_body = outer;
        result
    }

    /// Whether the generator writes the body of a trigger now.
    pub(crate) fn writes_trigger_body(&self) -> bool {
        self.writes_trigger_body
    }

    /// How often avoiding `gap` changed a choice of the generator.
    pub fn avoided_gap_count(&self, gap: KnownGap) -> usize {
        self.avoided_gaps.get(&gap).copied().unwrap_or(0)
    }

    // RNG methods

    /// Generate a random boolean.
    pub(crate) fn gen_bool(&mut self) -> bool {
        self.rng.random()
    }

    /// Record a literal that an INSERT or UPDATE writes to `column` of
    /// `table`. Recording does not use the RNG, so it does not change which
    /// statements a seed generates.
    pub(crate) fn remember_stored_literal(&mut self, table: &str, column: &str, literal: &Literal) {
        if matches!(literal, Literal::Null) {
            return;
        }
        let stored = self
            .stored_literals
            .entry((table.to_string(), column.to_string()))
            .or_default();
        if stored.len() == STORED_LITERALS_PER_COLUMN {
            stored.pop_front();
        }
        stored.push_back(literal.clone());
    }

    /// Pick one of the recent literals written to `column` of `table`, if any.
    pub(crate) fn choose_stored_literal(&mut self, table: &str, column: &str) -> Option<Literal> {
        let key = (table.to_string(), column.to_string());
        let count = self.stored_literals.get(&key).map_or(0, VecDeque::len);
        if count == 0 {
            return None;
        }
        let index = self.gen_range(count);
        self.stored_literals[&key].get(index).cloned()
    }

    /// Record the declared type name of `column` of the table with qualified
    /// name `table`. CREATE TABLE and ALTER TABLE ADD COLUMN call this, and so
    /// can a caller that reads the types of an existing database.
    pub fn set_column_type_name(&mut self, table: &str, column: &str, type_name: &str) {
        self.column_type_names.insert(
            (table.to_string(), column.to_string()),
            type_name.to_string(),
        );
    }

    /// The declared type name of `column` of the table with qualified name
    /// `table`, if it is known.
    pub(crate) fn column_type_name(&self, table: &str, column: &str) -> Option<&str> {
        self.column_type_names
            .get(&(table.to_string(), column.to_string()))
            .map(String::as_str)
    }

    /// Move the recorded column type names of a renamed table.
    pub(crate) fn rename_table_type_names(&mut self, old_table: &str, new_table: &str) {
        let moved: Vec<((String, String), String)> = self
            .column_type_names
            .iter()
            .filter(|((table, _), _)| table == old_table)
            .map(|((_, column), type_name)| {
                ((new_table.to_string(), column.clone()), type_name.clone())
            })
            .collect();
        self.column_type_names
            .retain(|(table, _), _| table != old_table);
        self.column_type_names.extend(moved);
    }

    /// Move the recorded type name of a renamed column.
    pub(crate) fn rename_column_type_name(
        &mut self,
        table: &str,
        old_column: &str,
        new_column: &str,
    ) {
        if let Some(type_name) = self
            .column_type_names
            .remove(&(table.to_string(), old_column.to_string()))
        {
            self.set_column_type_name(table, new_column, &type_name);
        }
    }

    /// Generate a random boolean with the given probability of being true.
    pub(crate) fn gen_bool_with_prob(&mut self, prob: f64) -> bool {
        self.rng.random_bool(prob)
    }

    /// Generate a random usize in the range [0, max).
    pub(crate) fn gen_range(&mut self, max: usize) -> usize {
        if max == 0 {
            0
        } else {
            self.rng.random_range(0..max)
        }
    }

    /// Generate a random usize in the range [min, max].
    pub(crate) fn gen_range_inclusive(&mut self, min: usize, max: usize) -> usize {
        if min >= max {
            min
        } else {
            self.rng.random_range(min..=max)
        }
    }

    /// Generate a random i64 in the given range.
    pub(crate) fn gen_i64_range(&mut self, min: i64, max: i64) -> i64 {
        if min >= max {
            min
        } else {
            self.rng.random_range(min..=max)
        }
    }

    /// Generate a random f64 in the given range.
    pub(crate) fn gen_f64_range(&mut self, min: f64, max: f64) -> f64 {
        if min >= max {
            min
        } else {
            self.rng.random_range(min..=max)
        }
    }

    /// Select a random element from a slice.
    pub(crate) fn choose<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            None
        } else {
            let idx = self.gen_range(items.len());
            Some(&items[idx])
        }
    }

    /// Select a random index based on weights.
    ///
    /// Returns `None` if all weights are zero (no valid options).
    pub(crate) fn weighted_index(&mut self, weights: &[u32]) -> Option<usize> {
        let total: u32 = weights.iter().sum();
        if total == 0 {
            return None;
        }

        let mut threshold = self.rng.random_range(0..total);
        for (i, &weight) in weights.iter().enumerate() {
            if threshold < weight {
                return Some(i);
            }
            threshold -= weight;
        }

        Some(weights.len().saturating_sub(1))
    }

    /// Select a random subsequence of `items` with length in the given range,
    /// clamped to `1..=items.len()`.
    ///
    /// Returns elements in their original order (stable selection).
    pub(crate) fn subsequence<T: Clone>(
        &mut self,
        items: &[T],
        range: std::ops::RangeInclusive<usize>,
    ) -> Vec<T> {
        if items.is_empty() {
            return vec![];
        }
        let min = (*range.start()).max(1).min(items.len());
        let max = (*range.end()).min(items.len()).max(min);
        let count = self.gen_range_inclusive(min, max);
        // Fisher-Yates partial shuffle on indices, then sort to preserve order
        let mut indices: Vec<usize> = (0..items.len()).collect();
        for i in 0..count {
            let j = self.gen_range_inclusive(i, items.len() - 1);
            indices.swap(i, j);
        }
        let mut picked = indices[..count].to_vec();
        picked.sort_unstable();
        picked.into_iter().map(|i| items[i].clone()).collect()
    }

    /// Generate a random string of the given length.
    pub fn gen_string(&mut self, len: usize) -> String {
        const CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        (0..len)
            .map(|_| {
                let idx = self.gen_range(CHARSET.len());
                CHARSET[idx] as char
            })
            .collect()
    }

    /// Generate random bytes of the given length.
    pub fn gen_bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.rng.random()).collect()
    }

    /// Generate a readable identifier name.
    ///
    /// Uses the anarchist readable name generator to create human-readable
    /// names like "happy_elephant" or "swift_falcon".
    fn gen_readable_name(&mut self) -> String {
        readable_name_custom("_", &mut self.rng).replace('-', "_")
    }

    /// Generate a unique name with the given prefix that doesn't exist in the provided set.
    ///
    /// Generates readable names in the format `{prefix}_{readable_name}` until finding one
    /// that is not present in `existing`. Example: "tbl_happy_elephant".
    ///
    /// # Panics
    /// Panics if unable to find a unique name after 1,000,000 attempts.
    pub(crate) fn gen_unique_name(
        &mut self,
        prefix: &str,
        existing: &std::collections::HashSet<String>,
    ) -> String {
        for _ in 0..1_000_000 {
            let readable = self.gen_readable_name();
            let name = format!("{prefix}_{readable}");
            if !existing.contains(&name) {
                return name;
            }
        }
        panic!("failed to generate unique name with prefix '{prefix}' after 1,000,000 attempts");
    }

    /// Generate a unique name with the given prefix, excluding both an existing set
    /// and a specific excluded name.
    ///
    /// Useful when renaming something - the new name must not match existing names
    /// AND must not match the current name. Example: "col_swift_falcon".
    ///
    /// # Panics
    /// Panics if unable to find a unique name after 1,000,000 attempts.
    pub(crate) fn gen_unique_name_excluding(
        &mut self,
        prefix: &str,
        existing: &std::collections::HashSet<String>,
        exclude: &str,
    ) -> String {
        for _ in 0..1_000_000 {
            let readable = self.gen_readable_name();
            let name = format!("{prefix}_{readable}");
            if !existing.contains(&name) && name != exclude {
                return name;
            }
        }
        panic!(
            "failed to generate unique name with prefix '{prefix}' (excluding '{exclude}') after 1,000,000 attempts"
        );
    }
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_creation() {
        let ctx = Context::new_with_seed(42);
        assert_eq!(ctx.depth(), 0);
        assert_eq!(ctx.subquery_depth(), 0);
    }

    #[test]
    fn test_scope_management() {
        let mut ctx = Context::new_with_seed(42);

        ctx.enter_scope(Origin::Select);
        assert_eq!(ctx.depth(), 1);
        assert_eq!(ctx.current_scope(), "select");

        ctx.enter_scope(Origin::Where);
        assert_eq!(ctx.depth(), 2);
        assert_eq!(ctx.current_scope(), "where");

        ctx.exit_scope();
        assert_eq!(ctx.depth(), 1);
        assert_eq!(ctx.current_scope(), "select");

        ctx.exit_scope();
        assert_eq!(ctx.depth(), 0);
    }

    #[test]
    fn test_subquery_depth_tracking() {
        let mut ctx = Context::new_with_seed(42);

        ctx.enter_scope(Origin::Select);
        assert_eq!(ctx.subquery_depth(), 0);

        ctx.enter_scope(Origin::Subquery);
        assert_eq!(ctx.subquery_depth(), 1);

        ctx.enter_scope(Origin::Subquery);
        assert_eq!(ctx.subquery_depth(), 2);

        ctx.exit_scope();
        assert_eq!(ctx.subquery_depth(), 1);

        ctx.exit_scope();
        assert_eq!(ctx.subquery_depth(), 0);

        ctx.exit_scope();
    }

    #[test]
    fn test_recording() {
        let mut ctx = Context::new_with_seed(42);

        ctx.record(ExprKind::ColumnRef);
        ctx.record(ExprKind::Literal);
        ctx.record_stmt(StmtKind::Select);

        assert_eq!(ctx.coverage().total_exprs(), 2);
        assert_eq!(ctx.coverage().total_stmts(), 1);
    }

    #[test]
    fn test_rng_methods() {
        let mut ctx = Context::new_with_seed(42);

        // Test range generation
        for _ in 0..100 {
            let val = ctx.gen_range(10);
            assert!(val < 10);
        }

        // Test weighted index
        let weights = [10, 20, 30, 40];
        let mut counts = [0; 4];
        for _ in 0..1000 {
            let idx = ctx.weighted_index(&weights).unwrap();
            counts[idx] += 1;
        }
        // The last item (weight 40) should be chosen more often than the first (weight 10)
        assert!(counts[3] > counts[0]);

        // Test weighted index with all zeros returns None
        let zero_weights = [0, 0, 0];
        assert!(ctx.weighted_index(&zero_weights).is_none());
    }

    #[test]
    fn test_choose() {
        let mut ctx = Context::new_with_seed(42);
        let items = vec!["a", "b", "c"];

        let chosen = ctx.choose(&items);
        assert!(chosen.is_some());
        assert!(items.contains(chosen.unwrap()));

        let empty: Vec<&str> = vec![];
        assert!(ctx.choose(&empty).is_none());
    }

    #[test]
    fn test_gen_string() {
        let mut ctx = Context::new_with_seed(42);
        let s = ctx.gen_string(10);
        assert_eq!(s.len(), 10);
        assert!(s.chars().all(|c| c.is_ascii_alphanumeric()));
    }

    #[test]
    fn test_gen_unique_name() {
        let mut ctx = Context::new_with_seed(42);

        let existing: std::collections::HashSet<String> = ["tbl_1", "tbl_2", "tbl_3"]
            .into_iter()
            .map(String::from)
            .collect();
        let name = ctx.gen_unique_name("tbl", &existing);
        assert!(name.starts_with("tbl_"));
        assert!(!existing.contains(&name));
    }

    #[test]
    fn test_gen_unique_name_excluding() {
        let mut ctx = Context::new_with_seed(42);

        let existing: std::collections::HashSet<String> =
            ["tbl_1", "tbl_2"].into_iter().map(String::from).collect();
        let name = ctx.gen_unique_name_excluding("tbl", &existing, "tbl_100");
        assert!(name.starts_with("tbl_"));
        assert!(!existing.contains(&name));
        assert_ne!(name, "tbl_100");
    }
}
