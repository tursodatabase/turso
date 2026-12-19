//! Generated SQL AST types with recording constructors.
//!
//! The AST types use constructors that automatically record to the context,
//! making tracing invisible to the generator code.

use crate::context::Context;
use crate::functions::AGGREGATE_FUNCTIONS;
use crate::schema::{DataType, FkAction, Schema};
use std::fmt;

// =============================================================================
// Statements
// =============================================================================

/// A SQL statement.
#[derive(Debug, Clone, strum::EnumDiscriminants)]
#[strum_discriminants(name(StmtKind))]
#[strum_discriminants(derive(Hash, strum::EnumIter, strum::Display))]
pub enum Stmt {
    Select(SelectStmt),
    Insert(InsertStmt),
    Update(UpdateStmt),
    Delete(DeleteStmt),
    CreateTable(CreateTableStmt),
    DropTable(DropTableStmt),
    AlterTable(AlterTableStmt),
    CreateIndex(CreateIndexStmt),
    DropIndex(DropIndexStmt),
    PragmaForeignKeyList(PragmaForeignKeyListStmt),
    /// `PRAGMA defer_foreign_keys`: read the flag (`None`) or set it.
    PragmaDeferForeignKeys(Option<bool>),
    /// `PRAGMA recursive_triggers`: read the flag (`None`) or set it.
    PragmaRecursiveTriggers(Option<bool>),
    /// `SELECT changes(), total_changes()`, with `last_insert_rowid()` when
    /// `last_insert_rowid` is true: the counters of the connection, which
    /// writes and their triggers change.
    ChangeCounters {
        last_insert_rowid: bool,
    },
    CreateTrigger(CreateTriggerStmt),
    DropTrigger(DropTriggerStmt),
    Begin,
    Commit,
    /// `ROLLBACK`, or `ROLLBACK TO` the named savepoint.
    Rollback(Option<String>),
    Savepoint(String),
    Release(String),
    CreateView(CreateViewStmt),
    DropView(DropViewStmt),
    // Stubs: not yet generated (weight 0), shown in coverage report
    Vacuum,
    Reindex,
    Analyze,
}

impl fmt::Display for Stmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Stmt::Select(s) => write!(f, "{s}"),
            Stmt::Insert(s) => write!(f, "{s}"),
            Stmt::Update(s) => write!(f, "{s}"),
            Stmt::Delete(s) => write!(f, "{s}"),
            Stmt::CreateTable(s) => write!(f, "{s}"),
            Stmt::DropTable(s) => write!(f, "{s}"),
            Stmt::AlterTable(s) => write!(f, "{s}"),
            Stmt::CreateIndex(s) => write!(f, "{s}"),
            Stmt::DropIndex(s) => write!(f, "{s}"),
            Stmt::PragmaForeignKeyList(s) => write!(f, "{s}"),
            Stmt::PragmaDeferForeignKeys(None) => write!(f, "PRAGMA defer_foreign_keys"),
            Stmt::PragmaDeferForeignKeys(Some(on)) => {
                let value = if *on { "ON" } else { "OFF" };
                write!(f, "PRAGMA defer_foreign_keys = {value}")
            }
            Stmt::PragmaRecursiveTriggers(None) => write!(f, "PRAGMA recursive_triggers"),
            Stmt::PragmaRecursiveTriggers(Some(on)) => {
                let value = if *on { "ON" } else { "OFF" };
                write!(f, "PRAGMA recursive_triggers = {value}")
            }
            Stmt::ChangeCounters { last_insert_rowid } => {
                write!(f, "SELECT changes(), total_changes()")?;
                if *last_insert_rowid {
                    write!(f, ", last_insert_rowid()")?;
                }
                Ok(())
            }
            Stmt::CreateTrigger(s) => write!(f, "{s}"),
            Stmt::DropTrigger(s) => write!(f, "{s}"),
            Stmt::Begin => write!(f, "BEGIN"),
            Stmt::Commit => write!(f, "COMMIT"),
            Stmt::Rollback(None) => write!(f, "ROLLBACK"),
            Stmt::Rollback(Some(name)) => write!(f, "ROLLBACK TO {name}"),
            Stmt::Savepoint(name) => write!(f, "SAVEPOINT {name}"),
            Stmt::Release(name) => write!(f, "RELEASE {name}"),
            Stmt::CreateView(s) => write!(f, "{s}"),
            Stmt::DropView(s) => write!(f, "{s}"),
            // Stubs
            Stmt::Vacuum => todo!("VACUUM generation"),
            Stmt::Reindex => todo!("REINDEX generation"),
            Stmt::Analyze => todo!("ANALYZE generation"),
        }
    }
}

impl Stmt {
    /// Returns true if this statement contains any SELECT with LIMIT but no ORDER BY,
    /// including in subqueries within expressions.
    pub fn has_unordered_limit(&self) -> bool {
        self.unordered_limit_reason().is_some()
    }

    /// Returns a reason code when this statement contains a potentially
    /// non-deterministic LIMIT query.
    pub fn unordered_limit_reason(&self) -> Option<&'static str> {
        match self {
            Stmt::Select(s) => s.unordered_limit_reason(),
            Stmt::Insert(_)
            | Stmt::Update(_)
            | Stmt::Delete(_)
            | Stmt::CreateTable(_)
            | Stmt::DropTable(_)
            | Stmt::AlterTable(_)
            | Stmt::CreateIndex(_)
            | Stmt::DropIndex(_)
            | Stmt::PragmaForeignKeyList(_)
            | Stmt::PragmaDeferForeignKeys(_)
            | Stmt::PragmaRecursiveTriggers(_)
            | Stmt::ChangeCounters { .. }
            | Stmt::CreateTrigger(_)
            | Stmt::DropTrigger(_)
            | Stmt::Begin
            | Stmt::Commit
            | Stmt::Rollback(_)
            | Stmt::CreateView(_)
            | Stmt::DropView(_)
            | Stmt::Vacuum
            | Stmt::Reindex
            | Stmt::Analyze
            | Stmt::Savepoint(_)
            | Stmt::Release(_) => None,
        }
    }

    /// Returns a reason code when this statement contains a `LIMIT` query whose
    /// `ORDER BY` does not include a unique column (primary key or non-nullable unique),
    /// meaning ties may be broken differently across engines.
    pub fn non_unique_order_by_reason(&self, schema: &Schema) -> Option<&'static str> {
        match self {
            Stmt::Select(s) => s.non_unique_order_by_reason(schema),
            _ => None,
        }
    }

    /// The table that the statement writes to, as the statement names it:
    /// the target of an INSERT (also an upsert), UPDATE or DELETE, or the
    /// table of a DROP TABLE. Triggers and foreign key actions may write to
    /// other tables as well.
    pub fn written_table(&self) -> Option<&str> {
        match self {
            Stmt::Insert(s) => Some(&s.table),
            Stmt::Update(s) => Some(&s.table),
            Stmt::Delete(s) => Some(&s.table),
            Stmt::DropTable(s) => Some(&s.table),
            Stmt::Select(_)
            | Stmt::CreateTable(_)
            | Stmt::AlterTable(_)
            | Stmt::CreateIndex(_)
            | Stmt::DropIndex(_)
            | Stmt::PragmaForeignKeyList(_)
            | Stmt::PragmaDeferForeignKeys(_)
            | Stmt::PragmaRecursiveTriggers(_)
            | Stmt::ChangeCounters { .. }
            | Stmt::CreateTrigger(_)
            | Stmt::DropTrigger(_)
            | Stmt::Begin
            | Stmt::Commit
            | Stmt::Rollback(_)
            | Stmt::Savepoint(_)
            | Stmt::Release(_)
            | Stmt::CreateView(_)
            | Stmt::DropView(_)
            | Stmt::Vacuum
            | Stmt::Reindex
            | Stmt::Analyze => None,
        }
    }
}

impl SelectStmt {
    /// The SELECT of a derived table in the FROM clause, if there is one.
    fn derived_from(&self) -> Option<&SelectStmt> {
        match self.from.as_ref().map(|f| &f.source) {
            Some(FromSource::Derived(select)) => Some(select),
            _ => None,
        }
    }

    /// Returns true if this SELECT or any nested subquery has a potentially
    /// non-deterministic LIMIT result set.
    ///
    /// This includes:
    /// - `LIMIT` without `ORDER BY`
    /// - `LIMIT` with `ORDER BY` terms that are all constant expressions
    ///   (for example `ORDER BY ZEROBLOB(10)`), which leaves row ordering undefined
    ///   among ties.
    pub fn has_unordered_limit(&self) -> bool {
        self.unordered_limit_reason().is_some()
    }

    /// Returns a reason code when this SELECT contains a potentially
    /// non-deterministic LIMIT query.
    fn unordered_limit_reason(&self) -> Option<&'static str> {
        // Check CTE inner queries
        if let Some(with) = &self.with_clause {
            for cte in &with.ctes {
                if let Some(reason) = cte.query.unordered_limit_reason() {
                    return Some(reason);
                }
            }
        }
        if let Some(derived) = self.derived_from() {
            if let Some(reason) = derived.unordered_limit_reason() {
                return Some(reason);
            }
        }
        if self.limit.is_some() {
            if self.order_by.is_empty() {
                return Some("limit_without_order_by");
            }
            if self
                .order_by
                .iter()
                .any(|item| item.expr.contains_scalar_subquery())
            {
                return Some("limit_order_by_scalar_subquery");
            }
            if self
                .order_by
                .iter()
                .all(|item| !item.expr.contains_column_ref())
            {
                return Some("limit_constant_order_by");
            }
        }
        // Check subqueries in SELECT columns
        for col in &self.columns {
            if let Some(reason) = col.expr.unordered_limit_reason() {
                return Some(reason);
            }
        }
        // Check JOIN ON conditions
        for join in &self.joins {
            if let Some(JoinConstraint::On(expr)) = &join.constraint {
                if let Some(reason) = expr.unordered_limit_reason() {
                    return Some(reason);
                }
            }
        }
        // Check WHERE clause
        if let Some(w) = &self.where_clause {
            if let Some(reason) = w.unordered_limit_reason() {
                return Some(reason);
            }
        }
        // Check GROUP BY / HAVING
        if let Some(gb) = &self.group_by {
            for expr in &gb.exprs {
                if let Some(reason) = expr.unordered_limit_reason() {
                    return Some(reason);
                }
            }
            if let Some(h) = &gb.having {
                if let Some(reason) = h.unordered_limit_reason() {
                    return Some(reason);
                }
            }
        }
        // Check compound arms' subquery expressions
        for arm in &self.compounds {
            for col in &arm.columns {
                if let Some(reason) = col.expr.unordered_limit_reason() {
                    return Some(reason);
                }
            }
            if let Some(w) = &arm.where_clause {
                if let Some(reason) = w.unordered_limit_reason() {
                    return Some(reason);
                }
            }
        }
        // Check ORDER BY expressions
        for item in &self.order_by {
            if let Some(reason) = item.expr.unordered_limit_reason() {
                return Some(reason);
            }
        }
        None
    }

    /// Returns a reason code when this SELECT (or any nested subquery) has `LIMIT`
    /// with `ORDER BY` that doesn't include a unique column, meaning tie-breaking
    /// is engine-dependent.
    fn non_unique_order_by_reason(&self, schema: &Schema) -> Option<&'static str> {
        // Compound SELECTs with LIMIT always flag as non-unique: ORDER BY uses
        // positional indices so unique-column checking doesn't apply.
        if self.limit.is_some() && !self.compounds.is_empty() {
            return Some("compound_limit_non_unique_order_by");
        }

        // Check THIS select: LIMIT + ORDER BY without a unique tiebreaker
        if self.limit.is_some()
            && !self.order_by.is_empty()
            && !self.order_by_includes_unique_column(schema)
        {
            return Some("limit_non_unique_order_by");
        }

        // Recursively check nested subqueries
        if let Some(with) = &self.with_clause {
            for cte in &with.ctes {
                if let Some(r) = cte.query.non_unique_order_by_reason(schema) {
                    return Some(r);
                }
            }
        }
        if let Some(derived) = self.derived_from() {
            if let Some(r) = derived.non_unique_order_by_reason(schema) {
                return Some(r);
            }
        }
        for col in &self.columns {
            if let Some(r) = col.expr.non_unique_order_by_reason(schema) {
                return Some(r);
            }
        }
        for join in &self.joins {
            if let Some(JoinConstraint::On(expr)) = &join.constraint {
                if let Some(r) = expr.non_unique_order_by_reason(schema) {
                    return Some(r);
                }
            }
        }
        if let Some(w) = &self.where_clause {
            if let Some(r) = w.non_unique_order_by_reason(schema) {
                return Some(r);
            }
        }
        if let Some(gb) = &self.group_by {
            for expr in &gb.exprs {
                if let Some(r) = expr.non_unique_order_by_reason(schema) {
                    return Some(r);
                }
            }
            if let Some(h) = &gb.having {
                if let Some(r) = h.non_unique_order_by_reason(schema) {
                    return Some(r);
                }
            }
        }
        for item in &self.order_by {
            if let Some(r) = item.expr.non_unique_order_by_reason(schema) {
                return Some(r);
            }
        }
        None
    }

    /// Returns true if any ORDER BY expression is a bare column reference to
    /// a primary key or non-nullable unique column of the FROM table. With
    /// DISTINCT the column must also be selected, or DISTINCT can merge rows
    /// with different values of it.
    fn order_by_includes_unique_column(&self, schema: &Schema) -> bool {
        let Some(from) = &self.from else {
            return false;
        };
        // For queries with JOINs, we'd need the ORDER BY to cover all tables'
        // unique keys, which is complex. Be conservative and say not guaranteed.
        if !self.joins.is_empty() {
            return false;
        }
        // A derived table has no schema table.
        let FromSource::Table(from_name) = &from.source else {
            return false;
        };
        let Some(table) = schema.get_table(from_name) else {
            return false;
        };
        self.order_by.iter().any(|item| {
            if let Expr::ColumnRef(col_ref) = &item.expr {
                // If table-qualified, verify it matches the FROM table
                if let Some(ref tbl) = col_ref.table {
                    if tbl != from_name && from.alias.as_deref() != Some(tbl) {
                        return false;
                    }
                }
                let is_unique = table.columns.iter().any(|c| {
                    c.name == col_ref.column && (c.primary_key || (c.unique && !c.nullable))
                });
                is_unique && (!self.distinct || self.selects_column(&col_ref.column))
            } else {
                false
            }
        })
    }

    /// Returns true if the select list is `*` or contains a bare reference to `column`.
    fn selects_column(&self, column: &str) -> bool {
        self.columns.is_empty()
            || self
                .columns
                .iter()
                .any(|c| matches!(&c.expr, Expr::ColumnRef(r) if r.column == column))
    }
}

impl Expr {
    /// Returns true if this expression contains any subquery with LIMIT but no ORDER BY.
    pub fn has_unordered_limit(&self) -> bool {
        self.unordered_limit_reason().is_some()
    }

    /// Returns a reason code when this expression contains a potentially
    /// non-deterministic LIMIT query in a nested subquery.
    fn unordered_limit_reason(&self) -> Option<&'static str> {
        match self {
            Expr::Subquery(s) => s.unordered_limit_reason(),
            Expr::InSubquery(i) => i
                .expr
                .unordered_limit_reason()
                .or_else(|| i.subquery.unordered_limit_reason()),
            Expr::Exists(e) => e.subquery.unordered_limit_reason(),
            Expr::BinaryOp(b) => b
                .left
                .unordered_limit_reason()
                .or_else(|| b.right.unordered_limit_reason()),
            Expr::UnaryOp(u) => u.operand.unordered_limit_reason(),
            Expr::FunctionCall(fc) => fc.inputs().find_map(|a| a.unordered_limit_reason()),
            Expr::Case(c) => c
                .operand
                .as_ref()
                .and_then(|o| o.unordered_limit_reason())
                .or_else(|| {
                    c.when_clauses.iter().find_map(|(w, t)| {
                        w.unordered_limit_reason()
                            .or_else(|| t.unordered_limit_reason())
                    })
                })
                .or_else(|| {
                    c.else_clause
                        .as_ref()
                        .and_then(|e| e.unordered_limit_reason())
                }),
            Expr::Cast(c) => c.expr.unordered_limit_reason(),
            Expr::Between(b) => b
                .expr
                .unordered_limit_reason()
                .or_else(|| b.low.unordered_limit_reason())
                .or_else(|| b.high.unordered_limit_reason()),
            Expr::InList(i) => i
                .expr
                .unordered_limit_reason()
                .or_else(|| i.list.iter().find_map(|e| e.unordered_limit_reason())),
            Expr::IsNull(i) => i.expr.unordered_limit_reason(),
            Expr::Parenthesized(e) => e.unordered_limit_reason(),
            Expr::ArrayLiteral(a) => a.elements.iter().find_map(|e| e.unordered_limit_reason()),
            Expr::ArraySubscript(a) => a
                .array
                .unordered_limit_reason()
                .or_else(|| a.index.unordered_limit_reason()),
            Expr::ColumnRef(_) | Expr::Literal(_) => None,
            // Stubs: never instantiated
            Expr::WindowFunction(_) | Expr::Collate(_) | Expr::Raise(_) => None,
        }
    }

    /// Schema-aware check: returns a reason code when a nested subquery has
    /// `LIMIT` with `ORDER BY` that doesn't include a unique column.
    fn non_unique_order_by_reason(&self, schema: &Schema) -> Option<&'static str> {
        match self {
            Expr::Subquery(s) => s.non_unique_order_by_reason(schema),
            Expr::InSubquery(i) => i
                .expr
                .non_unique_order_by_reason(schema)
                .or_else(|| i.subquery.non_unique_order_by_reason(schema)),
            Expr::Exists(e) => e.subquery.non_unique_order_by_reason(schema),
            Expr::BinaryOp(b) => b
                .left
                .non_unique_order_by_reason(schema)
                .or_else(|| b.right.non_unique_order_by_reason(schema)),
            Expr::UnaryOp(u) => u.operand.non_unique_order_by_reason(schema),
            Expr::FunctionCall(fc) => fc
                .inputs()
                .find_map(|a| a.non_unique_order_by_reason(schema)),
            Expr::Case(c) => c
                .operand
                .as_ref()
                .and_then(|o| o.non_unique_order_by_reason(schema))
                .or_else(|| {
                    c.when_clauses.iter().find_map(|(w, t)| {
                        w.non_unique_order_by_reason(schema)
                            .or_else(|| t.non_unique_order_by_reason(schema))
                    })
                })
                .or_else(|| {
                    c.else_clause
                        .as_ref()
                        .and_then(|e| e.non_unique_order_by_reason(schema))
                }),
            Expr::Cast(c) => c.expr.non_unique_order_by_reason(schema),
            Expr::Between(b) => b
                .expr
                .non_unique_order_by_reason(schema)
                .or_else(|| b.low.non_unique_order_by_reason(schema))
                .or_else(|| b.high.non_unique_order_by_reason(schema)),
            Expr::InList(i) => i.expr.non_unique_order_by_reason(schema).or_else(|| {
                i.list
                    .iter()
                    .find_map(|e| e.non_unique_order_by_reason(schema))
            }),
            Expr::IsNull(i) => i.expr.non_unique_order_by_reason(schema),
            Expr::Parenthesized(e) => e.non_unique_order_by_reason(schema),
            Expr::ArrayLiteral(a) => a
                .elements
                .iter()
                .find_map(|e| e.non_unique_order_by_reason(schema)),
            Expr::ArraySubscript(a) => a
                .array
                .non_unique_order_by_reason(schema)
                .or_else(|| a.index.non_unique_order_by_reason(schema)),
            Expr::ColumnRef(_) | Expr::Literal(_) => None,
            Expr::WindowFunction(_) | Expr::Collate(_) | Expr::Raise(_) => None,
        }
    }
}

impl Expr {
    /// Returns true if this expression contains an aggregate function call
    /// (COUNT, SUM, AVG, TOTAL, GROUP_CONCAT, MIN, MAX) at any nesting level,
    /// excluding independent subqueries (which have their own scope).
    pub(crate) fn contains_aggregate(&self) -> bool {
        match self {
            Expr::FunctionCall(fc) => {
                let upper = fc.name.to_uppercase();
                if AGGREGATE_FUNCTIONS
                    .iter()
                    .any(|func| func.name == upper.as_str())
                {
                    return true;
                }
                fc.inputs().any(|a| a.contains_aggregate())
            }
            Expr::BinaryOp(b) => b.left.contains_aggregate() || b.right.contains_aggregate(),
            Expr::UnaryOp(u) => u.operand.contains_aggregate(),
            Expr::Cast(c) => c.expr.contains_aggregate(),
            Expr::Between(b) => {
                b.expr.contains_aggregate()
                    || b.low.contains_aggregate()
                    || b.high.contains_aggregate()
            }
            Expr::InList(i) => {
                i.expr.contains_aggregate() || i.list.iter().any(|e| e.contains_aggregate())
            }
            Expr::IsNull(i) => i.expr.contains_aggregate(),
            Expr::Parenthesized(e) => e.contains_aggregate(),
            Expr::Case(c) => {
                c.operand.as_ref().is_some_and(|o| o.contains_aggregate())
                    || c.when_clauses
                        .iter()
                        .any(|(w, t)| w.contains_aggregate() || t.contains_aggregate())
                    || c.else_clause
                        .as_ref()
                        .is_some_and(|e| e.contains_aggregate())
            }
            // Subqueries have their own scope — aggregates inside them don't
            // affect the outer query's aggregate/non-aggregate classification.
            Expr::Subquery(_) | Expr::InSubquery(_) | Expr::Exists(_) => false,
            Expr::ArrayLiteral(a) => a.elements.iter().any(|e| e.contains_aggregate()),
            Expr::ArraySubscript(a) => a.array.contains_aggregate() || a.index.contains_aggregate(),
            Expr::ColumnRef(_) | Expr::Literal(_) => false,
            // Stubs: never instantiated
            Expr::WindowFunction(_) | Expr::Collate(_) | Expr::Raise(_) => false,
        }
    }

    /// Returns true if this expression references a column (at any depth,
    /// excluding independent subqueries).
    pub(crate) fn contains_column_ref(&self) -> bool {
        match self {
            Expr::ColumnRef(_) => true,
            Expr::FunctionCall(fc) => fc.inputs().any(|a| a.contains_column_ref()),
            Expr::BinaryOp(b) => b.left.contains_column_ref() || b.right.contains_column_ref(),
            Expr::UnaryOp(u) => u.operand.contains_column_ref(),
            Expr::Cast(c) => c.expr.contains_column_ref(),
            Expr::Between(b) => {
                b.expr.contains_column_ref()
                    || b.low.contains_column_ref()
                    || b.high.contains_column_ref()
            }
            Expr::InList(i) => {
                i.expr.contains_column_ref() || i.list.iter().any(|e| e.contains_column_ref())
            }
            Expr::IsNull(i) => i.expr.contains_column_ref(),
            Expr::Parenthesized(e) => e.contains_column_ref(),
            Expr::Case(c) => {
                c.operand.as_ref().is_some_and(|o| o.contains_column_ref())
                    || c.when_clauses
                        .iter()
                        .any(|(w, t)| w.contains_column_ref() || t.contains_column_ref())
                    || c.else_clause
                        .as_ref()
                        .is_some_and(|e| e.contains_column_ref())
            }
            Expr::Subquery(_) | Expr::InSubquery(_) | Expr::Exists(_) => false,
            Expr::ArrayLiteral(a) => a.elements.iter().any(|e| e.contains_column_ref()),
            Expr::ArraySubscript(a) => {
                a.array.contains_column_ref() || a.index.contains_column_ref()
            }
            Expr::Literal(_) => false,
            // Stubs: never instantiated
            Expr::WindowFunction(_) | Expr::Collate(_) | Expr::Raise(_) => false,
        }
    }

    /// Returns true if this expression tree contains a scalar subquery node.
    ///
    /// Note that this intentionally excludes EXISTS/IN-subquery forms.
    fn contains_scalar_subquery(&self) -> bool {
        match self {
            Expr::Subquery(_) => true,
            Expr::FunctionCall(fc) => fc.inputs().any(|a| a.contains_scalar_subquery()),
            Expr::BinaryOp(b) => {
                b.left.contains_scalar_subquery() || b.right.contains_scalar_subquery()
            }
            Expr::UnaryOp(u) => u.operand.contains_scalar_subquery(),
            Expr::Cast(c) => c.expr.contains_scalar_subquery(),
            Expr::Between(b) => {
                b.expr.contains_scalar_subquery()
                    || b.low.contains_scalar_subquery()
                    || b.high.contains_scalar_subquery()
            }
            Expr::InList(i) => {
                i.expr.contains_scalar_subquery()
                    || i.list.iter().any(|e| e.contains_scalar_subquery())
            }
            Expr::IsNull(i) => i.expr.contains_scalar_subquery(),
            Expr::Parenthesized(e) => e.contains_scalar_subquery(),
            Expr::Case(c) => {
                c.operand
                    .as_ref()
                    .is_some_and(|o| o.contains_scalar_subquery())
                    || c.when_clauses
                        .iter()
                        .any(|(w, t)| w.contains_scalar_subquery() || t.contains_scalar_subquery())
                    || c.else_clause
                        .as_ref()
                        .is_some_and(|e| e.contains_scalar_subquery())
            }
            Expr::ArrayLiteral(a) => a.elements.iter().any(|e| e.contains_scalar_subquery()),
            Expr::ArraySubscript(a) => {
                a.array.contains_scalar_subquery() || a.index.contains_scalar_subquery()
            }
            Expr::ColumnRef(_) | Expr::Literal(_) | Expr::InSubquery(_) | Expr::Exists(_) => false,
            // Stubs: never instantiated
            Expr::WindowFunction(_) | Expr::Collate(_) | Expr::Raise(_) => false,
        }
    }
}

impl StmtKind {
    /// Returns true if this is a DDL statement (modifies schema).
    pub fn is_ddl(&self) -> bool {
        matches!(
            self,
            StmtKind::CreateTable
                | StmtKind::DropTable
                | StmtKind::AlterTable
                | StmtKind::CreateIndex
                | StmtKind::DropIndex
                | StmtKind::CreateTrigger
                | StmtKind::DropTrigger
                | StmtKind::CreateView
                | StmtKind::DropView
        )
    }
}

// =============================================================================
// CTE (Common Table Expression) types
// =============================================================================

/// Materialization hint for a CTE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CteMaterialization {
    /// No hint (default behavior).
    Default,
    /// Force materialization.
    Materialized,
    /// Suggest against materialization.
    NotMaterialized,
}

impl fmt::Display for CteMaterialization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CteMaterialization::Default => Ok(()),
            CteMaterialization::Materialized => write!(f, "MATERIALIZED "),
            CteMaterialization::NotMaterialized => write!(f, "NOT MATERIALIZED "),
        }
    }
}

/// A single CTE definition: `name[(col1, col2)] AS [MATERIALIZED ](SELECT ...)`.
#[derive(Debug, Clone)]
pub struct CteDefinition {
    pub(crate) name: String,
    pub(crate) column_aliases: Vec<String>,
    pub(crate) materialization: CteMaterialization,
    pub(crate) query: SelectStmt,
}

impl fmt::Display for CteDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if !self.column_aliases.is_empty() {
            write!(f, "(")?;
            for (i, alias) in self.column_aliases.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{alias}")?;
            }
            write!(f, ")")?;
        }
        write!(f, " AS {}({})", self.materialization, self.query)
    }
}

/// A WITH clause containing one or more CTEs.
#[derive(Debug, Clone)]
pub struct WithClause {
    pub(crate) ctes: Vec<CteDefinition>,
}

impl fmt::Display for WithClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WITH ")?;
        for (i, cte) in self.ctes.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{cte}")?;
        }
        Ok(())
    }
}

/// The FROM clause of a SELECT statement.
#[derive(Debug, Clone)]
pub struct FromClause {
    pub(crate) source: FromSource,
    pub(crate) alias: Option<String>,
}

/// What a FROM clause reads from.
#[derive(Debug, Clone)]
pub(crate) enum FromSource {
    /// A table, view or CTE name.
    Table(String),
    /// A derived table. The AST is kept so that AST walkers can see inside it.
    Derived(Box<SelectStmt>),
}

impl fmt::Display for FromSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FromSource::Table(name) => write!(f, "{name}"),
            FromSource::Derived(select) => write!(f, "({select})"),
        }
    }
}

/// A JOIN clause.
#[derive(Debug, Clone)]
pub struct JoinClause {
    pub(crate) join_type: JoinType,
    /// SQLite treats NATURAL as a modifier that can combine with LEFT, RIGHT, or FULL.
    pub(crate) natural: bool,
    pub table: String,
    pub(crate) alias: Option<String>,
    pub(crate) constraint: Option<JoinConstraint>,
    /// Parenthesized groups that end after this join, innermost first. Each
    /// group starts before the FROM table. An entry holds the group alias.
    pub(crate) closed_groups: Vec<Option<String>>,
}

/// The type of JOIN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
    /// A comma in the FROM list (`FROM a, b`).
    Comma,
}

impl fmt::Display for JoinType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinType::Inner => write!(f, "JOIN"),
            JoinType::Left => write!(f, "LEFT JOIN"),
            JoinType::Right => write!(f, "RIGHT JOIN"),
            JoinType::Full => write!(f, "FULL JOIN"),
            JoinType::Cross => write!(f, "CROSS JOIN"),
            JoinType::Comma => write!(f, ","),
        }
    }
}

/// An ON or USING clause for a JOIN.
#[derive(Debug, Clone)]
pub(crate) enum JoinConstraint {
    On(Expr),
    Using(Vec<String>),
}

impl fmt::Display for JoinConstraint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinConstraint::On(expr) => write!(f, "ON {expr}"),
            JoinConstraint::Using(columns) => write!(f, "USING ({})", columns.join(", ")),
        }
    }
}

/// A compound operator connecting two SELECT arms.
#[derive(Debug, Clone, Copy)]
pub(crate) enum CompoundOperator {
    Union,
    UnionAll,
    Intersect,
    Except,
}

impl fmt::Display for CompoundOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompoundOperator::Union => write!(f, "UNION"),
            CompoundOperator::UnionAll => write!(f, "UNION ALL"),
            CompoundOperator::Intersect => write!(f, "INTERSECT"),
            CompoundOperator::Except => write!(f, "EXCEPT"),
        }
    }
}

/// A compound SELECT arm (e.g. `UNION SELECT ...`).
#[derive(Debug, Clone)]
pub struct CompoundSelectArm {
    pub(crate) operator: CompoundOperator,
    pub distinct: bool,
    pub(crate) columns: Vec<SelectColumn>,
    pub(crate) from: Option<FromClause>,
    pub(crate) where_clause: Option<Expr>,
}

impl fmt::Display for CompoundSelectArm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, " {} SELECT ", self.operator)?;
        if self.distinct {
            write!(f, "DISTINCT ")?;
        }
        for (i, col) in self.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{col}")?;
        }
        if let Some(from) = &self.from {
            write!(f, " FROM {}", from.source)?;
            if let Some(alias) = &from.alias {
                write!(f, " AS {alias}")?;
            }
        }
        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }
        Ok(())
    }
}

/// A SELECT statement.
#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub(crate) with_clause: Option<WithClause>,
    pub distinct: bool,
    pub(crate) columns: Vec<SelectColumn>,
    /// The FROM clause. None for table-less SELECTs (e.g. `SELECT 1+2`).
    pub(crate) from: Option<FromClause>,
    pub(crate) joins: Vec<JoinClause>,
    pub(crate) where_clause: Option<Expr>,
    pub(crate) group_by: Option<GroupByClause>,
    /// Compound arms (UNION/INTERSECT/EXCEPT) following the first SELECT core.
    pub compounds: Vec<CompoundSelectArm>,
    pub order_by: Vec<OrderByItem>,
    pub(crate) limit: Option<u64>,
    pub(crate) offset: Option<u64>,
}

/// A GROUP BY clause with an optional HAVING condition.
#[derive(Debug, Clone)]
pub(crate) struct GroupByClause {
    pub(crate) exprs: Vec<Expr>,
    pub(crate) having: Option<Expr>,
}

impl fmt::Display for SelectStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(with) = &self.with_clause {
            write!(f, "{with} ")?;
        }
        write!(f, "SELECT ")?;
        if self.distinct {
            write!(f, "DISTINCT ")?;
        }

        if self.columns.is_empty() {
            write!(f, "*")?;
        } else {
            for (i, col) in self.columns.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{col}")?;
            }
        }

        if let Some(from) = &self.from {
            write!(f, " FROM {}{}", group_starts(&self.joins), from.source)?;
            if let Some(alias) = &from.alias {
                write!(f, " AS {alias}")?;
            }
        }

        for join in &self.joins {
            if join.natural {
                write!(f, " NATURAL")?;
            }
            if join.join_type == JoinType::Comma {
                write!(f, ", {}", join.table)?;
            } else {
                write!(f, " {} {}", join.join_type, join.table)?;
            }
            if let Some(alias) = &join.alias {
                write!(f, " AS {alias}")?;
            }
            if let Some(constraint) = &join.constraint {
                write!(f, " {constraint}")?;
            }
            write_group_ends(f, join)?;
        }

        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }

        if let Some(group_by) = &self.group_by {
            write!(f, " GROUP BY ")?;
            for (i, expr) in group_by.exprs.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{expr}")?;
            }
            if let Some(having) = &group_by.having {
                write!(f, " HAVING {having}")?;
            }
        }

        for arm in &self.compounds {
            write!(f, "{arm}")?;
        }

        if !self.order_by.is_empty() {
            write!(f, " ORDER BY ")?;
            for (i, item) in self.order_by.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{item}")?;
            }
        }

        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }

        if let Some(offset) = self.offset {
            write!(f, " OFFSET {offset}")?;
        }

        Ok(())
    }
}

/// A column in a SELECT statement.
#[derive(Debug, Clone)]
pub(crate) struct SelectColumn {
    pub(crate) expr: Expr,
    pub(crate) alias: Option<String>,
}

impl fmt::Display for SelectColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// An ORDER BY item.
#[derive(Debug, Clone)]
pub struct OrderByItem {
    pub(crate) expr: Expr,
    pub(crate) direction: OrderDirection,
    pub(crate) nulls: Option<NullsOrder>,
}

impl fmt::Display for OrderByItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.expr, self.direction)?;
        if let Some(nulls) = &self.nulls {
            write!(f, " {nulls}")?;
        }
        Ok(())
    }
}

/// Order direction.
#[derive(Debug, Clone, Copy)]
pub(crate) enum OrderDirection {
    Asc,
    Desc,
}

impl fmt::Display for OrderDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderDirection::Asc => write!(f, "ASC"),
            OrderDirection::Desc => write!(f, "DESC"),
        }
    }
}

/// NULLS ordering.
#[derive(Debug, Clone, Copy)]
pub(crate) enum NullsOrder {
    First,
    Last,
}

impl fmt::Display for NullsOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NullsOrder::First => write!(f, "NULLS FIRST"),
            NullsOrder::Last => write!(f, "NULLS LAST"),
        }
    }
}

/// Conflict resolution clause for INSERT/UPDATE (OR ABORT/FAIL/IGNORE/REPLACE/ROLLBACK).
#[derive(Debug, Clone, Copy)]
pub enum ConflictClause {
    Abort,
    Fail,
    Ignore,
    Replace,
    Rollback,
}

impl fmt::Display for ConflictClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConflictClause::Abort => write!(f, " OR ABORT"),
            ConflictClause::Fail => write!(f, " OR FAIL"),
            ConflictClause::Ignore => write!(f, " OR IGNORE"),
            ConflictClause::Replace => write!(f, " OR REPLACE"),
            ConflictClause::Rollback => write!(f, " OR ROLLBACK"),
        }
    }
}

/// An INSERT statement.
#[derive(Debug, Clone)]
pub struct InsertStmt {
    pub(crate) with_clause: Option<WithClause>,
    pub table: String,
    pub(crate) columns: Vec<String>,
    pub(crate) values: Vec<Vec<Expr>>,
    /// `INSERT ... SELECT`: the rows come from this query, and `values` is
    /// empty.
    pub(crate) select: Option<Box<SelectStmt>>,
    pub(crate) conflict: Option<ConflictClause>,
    /// `ON CONFLICT (...) DO ...`, printed after the VALUES rows.
    pub(crate) upsert: Option<UpsertClause>,
    /// The expressions of a RETURNING clause.
    pub(crate) returning: Option<Vec<Expr>>,
}

impl fmt::Display for InsertStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(with) = &self.with_clause {
            write!(f, "{with} ")?;
        }
        write!(f, "INSERT")?;
        if let Some(conflict) = &self.conflict {
            write!(f, "{conflict}")?;
        }
        write!(f, " INTO {}", self.table)?;

        if !self.columns.is_empty() {
            write!(f, " (")?;
            for (i, col) in self.columns.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{col}")?;
            }
            write!(f, ")")?;
        }

        if let Some(select) = &self.select {
            write!(f, " {select}")?;
        } else {
            write!(f, " VALUES ")?;
            for (i, row) in self.values.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "(")?;
                for (j, val) in row.iter().enumerate() {
                    if j > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{val}")?;
                }
                write!(f, ")")?;
            }
        }

        if let Some(upsert) = &self.upsert {
            write!(f, " {upsert}")?;
        }

        write_returning(f, self.returning.as_deref())
    }
}

/// Write ` RETURNING a, b` when `returning` is set.
fn write_returning(f: &mut fmt::Formatter<'_>, returning: Option<&[Expr]>) -> fmt::Result {
    if let Some(returning) = returning {
        write!(f, " RETURNING ")?;
        for (i, expr) in returning.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{expr}")?;
        }
    }
    Ok(())
}

/// An `ON CONFLICT` clause of an INSERT. It always names its conflict target,
/// because PostgreSQL requires one for DO UPDATE and SQLite accepts it.
#[derive(Debug, Clone)]
pub(crate) struct UpsertClause {
    /// The columns of a PRIMARY KEY, UNIQUE constraint or unique index.
    pub(crate) target: Vec<String>,
    pub(crate) action: UpsertAction,
}

/// What an `ON CONFLICT` clause does with the conflicting row.
#[derive(Debug, Clone)]
pub(crate) enum UpsertAction {
    Nothing,
    Update {
        sets: Vec<(String, Expr)>,
        where_clause: Option<Expr>,
    },
}

impl fmt::Display for UpsertClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ON CONFLICT ({})", self.target.join(", "))?;
        match &self.action {
            UpsertAction::Nothing => write!(f, " DO NOTHING"),
            UpsertAction::Update { sets, where_clause } => {
                write!(f, " DO UPDATE SET ")?;
                for (i, (col, val)) in sets.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{col} = {val}")?;
                }
                if let Some(where_clause) = where_clause {
                    write!(f, " WHERE {where_clause}")?;
                }
                Ok(())
            }
        }
    }
}

/// An UPDATE statement.
#[derive(Debug, Clone)]
pub struct UpdateStmt {
    pub(crate) with_clause: Option<WithClause>,
    pub table: String,
    pub(crate) alias: Option<String>,
    pub(crate) sets: Vec<(String, Expr)>,
    pub from: Option<FromClause>,
    pub(crate) joins: Vec<JoinClause>,
    pub(crate) where_clause: Option<Expr>,
    pub(crate) conflict: Option<ConflictClause>,
    pub(crate) returning: Option<Vec<Expr>>,
    /// Emit `NOT INDEXED` on the target and every FROM/JOIN table, forcing a
    /// rowid-order table scan. An `UPDATE ... FROM` where a target row matches
    /// several source rows uses one of them, and which one depends on the scan
    /// order the planner picks — Turso favors a covering index, SQLite a table
    /// scan, so the results differ. Pinning both engines to a table scan makes
    /// the choice deterministic.
    pub(crate) not_indexed: bool,
}

impl fmt::Display for UpdateStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(with) = &self.with_clause {
            write!(f, "{with} ")?;
        }
        write!(f, "UPDATE")?;
        if let Some(conflict) = &self.conflict {
            write!(f, "{conflict}")?;
        }
        // `NOT INDEXED` follows the (optional) alias on the target and on every
        // FROM/JOIN table, per the qualified-table-name grammar. It only
        // applies to real tables: a subquery source (`(SELECT ...)`) cannot
        // take it, so skip those.
        let not_indexed = |is_subquery: bool| -> &'static str {
            if self.not_indexed && !is_subquery {
                " NOT INDEXED"
            } else {
                ""
            }
        };

        write!(f, " {}", self.table)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        write!(
            f,
            "{}",
            not_indexed(self.table.trim_start().starts_with('('))
        )?;
        write!(f, " SET ")?;

        for (i, (col, val)) in self.sets.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{col} = {val}")?;
        }

        if let Some(from) = &self.from {
            write!(f, " FROM {}{}", group_starts(&self.joins), from.source)?;
            if let Some(alias) = &from.alias {
                write!(f, " AS {alias}")?;
            }
            write!(
                f,
                "{}",
                not_indexed(matches!(from.source, FromSource::Derived(_)))
            )?;
        }

        for join in &self.joins {
            if join.natural {
                write!(f, " NATURAL")?;
            }
            if join.join_type == JoinType::Comma {
                write!(f, ", {}", join.table)?;
            } else {
                write!(f, " {} {}", join.join_type, join.table)?;
            }
            if let Some(alias) = &join.alias {
                write!(f, " AS {alias}")?;
            }
            write!(
                f,
                "{}",
                not_indexed(join.table.trim_start().starts_with('('))
            )?;
            if let Some(constraint) = &join.constraint {
                write!(f, " {constraint}")?;
            }
            write_group_ends(f, join)?;
        }

        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }

        write_returning(f, self.returning.as_deref())
    }
}

fn group_starts(joins: &[JoinClause]) -> String {
    let group_count = joins.iter().map(|join| join.closed_groups.len()).sum();
    "(".repeat(group_count)
}

fn write_group_ends(f: &mut fmt::Formatter<'_>, join: &JoinClause) -> fmt::Result {
    for alias in &join.closed_groups {
        write!(f, ")")?;
        if let Some(alias) = alias {
            write!(f, " AS {alias}")?;
        }
    }
    Ok(())
}

/// A DELETE statement.
#[derive(Debug, Clone)]
pub struct DeleteStmt {
    pub(crate) with_clause: Option<WithClause>,
    pub table: String,
    pub(crate) where_clause: Option<Expr>,
    /// The expressions of a RETURNING clause.
    pub(crate) returning: Option<Vec<Expr>>,
}

impl fmt::Display for DeleteStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(with) = &self.with_clause {
            write!(f, "{with} ")?;
        }
        write!(f, "DELETE FROM {}", self.table)?;

        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }

        write_returning(f, self.returning.as_deref())
    }
}

/// A CREATE TABLE statement.
#[derive(Debug, Clone)]
pub struct CreateTableStmt {
    pub table: String,
    pub columns: Vec<ColumnDefStmt>,
    /// Table constraints, printed after the column definitions.
    pub constraints: Vec<TableConstraint>,
    pub(crate) if_not_exists: bool,
    pub(crate) strict: bool,
    pub(crate) temporary: Option<TemporaryKeyword>,
}

impl fmt::Display for CreateTableStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE ")?;
        if let Some(keyword) = self.temporary {
            write!(f, "{keyword} ")?;
        }
        write!(f, "TABLE ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{} (", self.table)?;

        for (i, col) in self.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{col}")?;
        }

        for constraint in &self.constraints {
            write!(f, ", {constraint}")?;
        }

        write!(f, ")")?;

        if self.strict {
            write!(f, " STRICT")?;
        }

        Ok(())
    }
}

/// A table constraint of a CREATE TABLE statement.
#[derive(Debug, Clone)]
pub enum TableConstraint {
    /// `PRIMARY KEY (a, b)`.
    PrimaryKey(Vec<String>),
    /// `UNIQUE (a, b)`.
    Unique(Vec<String>),
    /// `FOREIGN KEY (a, b) REFERENCES ...`.
    ForeignKey {
        columns: Vec<String>,
        references: ForeignKeyClause,
    },
}

impl fmt::Display for TableConstraint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableConstraint::PrimaryKey(columns) => {
                write!(f, "PRIMARY KEY ({})", columns.join(", "))
            }
            TableConstraint::Unique(columns) => write!(f, "UNIQUE ({})", columns.join(", ")),
            TableConstraint::ForeignKey {
                columns,
                references,
            } => write!(f, "FOREIGN KEY ({}) {references}", columns.join(", ")),
        }
    }
}

/// The `REFERENCES` part of a foreign key: the parent key and the actions.
#[derive(Debug, Clone)]
pub struct ForeignKeyClause {
    /// The schema of the parent table. Only the PostgreSQL dialect sets it,
    /// because SQLite looks the parent up in the child's database and does
    /// not accept a qualified name here.
    pub parent_schema: Option<String>,
    pub parent_table: String,
    /// The parent key columns. Empty means the parent's primary key.
    pub parent_columns: Vec<String>,
    /// `None` omits the clause, which means NO ACTION.
    pub on_delete: Option<FkAction>,
    /// `None` omits the clause, which means NO ACTION.
    pub on_update: Option<FkAction>,
    /// `DEFERRABLE INITIALLY DEFERRED`. Only the SQLite dialect sets it.
    pub deferred: bool,
}

impl fmt::Display for ForeignKeyClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "REFERENCES ")?;
        if let Some(schema) = &self.parent_schema {
            write!(f, "{schema}.")?;
        }
        write!(f, "{}", self.parent_table)?;
        if !self.parent_columns.is_empty() {
            write!(f, "({})", self.parent_columns.join(", "))?;
        }
        if let Some(action) = self.on_delete {
            write!(f, " ON DELETE {action}")?;
        }
        if let Some(action) = self.on_update {
            write!(f, " ON UPDATE {action}")?;
        }
        if self.deferred {
            write!(f, " DEFERRABLE INITIALLY DEFERRED")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TemporaryKeyword {
    Temp,
    Temporary,
}

impl fmt::Display for TemporaryKeyword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TemporaryKeyword::Temp => write!(f, "TEMP"),
            TemporaryKeyword::Temporary => write!(f, "TEMPORARY"),
        }
    }
}

/// A column definition in CREATE TABLE.
#[derive(Debug, Clone)]
pub struct ColumnDefStmt {
    pub(crate) name: String,
    pub data_type: DataType,
    /// The type name to write in place of the name of `data_type`, such as
    /// DECIMAL(10,2) for a NUMERIC column or ANY for an untyped column of a
    /// STRICT table.
    pub type_name: Option<&'static str>,
    pub primary_key: bool,
    pub not_null: bool,
    pub(crate) unique: bool,
    pub default: Option<Expr>,
    pub(crate) check: Option<Expr>,
    /// `GENERATED ALWAYS AS (<expr>) STORED`. `None` means a regular column.
    /// When this is `Some`, `default`, `not_null`, and `unique` must all be unset.
    pub(crate) generated: Option<Expr>,
    /// A column `REFERENCES` clause.
    pub references: Option<ForeignKeyClause>,
}

impl fmt::Display for ColumnDefStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.type_name {
            Some(type_name) => write!(f, "{} {type_name}", self.name)?,
            None if self.data_type == DataType::Any => write!(f, "{}", self.name)?,
            None => write!(f, "{} {}", self.name, self.data_type)?,
        }

        if self.primary_key {
            write!(f, " PRIMARY KEY")?;
        }

        if self.generated.is_none() {
            if self.not_null && !self.primary_key {
                write!(f, " NOT NULL")?;
            }

            if self.unique && !self.primary_key {
                write!(f, " UNIQUE")?;
            }

            if let Some(default) = &self.default {
                write!(f, " DEFAULT ({default})")?;
            }
        }

        if let Some(check) = &self.check {
            write!(f, " CHECK ({check})")?;
        }

        if let Some(expr) = &self.generated {
            write!(f, " GENERATED ALWAYS AS ({expr}) STORED")?;
        }

        if let Some(references) = &self.references {
            write!(f, " {references}")?;
        }

        Ok(())
    }
}

/// A DROP TABLE statement.
#[derive(Debug, Clone)]
pub struct DropTableStmt {
    pub table: String,
    pub(crate) if_exists: bool,
}

impl fmt::Display for DropTableStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP TABLE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.table)
    }
}

/// An ALTER TABLE statement.
#[derive(Debug, Clone)]
pub struct AlterTableStmt {
    pub table: String,
    pub action: AlterTableAction,
}

impl fmt::Display for AlterTableStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ALTER TABLE {} {}", self.table, self.action)
    }
}

/// An action in an ALTER TABLE statement.
#[derive(Debug, Clone, strum::EnumDiscriminants)]
#[strum_discriminants(name(AlterTableActionKind), vis(pub(crate)))]
pub enum AlterTableAction {
    /// RENAME TO new_name
    RenameTo(String),
    /// ADD COLUMN column_def
    AddColumn(Box<ColumnDefStmt>),
    /// DROP COLUMN column_name
    DropColumn(String),
    /// RENAME COLUMN old_name TO new_name
    RenameColumn { old_name: String, new_name: String },
    // TODO: ADD alter column later
}

impl fmt::Display for AlterTableAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlterTableAction::RenameTo(new_name) => write!(f, "RENAME TO {new_name}"),
            AlterTableAction::AddColumn(col) => write!(f, "ADD COLUMN {col}"),
            AlterTableAction::DropColumn(col_name) => write!(f, "DROP COLUMN {col_name}"),
            AlterTableAction::RenameColumn { old_name, new_name } => {
                write!(f, "RENAME COLUMN {old_name} TO {new_name}")
            }
        }
    }
}

/// A CREATE INDEX statement.
//
// NOTE: SQLite's grammar does NOT accept TEMP / TEMPORARY on CREATE
// INDEX. Temp indexes come from either the `temp.` name qualifier or
// from indexing a temp table. Do not add a `temporary` field here —
// the oracle would score "both errored" as a pass and the fuzzer
// would silently burn its statement budget.
#[derive(Debug, Clone)]
pub struct CreateIndexStmt {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub(crate) if_not_exists: bool,
}

impl fmt::Display for CreateIndexStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.unique {
            write!(f, "UNIQUE ")?;
        }
        write!(f, "INDEX ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{} ON {} (", self.name, self.table)?;

        for (i, col) in self.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{col}")?;
        }

        write!(f, ")")
    }
}

/// A DROP INDEX statement.
#[derive(Debug, Clone)]
pub struct DropIndexStmt {
    pub name: String,
    pub(crate) if_exists: bool,
}

impl fmt::Display for DropIndexStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP INDEX ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)
    }
}

/// A PRAGMA foreign_key_list statement.
#[derive(Debug, Clone)]
pub struct PragmaForeignKeyListStmt {
    pub(crate) database: Option<String>,
    pub table: String,
}

impl fmt::Display for PragmaForeignKeyListStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let table = self.table.replace('\'', "''");
        match &self.database {
            Some(database) => write!(f, "PRAGMA {database}.foreign_key_list('{table}')"),
            None => write!(f, "PRAGMA foreign_key_list('{table}')"),
        }
    }
}

/// A CREATE TRIGGER statement.
#[derive(Debug, Clone)]
pub struct CreateTriggerStmt {
    pub(crate) name: String,
    /// **Must** be unqualified. The schema on which the trigger fires
    /// is determined by `temporary` (TEMP triggers can target tables in
    /// any schema) or by the schema of the non-temp trigger itself.
    /// SQLite's grammar does NOT accept `CREATE TRIGGER ... ON temp.t`
    /// — the qualifier belongs on the trigger NAME.
    pub table: String,
    pub(crate) timing: TriggerTiming,
    pub(crate) event: TriggerEvent,
    pub(crate) for_each_row: bool,
    pub(crate) when_clause: Option<Expr>,
    pub body: Vec<TriggerStmt>,
    pub(crate) if_not_exists: bool,
    /// When true, emit `CREATE TEMP TRIGGER`. TEMP triggers live in
    /// the temp schema regardless of their name's qualifier and can
    /// target tables in any attached database.
    pub(crate) temporary: bool,
}

impl fmt::Display for CreateTriggerStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.temporary {
            write!(f, "CREATE TEMP TRIGGER ")?;
        } else {
            write!(f, "CREATE TRIGGER ")?;
        }
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(
            f,
            "{} {} {} ON {}",
            self.name, self.timing, self.event, self.table
        )?;

        if self.for_each_row {
            write!(f, " FOR EACH ROW")?;
        }

        if let Some(when) = &self.when_clause {
            write!(f, " WHEN {when}")?;
        }

        write!(f, " BEGIN ")?;
        for stmt in &self.body {
            write!(f, "{stmt}; ")?;
        }
        write!(f, "END")
    }
}

/// Trigger timing (BEFORE, AFTER, INSTEAD OF).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
    Before,
    After,
    InsteadOf,
}

impl fmt::Display for TriggerTiming {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TriggerTiming::Before => write!(f, "BEFORE"),
            TriggerTiming::After => write!(f, "AFTER"),
            TriggerTiming::InsteadOf => write!(f, "INSTEAD OF"),
        }
    }
}

/// Trigger event (INSERT, UPDATE, DELETE).
#[derive(Debug, Clone, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(name(TriggerEventKind))]
pub enum TriggerEvent {
    Insert,
    Update(Vec<String>), // Optional column list for UPDATE OF
    Delete,
}

impl fmt::Display for TriggerEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TriggerEvent::Insert => write!(f, "INSERT"),
            TriggerEvent::Update(cols) => {
                write!(f, "UPDATE")?;
                if !cols.is_empty() {
                    write!(f, " OF ")?;
                    for (i, col) in cols.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "{col}")?;
                    }
                }
                Ok(())
            }
            TriggerEvent::Delete => write!(f, "DELETE"),
        }
    }
}

/// A statement that can appear in a trigger body.
#[derive(Debug, Clone, strum::EnumDiscriminants)]
#[strum_discriminants(name(TriggerBodyStmtKind))]
pub enum TriggerStmt {
    Insert(InsertStmt),
    Update(UpdateStmt),
    Delete(DeleteStmt),
    Select(Box<SelectStmt>),
}

impl fmt::Display for TriggerStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TriggerStmt::Insert(s) => write!(f, "{s}"),
            TriggerStmt::Update(s) => write!(f, "{s}"),
            TriggerStmt::Delete(s) => write!(f, "{s}"),
            TriggerStmt::Select(s) => write!(f, "{s}"),
        }
    }
}

/// A DROP TRIGGER statement.
#[derive(Debug, Clone)]
pub struct DropTriggerStmt {
    pub(crate) name: String,
    pub(crate) if_exists: bool,
}

impl fmt::Display for DropTriggerStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP TRIGGER ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)
    }
}

/// A CREATE VIEW statement.
#[derive(Debug, Clone)]
pub struct CreateViewStmt {
    /// The view name. A view in `aux` has `aux.` before its name. A TEMP
    /// view has no `temp.` before its name: `temporary` makes it a TEMP view.
    pub(crate) name: String,
    /// `CREATE TEMP VIEW`.
    pub(crate) temporary: bool,
    pub(crate) if_not_exists: bool,
    /// The column names after the view name. Empty: the columns take the
    /// names of the result columns of the query.
    pub(crate) columns: Vec<String>,
    pub(crate) select: SelectStmt,
}

impl fmt::Display for CreateViewStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.temporary {
            write!(f, "TEMP ")?;
        }
        write!(f, "VIEW ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        if !self.columns.is_empty() {
            write!(f, " ({})", self.columns.join(", "))?;
        }
        write!(f, " AS {}", self.select)
    }
}

/// A DROP VIEW statement.
#[derive(Debug, Clone)]
pub struct DropViewStmt {
    /// The view name, with the database before it when it is not the main
    /// database.
    pub(crate) name: String,
    pub(crate) if_exists: bool,
}

impl fmt::Display for DropViewStmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP VIEW ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)
    }
}

// =============================================================================
// Expressions
// =============================================================================

/// A SQL expression.
#[derive(Debug, Clone, strum::EnumDiscriminants)]
#[strum_discriminants(name(ExprKind))]
#[strum_discriminants(derive(Hash, strum::EnumIter, strum::Display))]
pub enum Expr {
    ColumnRef(ColumnRef),
    Literal(Literal),
    BinaryOp(Box<BinaryOpExpr>),
    UnaryOp(Box<UnaryOpExpr>),
    FunctionCall(FunctionCallExpr),
    Subquery(Box<SelectStmt>),
    Case(Box<CaseExpr>),
    Cast(Box<CastExpr>),
    Between(Box<BetweenExpr>),
    InList(Box<InListExpr>),
    InSubquery(Box<InSubqueryExpr>),
    IsNull(Box<IsNullExpr>),
    Exists(Box<ExistsExpr>),
    Parenthesized(Box<Expr>),
    /// ARRAY[expr, expr, ...] — array literal constructor
    ArrayLiteral(ArrayLiteralExpr),
    /// `expr[n]` — array subscript
    ArraySubscript(Box<ArraySubscriptExpr>),
    /// `func(args) OVER (PARTITION BY ... ORDER BY ...)`.
    WindowFunction(Box<WindowFunctionExpr>),
    /// expr COLLATE collation_name
    Collate(Box<CollateExpr>),
    /// RAISE(ABORT|FAIL|IGNORE|ROLLBACK, error_message) — triggers only
    Raise(Box<RaiseExpr>),
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Expr::ColumnRef(c) => write!(f, "{c}"),
            Expr::Literal(l) => write!(f, "{l}"),
            Expr::BinaryOp(b) => write!(f, "{b}"),
            Expr::UnaryOp(u) => write!(f, "{u}"),
            Expr::FunctionCall(fc) => write!(f, "{fc}"),
            Expr::Subquery(s) => write!(f, "({s})"),
            Expr::Case(c) => write!(f, "{c}"),
            Expr::Cast(c) => write!(f, "{c}"),
            Expr::Between(b) => write!(f, "{b}"),
            Expr::InList(i) => write!(f, "{i}"),
            Expr::InSubquery(i) => write!(f, "{i}"),
            Expr::IsNull(i) => write!(f, "{i}"),
            Expr::Exists(e) => write!(f, "{e}"),
            Expr::Parenthesized(e) => write!(f, "({e})"),
            Expr::ArrayLiteral(a) => write!(f, "{a}"),
            Expr::ArraySubscript(a) => write!(f, "{a}"),
            Expr::WindowFunction(w) => write!(f, "{w}"),
            Expr::Raise(r) => write!(f, "{r}"),
            // Stubs
            Expr::Collate(_) => todo!("COLLATE expression generation"),
        }
    }
}

// Recording constructors for Expr
impl Expr {
    /// Create a column reference (records to context).
    pub(crate) fn column_ref(ctx: &mut Context, table: Option<String>, column: String) -> Self {
        ctx.record(ExprKind::ColumnRef);
        Expr::ColumnRef(ColumnRef { table, column })
    }

    /// Create a literal (records to context).
    pub(crate) fn literal(ctx: &mut Context, lit: Literal) -> Self {
        ctx.record(ExprKind::Literal);
        Expr::Literal(lit)
    }

    /// Create a binary operation (records to context).
    pub(crate) fn binary_op(ctx: &mut Context, left: Expr, op: BinOp, right: Expr) -> Self {
        ctx.record(ExprKind::BinaryOp);
        Expr::BinaryOp(Box::new(BinaryOpExpr {
            left,
            op,
            right,
            escape: None,
        }))
    }

    /// Create `left LIKE right [ESCAPE escape]` or `left GLOB right` (records
    /// to context).
    pub(crate) fn pattern_match(
        ctx: &mut Context,
        left: Expr,
        op: BinOp,
        right: Expr,
        escape: Option<char>,
    ) -> Self {
        assert!(matches!(op, BinOp::Like | BinOp::Glob));
        assert!(escape.is_none() || matches!(op, BinOp::Like));
        ctx.record(ExprKind::BinaryOp);
        Expr::BinaryOp(Box::new(BinaryOpExpr {
            left,
            op,
            right,
            escape,
        }))
    }

    /// Create a unary operation (records to context).
    pub(crate) fn unary_op(ctx: &mut Context, op: UnaryOp, operand: Expr) -> Self {
        ctx.record(ExprKind::UnaryOp);
        Expr::UnaryOp(Box::new(UnaryOpExpr { op, operand }))
    }

    /// Create a function call (records to context).
    pub(crate) fn function_call(ctx: &mut Context, name: String, args: Vec<Expr>) -> Self {
        ctx.record(ExprKind::FunctionCall);
        Expr::FunctionCall(FunctionCallExpr {
            name,
            args,
            star: false,
            distinct: false,
            order_by: Vec::new(),
            filter: None,
        })
    }

    /// Create a `COUNT(*)` call (records to context).
    pub(crate) fn count_star(ctx: &mut Context) -> Self {
        ctx.record(ExprKind::FunctionCall);
        Expr::FunctionCall(FunctionCallExpr {
            name: "COUNT".to_string(),
            args: Vec::new(),
            star: true,
            distinct: false,
            order_by: Vec::new(),
            filter: None,
        })
    }

    /// Create a function call with a FILTER clause (records to context).
    pub fn function_call_with_filter(
        ctx: &mut Context,
        name: String,
        args: Vec<Expr>,
        filter: Expr,
    ) -> Self {
        ctx.record(ExprKind::FunctionCall);
        Expr::FunctionCall(FunctionCallExpr {
            name,
            args,
            star: false,
            distinct: false,
            order_by: Vec::new(),
            filter: Some(Box::new(filter)),
        })
    }

    /// Create a subquery (records to context).
    pub(crate) fn subquery(ctx: &mut Context, select: SelectStmt) -> Self {
        ctx.record(ExprKind::Subquery);
        Expr::Subquery(Box::new(select))
    }

    /// Create a CASE expression (records to context).
    pub(crate) fn case_expr(
        ctx: &mut Context,
        operand: Option<Expr>,
        when_clauses: Vec<(Expr, Expr)>,
        else_clause: Option<Expr>,
    ) -> Self {
        ctx.record(ExprKind::Case);
        Expr::Case(Box::new(CaseExpr {
            operand: operand.map(Box::new),
            when_clauses,
            else_clause: else_clause.map(Box::new),
        }))
    }

    /// Create a CAST expression (records to context).
    pub(crate) fn cast(ctx: &mut Context, expr: Expr, target_type: DataType) -> Self {
        ctx.record(ExprKind::Cast);
        Expr::Cast(Box::new(CastExpr {
            expr,
            target_type,
            type_name: None,
        }))
    }

    /// Create a CAST expression that writes `type_name`, such as
    /// `double precision`, as the target type (records to context).
    pub(crate) fn cast_as(
        ctx: &mut Context,
        expr: Expr,
        target_type: DataType,
        type_name: &'static str,
    ) -> Self {
        ctx.record(ExprKind::Cast);
        Expr::Cast(Box::new(CastExpr {
            expr,
            target_type,
            type_name: Some(type_name),
        }))
    }

    /// Create a BETWEEN expression (records to context).
    pub(crate) fn between(
        ctx: &mut Context,
        expr: Expr,
        low: Expr,
        high: Expr,
        negated: bool,
    ) -> Self {
        ctx.record(ExprKind::Between);
        Expr::Between(Box::new(BetweenExpr {
            expr,
            low,
            high,
            negated,
        }))
    }

    /// Create an IN list expression (records to context).
    pub(crate) fn in_list(ctx: &mut Context, expr: Expr, list: Vec<Expr>, negated: bool) -> Self {
        ctx.record(ExprKind::InList);
        Expr::InList(Box::new(InListExpr {
            expr,
            list,
            negated,
        }))
    }

    /// Create an IS NULL expression (records to context).
    pub(crate) fn is_null(ctx: &mut Context, expr: Expr, negated: bool) -> Self {
        ctx.record(ExprKind::IsNull);
        Expr::IsNull(Box::new(IsNullExpr { expr, negated }))
    }

    /// Create an EXISTS expression (records to context).
    pub(crate) fn exists(ctx: &mut Context, subquery: SelectStmt, negated: bool) -> Self {
        ctx.record(ExprKind::Exists);
        Expr::Exists(Box::new(ExistsExpr { subquery, negated }))
    }

    /// Create an IN subquery expression (records to context).
    pub(crate) fn in_subquery(
        ctx: &mut Context,
        expr: Expr,
        subquery: SelectStmt,
        negated: bool,
    ) -> Self {
        ctx.record(ExprKind::InSubquery);
        Expr::InSubquery(Box::new(InSubqueryExpr {
            expr,
            subquery,
            negated,
        }))
    }

    /// Create a parenthesized expression (does not record - it's just grouping).
    pub(crate) fn parenthesized(expr: Expr) -> Self {
        Expr::Parenthesized(Box::new(expr))
    }

    /// Create a window function expression (records to context).
    pub(crate) fn window_function(
        ctx: &mut Context,
        name: String,
        args: Vec<Expr>,
        partition_by: Vec<Expr>,
        order_by: Vec<(Expr, OrderDirection)>,
        frame: Option<WindowFrame>,
    ) -> Self {
        ctx.record(ExprKind::WindowFunction);
        Expr::WindowFunction(Box::new(WindowFunctionExpr {
            name,
            args,
            partition_by,
            order_by,
            frame,
        }))
    }

    /// Create a COLLATE expression (stub — records to context).
    pub fn collate(ctx: &mut Context) -> Self {
        ctx.record(ExprKind::Collate);
        todo!("COLLATE expression generation")
    }

    /// Create a `RAISE(...)` expression, which only a trigger body can run
    /// (records to context).
    pub(crate) fn raise(ctx: &mut Context, action: RaiseAction) -> Self {
        ctx.record(ExprKind::Raise);
        Expr::Raise(Box::new(RaiseExpr { action }))
    }

    /// Create an array literal expression (records to context).
    pub(crate) fn array_literal(ctx: &mut Context, elements: Vec<Expr>) -> Self {
        ctx.record(ExprKind::ArrayLiteral);
        Expr::ArrayLiteral(ArrayLiteralExpr { elements })
    }

    /// Create an array subscript expression (records to context).
    pub(crate) fn array_subscript(ctx: &mut Context, array: Expr, index: Expr) -> Self {
        ctx.record(ExprKind::ArraySubscript);
        Expr::ArraySubscript(Box::new(ArraySubscriptExpr { array, index }))
    }
}

/// A column reference.
#[derive(Debug, Clone)]
pub struct ColumnRef {
    pub table: Option<String>,
    pub(crate) column: String,
}

impl fmt::Display for ColumnRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(table) = &self.table {
            write!(f, "{table}.")?;
        }
        write!(f, "{}", self.column)
    }
}

/// A literal value.
#[derive(Debug, Clone)]
pub enum Literal {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
    /// `TRUE` or `FALSE`. Only the PostgreSQL dialect generates it.
    Boolean(bool),
}

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Literal::Null => write!(f, "NULL"),
            Literal::Integer(i) => write!(f, "{i}"),
            Literal::Real(r) => {
                if r.is_infinite() || r.is_nan() {
                    write!(f, "NULL")
                } else {
                    let value = r.to_string();
                    write!(f, "{value}")?;
                    if !value.contains(['.', 'e', 'E']) {
                        write!(f, ".0")?;
                    }
                    Ok(())
                }
            }
            Literal::Text(s) => {
                // Escape single quotes
                let escaped = s.replace('\'', "''");
                write!(f, "'{escaped}'")
            }
            Literal::Blob(b) => {
                write!(f, "X'")?;
                for byte in b {
                    write!(f, "{byte:02X}")?;
                }
                write!(f, "'")
            }
            Literal::Boolean(b) => f.write_str(if *b { "TRUE" } else { "FALSE" }),
        }
    }
}

/// A binary operation.
#[derive(Debug, Clone)]
pub struct BinaryOpExpr {
    pub(crate) left: Expr,
    pub(crate) op: BinOp,
    pub(crate) right: Expr,
    /// The ESCAPE character of a LIKE expression.
    escape: Option<char>,
}

impl fmt::Display for BinaryOpExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The ESCAPE operand extends over a following binary operator
        // (`a LIKE b ESCAPE '!' + c` escapes with `'!' + c`), and an enclosing
        // unary operator does not parenthesize its operand, so a LIKE with
        // ESCAPE is always parenthesized.
        if self.escape.is_some() {
            write!(f, "(")?;
        }
        if matches!(self.left, Expr::BinaryOp(_)) {
            write!(f, "({})", self.left)?;
        } else {
            write!(f, "{}", self.left)?;
        }
        write!(f, " {} ", self.op)?;
        if matches!(self.right, Expr::BinaryOp(_)) {
            write!(f, "({})", self.right)?;
        } else {
            write!(f, "{}", self.right)?;
        }
        match self.escape {
            Some('\'') => write!(f, " ESCAPE '''')"),
            Some(c) => write!(f, " ESCAPE '{c}')"),
            None => Ok(()),
        }
    }
}

/// Binary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    // Comparison
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    // Logical
    And,
    Or,
    // Arithmetic
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    // String
    Concat,
    Like,
    Glob,
    // Bitwise (stubs — weight 0)
    BitAnd,
    BitOr,
    LeftShift,
    RightShift,
    // Null-safe comparison
    Is,
    IsNot,
    /// PostgreSQL's form of `IS NOT`.
    IsDistinctFrom,
    /// PostgreSQL's form of `IS`.
    IsNotDistinctFrom,
    // Pattern matching (stub — weight 0)
    Regexp,
    // Array operators
    ArrayContains,
    ContainedBy,
    ArrayOverlap,
}

impl fmt::Display for BinOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BinOp::Eq => write!(f, "="),
            BinOp::Ne => write!(f, "!="),
            BinOp::Lt => write!(f, "<"),
            BinOp::Le => write!(f, "<="),
            BinOp::Gt => write!(f, ">"),
            BinOp::Ge => write!(f, ">="),
            BinOp::And => write!(f, "AND"),
            BinOp::Or => write!(f, "OR"),
            BinOp::Add => write!(f, "+"),
            BinOp::Sub => write!(f, "-"),
            BinOp::Mul => write!(f, "*"),
            BinOp::Div => write!(f, "/"),
            BinOp::Mod => write!(f, "%"),
            BinOp::Concat => write!(f, "||"),
            BinOp::Like => write!(f, "LIKE"),
            BinOp::Glob => write!(f, "GLOB"),
            // Stubs
            BinOp::BitAnd => write!(f, "&"),
            BinOp::BitOr => write!(f, "|"),
            BinOp::LeftShift => write!(f, "<<"),
            BinOp::RightShift => write!(f, ">>"),
            BinOp::Is => write!(f, "IS"),
            BinOp::IsNot => write!(f, "IS NOT"),
            BinOp::IsDistinctFrom => write!(f, "IS DISTINCT FROM"),
            BinOp::IsNotDistinctFrom => write!(f, "IS NOT DISTINCT FROM"),
            BinOp::Regexp => write!(f, "REGEXP"),
            BinOp::ArrayContains => write!(f, "@>"),
            BinOp::ContainedBy => write!(f, "<@"),
            BinOp::ArrayOverlap => write!(f, "&&"),
        }
    }
}

impl BinOp {
    /// Returns comparison operators.
    ///
    /// `IS` / `IS NOT` are here because they are ordinary comparisons that happen
    /// to compare NULLs as equal, and because `IS` seeks an index the same way `=`
    /// does — so leaving them out hid a whole class of query plans.
    pub(crate) fn comparison() -> &'static [BinOp] {
        &[
            BinOp::Eq,
            BinOp::Ne,
            BinOp::Lt,
            BinOp::Le,
            BinOp::Gt,
            BinOp::Ge,
            BinOp::Is,
            BinOp::IsNot,
        ]
    }

    /// Returns logical operators.
    pub(crate) fn logical() -> &'static [BinOp] {
        &[BinOp::And, BinOp::Or]
    }

    /// Returns arithmetic operators.
    pub(crate) fn arithmetic() -> &'static [BinOp] {
        &[BinOp::Add, BinOp::Sub, BinOp::Mul, BinOp::Div, BinOp::Mod]
    }

    /// Returns string operators.
    pub fn string() -> &'static [BinOp] {
        &[BinOp::Concat, BinOp::Like, BinOp::Glob]
    }

    /// Returns bitwise operators.
    pub fn bitwise() -> &'static [BinOp] {
        &[
            BinOp::BitAnd,
            BinOp::BitOr,
            BinOp::LeftShift,
            BinOp::RightShift,
        ]
    }

    /// Returns array operators (excludes ContainedBy — no parser support for `<@`).
    pub(crate) fn array() -> &'static [BinOp] {
        &[BinOp::ArrayContains, BinOp::ArrayOverlap]
    }

    /// Returns true if this is a comparison operator.
    pub fn is_comparison(&self) -> bool {
        matches!(
            self,
            BinOp::Eq
                | BinOp::Ne
                | BinOp::Lt
                | BinOp::Le
                | BinOp::Gt
                | BinOp::Ge
                | BinOp::Is
                | BinOp::IsNot
                | BinOp::IsDistinctFrom
                | BinOp::IsNotDistinctFrom
        )
    }

    /// Returns true if this is a logical operator.
    pub fn is_logical(&self) -> bool {
        matches!(self, BinOp::And | BinOp::Or)
    }
}

/// A unary operation.
#[derive(Debug, Clone)]
pub struct UnaryOpExpr {
    op: UnaryOp,
    pub(crate) operand: Expr,
}

impl fmt::Display for UnaryOpExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.op {
            // Without the space, two nested minus operators become `--`,
            // which starts a SQL comment and hides the rest of the statement.
            UnaryOp::Neg => write!(f, "- {}", self.operand),
            UnaryOp::Not => write!(f, "NOT {}", self.operand),
            UnaryOp::BitNot => write!(f, "~{}", self.operand),
        }
    }
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Not,
    BitNot,
}

/// A function call.
#[derive(Debug, Clone)]
pub struct FunctionCallExpr {
    pub(crate) name: String,
    pub args: Vec<Expr>,
    /// True for a call written with `*` in place of arguments, as in `COUNT(*)`.
    /// `args` is empty when this is true.
    star: bool,
    pub(crate) distinct: bool,
    pub(crate) order_by: Vec<OrderByItem>,
    pub(crate) filter: Option<Box<Expr>>,
}

impl fmt::Display for FunctionCallExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(", self.name)?;
        if self.star {
            write!(f, "*")?;
        }
        if self.distinct {
            write!(f, "DISTINCT ")?;
        }
        for (i, arg) in self.args.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{arg}")?;
        }
        if !self.order_by.is_empty() {
            write!(f, " ORDER BY ")?;
            for (i, item) in self.order_by.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{item}")?;
            }
        }
        write!(f, ")")?;
        if let Some(filter_expr) = &self.filter {
            write!(f, " FILTER (WHERE {filter_expr})")?;
        }
        Ok(())
    }
}

impl FunctionCallExpr {
    fn inputs(&self) -> impl Iterator<Item = &Expr> {
        self.args
            .iter()
            .chain(self.order_by.iter().map(|item| &item.expr))
            .chain(self.filter.as_deref())
    }
}

/// A CASE expression.
#[derive(Debug, Clone)]
pub struct CaseExpr {
    operand: Option<Box<Expr>>,
    when_clauses: Vec<(Expr, Expr)>,
    else_clause: Option<Box<Expr>>,
}

impl fmt::Display for CaseExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CASE")?;
        if let Some(op) = &self.operand {
            write!(f, " {op}")?;
        }
        for (when_expr, then_expr) in &self.when_clauses {
            write!(f, " WHEN {when_expr} THEN {then_expr}")?;
        }
        if let Some(else_expr) = &self.else_clause {
            write!(f, " ELSE {else_expr}")?;
        }
        write!(f, " END")
    }
}

/// A CAST expression.
#[derive(Debug, Clone)]
pub struct CastExpr {
    expr: Expr,
    target_type: DataType,
    /// The type name to write in place of the name of `target_type`.
    type_name: Option<&'static str>,
}

impl fmt::Display for CastExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.type_name {
            Some(type_name) => write!(f, "CAST({} AS {type_name})", self.expr),
            None => write!(f, "CAST({} AS {})", self.expr, self.target_type),
        }
    }
}

/// A BETWEEN expression.
#[derive(Debug, Clone)]
pub struct BetweenExpr {
    expr: Expr,
    pub(crate) low: Expr,
    pub(crate) high: Expr,
    negated: bool,
}

impl fmt::Display for BetweenExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if self.negated {
            write!(f, " NOT")?;
        }
        write!(f, " BETWEEN {} AND {}", self.low, self.high)
    }
}

/// An IN list expression.
#[derive(Debug, Clone)]
pub struct InListExpr {
    expr: Expr,
    list: Vec<Expr>,
    negated: bool,
}

impl fmt::Display for InListExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if self.negated {
            write!(f, " NOT")?;
        }
        write!(f, " IN (")?;
        for (i, item) in self.list.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{item}")?;
        }
        write!(f, ")")
    }
}

/// An IS NULL expression.
#[derive(Debug, Clone)]
pub struct IsNullExpr {
    expr: Expr,
    negated: bool,
}

impl fmt::Display for IsNullExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if self.negated {
            write!(f, " IS NOT NULL")
        } else {
            write!(f, " IS NULL")
        }
    }
}

/// An EXISTS expression.
#[derive(Debug, Clone)]
pub struct ExistsExpr {
    subquery: SelectStmt,
    negated: bool,
}

impl fmt::Display for ExistsExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.negated {
            write!(f, "NOT ")?;
        }
        write!(f, "EXISTS ({})", self.subquery)
    }
}

/// An IN subquery expression.
#[derive(Debug, Clone)]
pub struct InSubqueryExpr {
    expr: Expr,
    subquery: SelectStmt,
    negated: bool,
}

// =============================================================================
// Stub expression types (not yet generated)
// =============================================================================

/// Window frame mode emitted by the SQL generator.
#[derive(Debug, Clone, Copy)]
pub(crate) enum WindowFrameMode {
    Rows,
    Groups,
    Range,
}

impl fmt::Display for WindowFrameMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rows => write!(f, "ROWS"),
            Self::Groups => write!(f, "GROUPS"),
            Self::Range => write!(f, "RANGE"),
        }
    }
}

/// One boundary of a generated window frame.
#[derive(Debug, Clone, Copy)]
pub(crate) enum WindowFrameBoundary {
    UnboundedPreceding,
    Preceding(u64),
    CurrentRow,
    Following(u64),
    UnboundedFollowing,
}

impl fmt::Display for WindowFrameBoundary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnboundedPreceding => write!(f, "UNBOUNDED PRECEDING"),
            Self::Preceding(offset) => write!(f, "{offset} PRECEDING"),
            Self::CurrentRow => write!(f, "CURRENT ROW"),
            Self::Following(offset) => write!(f, "{offset} FOLLOWING"),
            Self::UnboundedFollowing => write!(f, "UNBOUNDED FOLLOWING"),
        }
    }
}

/// Rows omitted from a generated window frame before aggregate evaluation.
#[derive(Debug, Clone, Copy)]
pub(crate) enum WindowFrameExclude {
    NoOthers,
    CurrentRow,
    Group,
    Ties,
}

impl fmt::Display for WindowFrameExclude {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOthers => write!(f, "NO OTHERS"),
            Self::CurrentRow => write!(f, "CURRENT ROW"),
            Self::Group => write!(f, "GROUP"),
            Self::Ties => write!(f, "TIES"),
        }
    }
}

/// A generated `ROWS`/`GROUPS`/`RANGE BETWEEN ... AND ...` clause.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WindowFrame {
    pub(crate) mode: WindowFrameMode,
    pub(crate) start: WindowFrameBoundary,
    pub(crate) end: WindowFrameBoundary,
    pub(crate) exclude: Option<WindowFrameExclude>,
}

impl fmt::Display for WindowFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} BETWEEN {} AND {}", self.mode, self.start, self.end)?;
        if let Some(exclude) = self.exclude {
            write!(f, " EXCLUDE {exclude}")?;
        }
        Ok(())
    }
}

/// A window function expression: `func(args) OVER (...)`.
#[derive(Debug, Clone)]
pub struct WindowFunctionExpr {
    pub(crate) name: String,
    pub args: Vec<Expr>,
    /// Optional list of partition expressions.
    partition_by: Vec<Expr>,
    /// Optional list of order-by expressions with direction.
    order_by: Vec<(Expr, OrderDirection)>,
    /// Optional explicit frame clause.
    pub(crate) frame: Option<WindowFrame>,
}

impl fmt::Display for WindowFunctionExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(", self.name)?;
        for (i, arg) in self.args.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{arg}")?;
        }
        write!(f, ") OVER (")?;
        let mut first_clause = true;
        if !self.partition_by.is_empty() {
            write!(f, "PARTITION BY ")?;
            for (i, e) in self.partition_by.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{e}")?;
            }
            first_clause = false;
        }
        if !self.order_by.is_empty() {
            if !first_clause {
                write!(f, " ")?;
            }
            write!(f, "ORDER BY ")?;
            for (i, (e, dir)) in self.order_by.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{e} {dir}")?;
            }
            first_clause = false;
        }
        if let Some(frame) = self.frame {
            if !first_clause {
                write!(f, " ")?;
            }
            write!(f, "{frame}")?;
        }
        write!(f, ")")
    }
}

/// A COLLATE expression (stub).
#[derive(Debug, Clone)]
pub struct CollateExpr;

/// A `RAISE(...)` expression of a trigger body.
#[derive(Debug, Clone)]
pub struct RaiseExpr {
    action: RaiseAction,
}

/// What a `RAISE` does to the statement that fired the trigger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RaiseAction {
    /// Skip the rest of the trigger and the change of the row that fired
    /// it; the statement goes on.
    Ignore,
    /// Fail the statement with the message and undo its changes.
    Abort(String),
    /// Fail the statement with the message and roll back the transaction.
    Rollback(String),
}

impl fmt::Display for RaiseExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (keyword, message) = match &self.action {
            RaiseAction::Ignore => return write!(f, "RAISE(IGNORE)"),
            RaiseAction::Abort(message) => ("ABORT", message),
            RaiseAction::Rollback(message) => ("ROLLBACK", message),
        };
        let message = Literal::Text(message.clone());
        write!(f, "RAISE({keyword}, {message})")
    }
}

/// An array literal expression: ARRAY[expr, expr, ...]
#[derive(Debug, Clone)]
pub struct ArrayLiteralExpr {
    elements: Vec<Expr>,
}

impl fmt::Display for ArrayLiteralExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ARRAY[")?;
        for (i, elem) in self.elements.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{elem}")?;
        }
        write!(f, "]")
    }
}

/// An array subscript expression: `expr[index]`
#[derive(Debug, Clone)]
pub struct ArraySubscriptExpr {
    array: Expr,
    index: Expr,
}

impl fmt::Display for ArraySubscriptExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}[{}]", self.array, self.index)
    }
}

impl fmt::Display for InSubqueryExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if self.negated {
            write!(f, " NOT")?;
        }
        write!(f, " IN ({})", self.subquery)
    }
}

// =============================================================================
// Names of tables
// =============================================================================

impl TriggerStmt {
    /// Add to `names` the name of each table or view that the statement
    /// names: the target of a write, the items of FROM clauses and joins,
    /// and the same in its subqueries and CTEs. The name of a CTE that a
    /// FROM clause reads counts too.
    pub(crate) fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        match self {
            TriggerStmt::Insert(stmt) => stmt.add_table_names(names),
            TriggerStmt::Update(stmt) => stmt.add_table_names(names),
            TriggerStmt::Delete(stmt) => stmt.add_table_names(names),
            TriggerStmt::Select(stmt) => stmt.add_table_names(names),
        }
    }
}

impl InsertStmt {
    fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        add_cte_table_names(self.with_clause.as_ref(), names);
        names.push(&self.table);
        for value in self.values.iter().flatten() {
            value.add_table_names(names);
        }
        if let Some(select) = &self.select {
            select.add_table_names(names);
        }
        if let Some(UpsertClause {
            action: UpsertAction::Update { sets, where_clause },
            ..
        }) = &self.upsert
        {
            for (_, value) in sets {
                value.add_table_names(names);
            }
            if let Some(condition) = where_clause {
                condition.add_table_names(names);
            }
        }
        for expr in self.returning.iter().flatten() {
            expr.add_table_names(names);
        }
    }
}

impl UpdateStmt {
    fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        add_cte_table_names(self.with_clause.as_ref(), names);
        names.push(&self.table);
        for (_, value) in &self.sets {
            value.add_table_names(names);
        }
        if let Some(from) = &self.from {
            from.add_table_names(names);
        }
        for join in &self.joins {
            join.add_table_names(names);
        }
        if let Some(condition) = &self.where_clause {
            condition.add_table_names(names);
        }
        for expr in self.returning.iter().flatten() {
            expr.add_table_names(names);
        }
    }
}

impl DeleteStmt {
    fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        add_cte_table_names(self.with_clause.as_ref(), names);
        names.push(&self.table);
        if let Some(condition) = &self.where_clause {
            condition.add_table_names(names);
        }
        for expr in self.returning.iter().flatten() {
            expr.add_table_names(names);
        }
    }
}

impl SelectStmt {
    fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        add_cte_table_names(self.with_clause.as_ref(), names);
        for column in &self.columns {
            column.expr.add_table_names(names);
        }
        if let Some(from) = &self.from {
            from.add_table_names(names);
        }
        for join in &self.joins {
            join.add_table_names(names);
        }
        if let Some(condition) = &self.where_clause {
            condition.add_table_names(names);
        }
        if let Some(group_by) = &self.group_by {
            for expr in &group_by.exprs {
                expr.add_table_names(names);
            }
            if let Some(having) = &group_by.having {
                having.add_table_names(names);
            }
        }
        for arm in &self.compounds {
            for column in &arm.columns {
                column.expr.add_table_names(names);
            }
            if let Some(from) = &arm.from {
                from.add_table_names(names);
            }
            if let Some(condition) = &arm.where_clause {
                condition.add_table_names(names);
            }
        }
        for item in &self.order_by {
            item.expr.add_table_names(names);
        }
    }
}

/// Add to `names` the tables that the queries of the CTEs of `with` name.
fn add_cte_table_names<'a>(with: Option<&'a WithClause>, names: &mut Vec<&'a str>) {
    for cte in with.iter().flat_map(|with| &with.ctes) {
        cte.query.add_table_names(names);
    }
}

impl FromClause {
    fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        match &self.source {
            FromSource::Table(name) => names.push(name),
            FromSource::Derived(select) => select.add_table_names(names),
        }
    }
}

impl JoinClause {
    fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        names.push(&self.table);
        if let Some(JoinConstraint::On(condition)) = &self.constraint {
            condition.add_table_names(names);
        }
    }
}

impl Expr {
    /// Add to `names` the tables and views that the subqueries of the
    /// expression name (see [`TriggerStmt::add_table_names`]).
    pub(crate) fn add_table_names<'a>(&'a self, names: &mut Vec<&'a str>) {
        match self {
            Expr::ColumnRef(_) | Expr::Literal(_) | Expr::Collate(_) | Expr::Raise(_) => {}
            Expr::BinaryOp(op) => {
                op.left.add_table_names(names);
                op.right.add_table_names(names);
            }
            Expr::UnaryOp(op) => op.operand.add_table_names(names),
            Expr::FunctionCall(call) => {
                for arg in &call.args {
                    arg.add_table_names(names);
                }
                for item in &call.order_by {
                    item.expr.add_table_names(names);
                }
                if let Some(filter) = &call.filter {
                    filter.add_table_names(names);
                }
            }
            Expr::Subquery(select) => select.add_table_names(names),
            Expr::Case(case) => {
                if let Some(operand) = &case.operand {
                    operand.add_table_names(names);
                }
                for (when, then) in &case.when_clauses {
                    when.add_table_names(names);
                    then.add_table_names(names);
                }
                if let Some(other) = &case.else_clause {
                    other.add_table_names(names);
                }
            }
            Expr::Cast(cast) => cast.expr.add_table_names(names),
            Expr::Between(between) => {
                between.expr.add_table_names(names);
                between.low.add_table_names(names);
                between.high.add_table_names(names);
            }
            Expr::InList(in_list) => {
                in_list.expr.add_table_names(names);
                for item in &in_list.list {
                    item.add_table_names(names);
                }
            }
            Expr::InSubquery(in_subquery) => {
                in_subquery.expr.add_table_names(names);
                in_subquery.subquery.add_table_names(names);
            }
            Expr::IsNull(is_null) => is_null.expr.add_table_names(names),
            Expr::Exists(exists) => exists.subquery.add_table_names(names),
            Expr::Parenthesized(inner) => inner.add_table_names(names),
            Expr::ArrayLiteral(array) => {
                for element in &array.elements {
                    element.add_table_names(names);
                }
            }
            Expr::ArraySubscript(subscript) => {
                subscript.array.add_table_names(names);
                subscript.index.add_table_names(names);
            }
            Expr::WindowFunction(window) => {
                for arg in &window.args {
                    arg.add_table_names(names);
                }
                for expr in &window.partition_by {
                    expr.add_table_names(names);
                }
                for (expr, _) in &window.order_by {
                    expr.add_table_names(names);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_literal_display() {
        assert_eq!(Literal::Null.to_string(), "NULL");
        assert_eq!(Literal::Integer(42).to_string(), "42");
        assert_eq!(Literal::Real(3.5).to_string(), "3.5");
        assert_eq!(Literal::Text("hello".to_string()).to_string(), "'hello'");
        assert_eq!(Literal::Text("it's".to_string()).to_string(), "'it''s'");
        assert_eq!(Literal::Blob(vec![0xDE, 0xAD]).to_string(), "X'DEAD'");
    }

    #[test]
    fn real_literal_display_preserves_type_and_value() {
        for value in [
            0.0,
            -0.0,
            1.0,
            -42.0,
            3.5,
            1e20,
            1e-20,
            f64::MAX,
            f64::MIN_POSITIVE,
        ] {
            let sql = Literal::Real(value).to_string();
            assert!(sql.contains(['.', 'e', 'E']), "{sql} is an integer literal");
            assert_eq!(sql.parse::<f64>().unwrap().to_bits(), value.to_bits());
        }
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(Literal::Real(value).to_string(), "NULL");
        }
    }

    #[test]
    fn binary_op_display_preserves_left_operand_grouping() {
        let expr = BinaryOpExpr {
            left: Expr::BinaryOp(Box::new(BinaryOpExpr {
                left: Expr::Literal(Literal::Integer(1)),
                op: BinOp::Add,
                escape: None,
                right: Expr::Literal(Literal::Integer(2)),
            })),
            op: BinOp::Mul,
            escape: None,
            right: Expr::Literal(Literal::Integer(3)),
        };
        assert_eq!(expr.to_string(), "(1 + 2) * 3");
    }

    #[test]
    fn column_display_writes_the_type_name() {
        let column = |data_type, type_name| ColumnDefStmt {
            name: "c".to_string(),
            data_type,
            type_name,
            primary_key: false,
            not_null: true,
            unique: false,
            default: None,
            check: None,
            generated: None,
            references: None,
        };
        assert_eq!(column(DataType::Any, None).to_string(), "c NOT NULL");
        assert_eq!(
            column(DataType::Any, Some("ANY")).to_string(),
            "c ANY NOT NULL"
        );
        assert_eq!(
            column(DataType::Numeric, Some("DECIMAL(10,2)")).to_string(),
            "c DECIMAL(10,2) NOT NULL"
        );
    }

    #[test]
    fn like_display_writes_the_escape_clause() {
        let expr = BinaryOpExpr {
            left: Expr::Literal(Literal::Text("a%".to_string())),
            op: BinOp::Like,
            right: Expr::Literal(Literal::Text("a!%".to_string())),
            escape: Some('!'),
        };
        assert_eq!(expr.to_string(), "('a%' LIKE 'a!%' ESCAPE '!')");
    }

    #[test]
    fn like_with_escape_under_unary_operator_keeps_its_escape_operand() {
        let like = Expr::BinaryOp(Box::new(BinaryOpExpr {
            left: Expr::Literal(Literal::Text("a".to_string())),
            op: BinOp::Like,
            right: Expr::Literal(Literal::Text("a".to_string())),
            escape: Some('#'),
        }));
        let expr = BinaryOpExpr {
            left: Expr::UnaryOp(Box::new(UnaryOpExpr {
                op: UnaryOp::Neg,
                operand: like,
            })),
            op: BinOp::Add,
            right: Expr::Literal(Literal::Integer(1)),
            escape: None,
        };
        assert_eq!(expr.to_string(), "- ('a' LIKE 'a' ESCAPE '#') + 1");
    }

    #[test]
    fn binary_op_display_preserves_right_operand_grouping() {
        let expr = BinaryOpExpr {
            left: Expr::Literal(Literal::Integer(9)),
            op: BinOp::Sub,
            escape: None,
            right: Expr::BinaryOp(Box::new(BinaryOpExpr {
                left: Expr::Literal(Literal::Integer(3)),
                op: BinOp::Sub,
                escape: None,
                right: Expr::Literal(Literal::Integer(1)),
            })),
        };
        assert_eq!(expr.to_string(), "9 - (3 - 1)");
    }

    #[test]
    fn nested_minus_does_not_start_a_comment() {
        let expr = Expr::UnaryOp(Box::new(UnaryOpExpr {
            op: UnaryOp::Neg,
            operand: Expr::UnaryOp(Box::new(UnaryOpExpr {
                op: UnaryOp::Neg,
                operand: Expr::Literal(Literal::Integer(1)),
            })),
        }));

        assert_eq!(expr.to_string(), "- - 1");
    }

    #[test]
    fn test_select_display() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "name".to_string(),
                }),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("users".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: Some(10),
            offset: None,
        };

        assert_eq!(select.to_string(), "SELECT name FROM users LIMIT 10");
    }

    #[test]
    fn derived_table_unordered_limit_is_reported() {
        let column = |name: &str| SelectColumn {
            expr: Expr::ColumnRef(ColumnRef {
                table: None,
                column: name.to_string(),
            }),
            alias: None,
        };
        let inner = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![column("name")],
            from: Some(FromClause {
                source: FromSource::Table("users".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: Some(1),
            offset: Some(1),
        };
        let outer = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![column("name")],
            from: Some(FromClause {
                source: FromSource::Derived(Box::new(inner)),
                alias: Some("derived".to_string()),
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert_eq!(
            outer.to_string(),
            "SELECT name FROM (SELECT name FROM users LIMIT 1 OFFSET 1) AS derived"
        );
        assert_eq!(
            outer.unordered_limit_reason(),
            Some("limit_without_order_by")
        );
    }

    #[test]
    fn test_select_distinct_display() {
        let select = SelectStmt {
            with_clause: None,
            distinct: true,
            columns: vec![SelectColumn {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "name".to_string(),
                }),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("users".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert_eq!(select.to_string(), "SELECT DISTINCT name FROM users");
    }

    #[test]
    fn test_select_with_join_display() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("users".to_string()),
                alias: Some("u".to_string()),
            }),
            joins: vec![JoinClause {
                join_type: JoinType::Inner,
                natural: false,
                table: "orders".to_string(),
                alias: Some("o".to_string()),
                constraint: Some(JoinConstraint::On(Expr::ColumnRef(ColumnRef {
                    table: Some("u".to_string()),
                    column: "id".to_string(),
                }))),
                closed_groups: vec![],
            }],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert_eq!(
            select.to_string(),
            "SELECT * FROM users AS u JOIN orders AS o ON u.id"
        );
    }

    #[test]
    fn select_displays_right_full_natural_and_using() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("a".to_string()),
                alias: None,
            }),
            joins: vec![
                JoinClause {
                    join_type: JoinType::Right,
                    natural: false,
                    table: "b".to_string(),
                    alias: None,
                    constraint: Some(JoinConstraint::Using(vec!["x".to_string()])),
                    closed_groups: vec![],
                },
                JoinClause {
                    join_type: JoinType::Full,
                    natural: true,
                    table: "c".to_string(),
                    alias: None,
                    constraint: None,
                    closed_groups: vec![],
                },
            ],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert_eq!(
            select.to_string(),
            "SELECT * FROM a RIGHT JOIN b USING (x) NATURAL FULL JOIN c"
        );
    }

    #[test]
    fn test_insert_display() {
        let mut ctx = Context::new_with_seed(42);
        let insert = InsertStmt {
            with_clause: None,
            table: "users".to_string(),
            columns: vec!["name".to_string(), "age".to_string()],
            values: vec![vec![
                Expr::literal(&mut ctx, Literal::Text("Alice".to_string())),
                Expr::literal(&mut ctx, Literal::Integer(30)),
            ]],
            conflict: None,
            upsert: None,
            select: None,
            returning: None,
        };

        assert_eq!(
            insert.to_string(),
            "INSERT INTO users (name, age) VALUES ('Alice', 30)"
        );
    }

    #[test]
    fn update_from_not_indexed_display() {
        let mut ctx = Context::new_with_seed(42);
        let stmt = UpdateStmt {
            with_clause: None,
            table: "t".to_string(),
            alias: None,
            sets: vec![(
                "v".to_string(),
                Expr::literal(&mut ctx, Literal::Integer(1)),
            )],
            from: Some(FromClause {
                source: FromSource::Table("s".to_string()),
                alias: None,
            }),
            joins: vec![JoinClause {
                join_type: JoinType::Inner,
                natural: false,
                table: "j".to_string(),
                alias: None,
                constraint: None,
                closed_groups: vec![],
            }],
            where_clause: None,
            conflict: None,
            returning: None,
            not_indexed: true,
        };
        assert_eq!(
            stmt.to_string(),
            "UPDATE t NOT INDEXED SET v = 1 FROM s NOT INDEXED JOIN j NOT INDEXED"
        );
    }

    #[test]
    fn update_from_not_indexed_skips_subquery_source() {
        let mut ctx = Context::new_with_seed(42);
        // NOT INDEXED is not valid on a subquery source, so it must be omitted
        // there while still applying to the real target table.
        let stmt = UpdateStmt {
            with_clause: None,
            table: "t".to_string(),
            alias: None,
            sets: vec![(
                "v".to_string(),
                Expr::literal(&mut ctx, Literal::Integer(1)),
            )],
            from: Some(FromClause {
                source: FromSource::Derived(Box::new(SelectStmt {
                    with_clause: None,
                    distinct: false,
                    columns: vec![SelectColumn {
                        expr: Expr::ColumnRef(ColumnRef {
                            table: None,
                            column: "k".to_string(),
                        }),
                        alias: None,
                    }],
                    from: Some(FromClause {
                        source: FromSource::Table("s".to_string()),
                        alias: None,
                    }),
                    joins: vec![],
                    where_clause: None,
                    group_by: None,
                    compounds: vec![],
                    order_by: vec![],
                    limit: None,
                    offset: None,
                })),
                alias: Some("x".to_string()),
            }),
            joins: vec![],
            where_clause: None,
            conflict: None,
            returning: None,
            not_indexed: true,
        };
        assert_eq!(
            stmt.to_string(),
            "UPDATE t NOT INDEXED SET v = 1 FROM (SELECT k FROM s) AS x"
        );
    }

    #[test]
    fn test_binary_op_display() {
        let mut ctx = Context::new_with_seed(42);
        let left = Expr::literal(&mut ctx, Literal::Integer(1));
        let right = Expr::literal(&mut ctx, Literal::Integer(2));
        let expr = Expr::binary_op(&mut ctx, left, BinOp::Add, right);

        assert_eq!(expr.to_string(), "1 + 2");
    }

    #[test]
    fn test_case_display() {
        let mut ctx = Context::new_with_seed(42);
        let when_expr = Expr::literal(&mut ctx, Literal::Integer(1));
        let then_expr = Expr::literal(&mut ctx, Literal::Text("one".to_string()));
        let else_expr = Expr::literal(&mut ctx, Literal::Text("other".to_string()));
        let case = Expr::case_expr(
            &mut ctx,
            None,
            vec![(when_expr, then_expr)],
            Some(else_expr),
        );

        assert_eq!(case.to_string(), "CASE WHEN 1 THEN 'one' ELSE 'other' END");
    }

    #[test]
    fn test_has_unordered_limit_for_constant_order_by() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: Expr::Literal(Literal::Integer(1)),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::Literal(Literal::Integer(1)),
                direction: OrderDirection::Asc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert!(select.has_unordered_limit());
    }

    #[test]
    fn test_has_unordered_limit_false_for_column_order_by() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "id".to_string(),
                }),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "id".to_string(),
                }),
                direction: OrderDirection::Asc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert!(!select.has_unordered_limit());
    }

    #[test]
    fn test_unordered_limit_reason_for_scalar_subquery_order_by() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "id".to_string(),
                }),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::BinaryOp(Box::new(BinaryOpExpr {
                    left: Expr::ColumnRef(ColumnRef {
                        table: None,
                        column: "id".to_string(),
                    }),
                    op: BinOp::Or,
                    escape: None,
                    right: Expr::Subquery(Box::new(SelectStmt {
                        with_clause: None,
                        distinct: false,
                        columns: vec![SelectColumn {
                            expr: Expr::Literal(Literal::Integer(1)),
                            alias: None,
                        }],
                        from: None,
                        joins: vec![],
                        where_clause: None,
                        group_by: None,
                        compounds: vec![],
                        order_by: vec![],
                        limit: Some(1),
                        offset: None,
                    })),
                })),
                direction: OrderDirection::Desc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert!(select.has_unordered_limit());
        assert_eq!(
            select.unordered_limit_reason(),
            Some("limit_order_by_scalar_subquery")
        );
    }

    #[test]
    fn test_unordered_limit_reason_for_constant_order_by() {
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "id".to_string(),
                }),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::Literal(Literal::Integer(1)),
                direction: OrderDirection::Asc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert_eq!(
            select.unordered_limit_reason(),
            Some("limit_constant_order_by")
        );
    }

    #[test]
    fn test_cte_display() {
        let cte = CteDefinition {
            name: "cte_0".to_string(),
            column_aliases: vec![],
            materialization: CteMaterialization::Default,
            query: SelectStmt {
                with_clause: None,
                distinct: false,
                columns: vec![SelectColumn {
                    expr: Expr::Literal(Literal::Integer(1)),
                    alias: None,
                }],
                from: None,
                joins: vec![],
                where_clause: None,
                group_by: None,
                compounds: vec![],
                order_by: vec![],
                limit: None,
                offset: None,
            },
        };

        assert_eq!(cte.to_string(), "cte_0 AS (SELECT 1)");
    }

    #[test]
    fn test_with_clause_display() {
        let wc = WithClause {
            ctes: vec![
                CteDefinition {
                    name: "cte_0".to_string(),
                    column_aliases: vec![],
                    materialization: CteMaterialization::Default,
                    query: SelectStmt {
                        with_clause: None,
                        distinct: false,
                        columns: vec![SelectColumn {
                            expr: Expr::Literal(Literal::Integer(1)),
                            alias: Some("x".to_string()),
                        }],
                        from: None,
                        joins: vec![],
                        where_clause: None,
                        group_by: None,
                        compounds: vec![],
                        order_by: vec![],
                        limit: None,
                        offset: None,
                    },
                },
                CteDefinition {
                    name: "cte_1".to_string(),
                    column_aliases: vec!["a".to_string(), "b".to_string()],
                    materialization: CteMaterialization::Default,
                    query: SelectStmt {
                        with_clause: None,
                        distinct: false,
                        columns: vec![SelectColumn {
                            expr: Expr::Literal(Literal::Integer(2)),
                            alias: None,
                        }],
                        from: None,
                        joins: vec![],
                        where_clause: None,
                        group_by: None,
                        compounds: vec![],
                        order_by: vec![],
                        limit: None,
                        offset: None,
                    },
                },
            ],
        };

        assert_eq!(
            wc.to_string(),
            "WITH cte_0 AS (SELECT 1 AS x), cte_1(a, b) AS (SELECT 2)"
        );
    }

    #[test]
    fn test_select_with_cte_display() {
        let select = SelectStmt {
            with_clause: Some(WithClause {
                ctes: vec![CteDefinition {
                    name: "cte_0".to_string(),
                    column_aliases: vec![],
                    materialization: CteMaterialization::Default,
                    query: SelectStmt {
                        with_clause: None,
                        distinct: false,
                        columns: vec![SelectColumn {
                            expr: Expr::Literal(Literal::Integer(1)),
                            alias: Some("x".to_string()),
                        }],
                        from: None,
                        joins: vec![],
                        where_clause: None,
                        group_by: None,
                        compounds: vec![],
                        order_by: vec![],
                        limit: None,
                        offset: None,
                    },
                }],
            }),
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("cte_0".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert_eq!(
            select.to_string(),
            "WITH cte_0 AS (SELECT 1 AS x) SELECT * FROM cte_0"
        );
    }

    #[test]
    fn test_insert_with_cte_display() {
        let mut ctx = Context::new_with_seed(42);
        let insert = InsertStmt {
            with_clause: Some(WithClause {
                ctes: vec![CteDefinition {
                    name: "cte_0".to_string(),
                    column_aliases: vec![],
                    materialization: CteMaterialization::Default,
                    query: SelectStmt {
                        with_clause: None,
                        distinct: false,
                        columns: vec![SelectColumn {
                            expr: Expr::Literal(Literal::Integer(1)),
                            alias: None,
                        }],
                        from: None,
                        joins: vec![],
                        where_clause: None,
                        group_by: None,
                        compounds: vec![],
                        order_by: vec![],
                        limit: None,
                        offset: None,
                    },
                }],
            }),
            table: "users".to_string(),
            columns: vec!["id".to_string()],
            values: vec![vec![Expr::literal(&mut ctx, Literal::Integer(1))]],
            conflict: None,
            upsert: None,
            select: None,
            returning: None,
        };

        let sql = insert.to_string();
        assert!(sql.starts_with("WITH cte_0 AS (SELECT 1) INSERT INTO users"));
    }

    #[test]
    fn test_materialization_display() {
        assert_eq!(CteMaterialization::Default.to_string(), "");
        assert_eq!(
            CteMaterialization::Materialized.to_string(),
            "MATERIALIZED "
        );
        assert_eq!(
            CteMaterialization::NotMaterialized.to_string(),
            "NOT MATERIALIZED "
        );
    }

    #[test]
    fn test_unordered_limit_in_cte_detected() {
        let select = SelectStmt {
            with_clause: Some(WithClause {
                ctes: vec![CteDefinition {
                    name: "cte_0".to_string(),
                    column_aliases: vec![],
                    materialization: CteMaterialization::Default,
                    query: SelectStmt {
                        with_clause: None,
                        distinct: false,
                        columns: vec![SelectColumn {
                            expr: Expr::Literal(Literal::Integer(1)),
                            alias: None,
                        }],
                        from: Some(FromClause {
                            source: FromSource::Table("t".to_string()),
                            alias: None,
                        }),
                        joins: vec![],
                        where_clause: None,
                        group_by: None,
                        compounds: vec![],
                        order_by: vec![],
                        limit: Some(5),
                        offset: None,
                    },
                }],
            }),
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("cte_0".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert!(select.has_unordered_limit());
        assert_eq!(
            select.unordered_limit_reason(),
            Some("limit_without_order_by")
        );
    }

    #[test]
    fn test_non_unique_order_by_detected() {
        use crate::schema::{ColumnDef, Schema, Table};

        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("status", DataType::Integer),
                ],
            )],
            indexes: vec![],
            triggers: vec![],
            views: vec![],
            attached_databases: vec![],
        };

        // ORDER BY non-unique column with LIMIT → should be detected
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "status".to_string(),
                }),
                direction: OrderDirection::Desc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert_eq!(
            select.non_unique_order_by_reason(&schema),
            Some("limit_non_unique_order_by")
        );

        // The same SELECT as a subquery in FROM. Only the check of ORDER BY
        // ties finds its LIMIT: it has ORDER BY, so it is not unordered.
        let outer = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Derived(Box::new(select)),
                alias: Some("derived".to_string()),
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };
        assert_eq!(outer.unordered_limit_reason(), None);
        assert_eq!(
            outer.non_unique_order_by_reason(&schema),
            Some("limit_non_unique_order_by")
        );
    }

    #[test]
    fn test_non_unique_order_by_not_detected_for_pk() {
        use crate::schema::{ColumnDef, Schema, Table};

        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            )],
            indexes: vec![],
            triggers: vec![],
            views: vec![],
            attached_databases: vec![],
        };

        // ORDER BY primary key with LIMIT → deterministic, no detection
        let select = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "id".to_string(),
                }),
                direction: OrderDirection::Asc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert_eq!(select.non_unique_order_by_reason(&schema), None);
    }

    #[test]
    fn test_non_unique_order_by_detected_for_pk_not_selected_with_distinct() {
        use crate::schema::{ColumnDef, Schema, Table};

        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            )],
            indexes: vec![],
            triggers: vec![],
            views: vec![],
            attached_databases: vec![],
        };
        let column = |name: &str| {
            Expr::ColumnRef(ColumnRef {
                table: None,
                column: name.to_string(),
            })
        };
        let select = |columns: Vec<&str>| SelectStmt {
            with_clause: None,
            distinct: true,
            columns: columns
                .into_iter()
                .map(|name| SelectColumn {
                    expr: column(name),
                    alias: None,
                })
                .collect(),
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: column("id"),
                direction: OrderDirection::Asc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        assert_eq!(
            select(vec!["name"]).non_unique_order_by_reason(&schema),
            Some("limit_non_unique_order_by")
        );
        assert_eq!(
            select(vec!["name", "id"]).non_unique_order_by_reason(&schema),
            None
        );
        assert_eq!(select(vec![]).non_unique_order_by_reason(&schema), None);
    }

    #[test]
    fn test_create_temp_table_display() {
        let stmt = CreateTableStmt {
            table: "t".to_string(),
            columns: vec![ColumnDefStmt {
                name: "id".to_string(),
                data_type: DataType::Integer,
                type_name: None,
                primary_key: true,
                not_null: true,
                unique: false,
                default: None,
                check: None,
                generated: None,
                references: None,
            }],
            constraints: Vec::new(),
            if_not_exists: false,
            strict: false,
            temporary: Some(TemporaryKeyword::Temp),
        };

        assert_eq!(
            stmt.to_string(),
            "CREATE TEMP TABLE t (id INTEGER PRIMARY KEY)"
        );
    }

    #[test]
    fn test_non_unique_order_by_in_nested_subquery() {
        use crate::schema::{ColumnDef, Schema, Table};

        let schema = Schema {
            tables: vec![Table::new(
                "t",
                vec![
                    ColumnDef::new("a", DataType::Integer).primary_key(),
                    ColumnDef::new("b", DataType::Text),
                ],
            )],
            indexes: vec![],
            triggers: vec![],
            views: vec![],
            attached_databases: vec![],
        };

        // Nested scalar subquery with non-unique ORDER BY + LIMIT
        let inner = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "a".to_string(),
                }),
                alias: None,
            }],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: None,
            group_by: None,
            compounds: vec![],
            order_by: vec![OrderByItem {
                expr: Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: "b".to_string(),
                }),
                direction: OrderDirection::Desc,
                nulls: None,
            }],
            limit: Some(1),
            offset: None,
        };

        // Outer query with the subquery in WHERE - no LIMIT itself
        let outer = SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![],
            from: Some(FromClause {
                source: FromSource::Table("t".to_string()),
                alias: None,
            }),
            joins: vec![],
            where_clause: Some(Expr::Subquery(Box::new(inner))),
            group_by: None,
            compounds: vec![],
            order_by: vec![],
            limit: None,
            offset: None,
        };

        assert_eq!(
            outer.non_unique_order_by_reason(&schema),
            Some("limit_non_unique_order_by")
        );
    }
}
