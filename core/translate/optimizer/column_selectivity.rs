//! The selectivity of a condition on one column, from the statistics of the
//! column that ANALYZE collects with `PRAGMA analyze_options`.
//!
//! [crate::column_stats::selectivity] has the rules, which are the rules of
//! PostgreSQL. This module decides if the statistics of a column apply to a
//! condition, and it gives the constant of the condition to the rule. The
//! statistics apply only when these three statements are true:
//!
//! - The table is in the main database, and ANALYZE collected statistics
//!   for the column that still apply to it
//!   ([crate::stats::AnalyzeStats::column_stats]).
//! - The comparison uses the affinity and the collation of the column. The
//!   statistics have the stored values of the column in the order of its
//!   collation. These are the two tests that say if an index on the column
//!   can serve the condition.
//! - The other side is a constant at planning time: a literal, a literal
//!   with a sign, or arithmetic on such values. PostgreSQL has the same
//!   limit: its rules read the value of a `Const` node. For each other
//!   value, for example a parameter or a column of another table, `=` and
//!   `<>` get the rule for a value that is not known, as in PostgreSQL
//!   (var_eq_non_const()).
//!
//! A condition to which the statistics do not apply keeps the estimate that
//! it has without them.
//!
//! The estimate of a join on equal columns reads the statistics of the two
//! columns together ([ColumnEstimate::join_selectivity]).

use crate::ast;
use crate::column_stats::selectivity::Inequality;
use crate::column_stats::{ColumnStats, RowSample, StoredRowSample};
use crate::namespace::NamespaceRef;
use crate::schema::{Column, Schema, Table};
use crate::translate::alter::{apply_affinity_to_value, literal_default_value};
use crate::translate::collate::{CollationSeq, TextCollation};
use crate::translate::emitter::Resolver;
use crate::translate::expr::unwrap_parens;
use crate::translate::expr::KeyUse;
use crate::translate::plan::JoinedTable;
use crate::types::{AsValueRef, Value};
use crate::util::parse_negated_numeric_literal;
use crate::vdbe::affinity::Affinity;
use std::sync::Arc;

/// The statistics of one column of a table of a statement, for the estimates
/// of the conditions on the column.
pub(super) struct ColumnEstimate<'a> {
    stats: &'a ColumnStats,
    /// The number of rows of the table at this time.
    table_rows: f64,
    column: &'a Column,
}

impl<'a> ColumnEstimate<'a> {
    /// The statistics of `column` of `table`, or `None` if the optimizer
    /// cannot use them.
    pub(super) fn of(
        schema: &'a Schema,
        resolver: &Resolver,
        table: &JoinedTable,
        column: &'a Column,
    ) -> Option<Self> {
        // The name of a subquery or of a virtual table can be the name of a
        // table that has statistics.
        if resolver.ignore_column_stats
            || !matches!(table.table, Table::BTree(_))
            || table.namespace != NamespaceRef::root_of(crate::MAIN_DB_ID)
        {
            return None;
        }
        let table_name = table.table.name();
        let stats = schema.analyze_stats.column_stats(table_name, column)?;
        let table_rows = schema
            .analyze_stats
            .table_stats(table.namespace.id, table_name)?
            .row_count?;
        Some(Self {
            stats,
            table_rows: table_rows as f64,
            column,
        })
    }

    /// The part of the rows that pass two bounds on the column, which have
    /// the estimates `low` and `high`.
    pub(super) fn range_pair(&self, low: f64, high: f64) -> f64 {
        self.at_least_one_row(self.stats.range_pair_selectivity(low, high))
    }

    /// A condition keeps at least one row of the table. PostgreSQL has this
    /// limit for the rows of a table after its conditions (clamp_row_est()
    /// of `src/backend/optimizer/path/costsize.c`: "force the estimate to be
    /// at least one row ... to avoid possible divide-by-zero when
    /// interpolating costs"). The optimizer has a selectivity for each
    /// condition and no row count of a table after its conditions, so the
    /// limit is here. Without it, a condition with the estimate 0 makes the
    /// cost of each plan of the rest of a join equal.
    pub(super) fn at_least_one_row(&self, selectivity: f64) -> f64 {
        selectivity.max(1.0 / self.table_rows.max(1.0))
    }

    /// The part of the rows of the table that pass `column <operator> probe`
    /// for the operator of `key_use`, or `None` if the statistics do not
    /// apply to the condition.
    pub(super) fn comparison(&self, key_use: &KeyUse, probe: &ast::Expr) -> Option<f64> {
        self.comparison_of_stored_values(key_use, probe)
            .map(|selectivity| self.at_least_one_row(selectivity))
    }

    fn comparison_of_stored_values(&self, key_use: &KeyUse, probe: &ast::Expr) -> Option<f64> {
        use ast::Operator::{
            Equals, Greater, GreaterEquals, Is, IsNot, Less, LessEquals, NotEquals,
        };
        if !self.compares_stored_values(key_use) {
            return None;
        }
        let (stats, rows) = (self.stats, self.table_rows);
        let operator = key_use.operator.as_ast_operator()?;
        let Some(value) = self.constant_probe(key_use, probe) else {
            // "Search is for a value that we do not know a priori"
            // (var_eq_non_const()). A range with such a value keeps the
            // estimate without statistics, as in PostgreSQL.
            return match operator {
                Equals => Some(stats.equal_unknown_selectivity(false, rows)),
                NotEquals => Some(stats.equal_unknown_selectivity(true, rows)),
                _ => None,
            };
        };
        let inequality = match operator {
            Equals => return Some(stats.equal_selectivity(&value, false, rows)),
            NotEquals => return Some(stats.equal_selectivity(&value, true, rows)),
            // IS and IS NOT are `=` and `<>` for which NULL is a value.
            Is if matches!(value, Value::Null) => return Some(stats.null_selectivity(false)),
            IsNot if matches!(value, Value::Null) => return Some(stats.null_selectivity(true)),
            Is => return Some(stats.equal_selectivity(&value, false, rows)),
            // A row with NULL passes `column IS NOT value`. PostgreSQL has
            // this estimate for IS DISTINCT FROM (clause_selectivity_ext()
            // of clausesel.c: "the contained operator is "=" not "<>", so we
            // must negate the result").
            IsNot => return Some(1.0 - stats.equal_selectivity(&value, false, rows)),
            Less => Inequality::Less,
            LessEquals => Inequality::LessOrEqual,
            Greater => Inequality::Greater,
            GreaterEquals => Inequality::GreaterOrEqual,
            _ => return None,
        };
        Some(stats.comparison_selectivity(inequality, &value, rows))
    }

    /// The part of the rows of the table that pass `column IN (values)`, or
    /// `column NOT IN (values)` with `negate`. `key_use` is that of the
    /// comparison of the column with one value. `None` if the statistics do
    /// not apply to the condition.
    pub(super) fn in_list<'e>(
        &self,
        key_use: &KeyUse,
        values: impl Iterator<Item = &'e ast::Expr>,
        negate: bool,
    ) -> Option<f64> {
        if !self.compares_stored_values(key_use) {
            return None;
        }
        let (stats, rows) = (self.stats, self.table_rows);
        let mut has_null = false;
        let mut equal = Vec::new();
        for probe in values {
            equal.push(match self.constant_probe(key_use, probe) {
                Some(value) => {
                    has_null |= matches!(value, Value::Null);
                    stats.equal_selectivity(&value, false, rows)
                }
                None if matches!(probe, ast::Expr::Parameter(_)) => {
                    stats.equal_unknown_selectivity(false, rows)
                }
                None => return None,
            });
        }
        Some(self.at_least_one_row(stats.in_list_selectivity(equal, has_null, negate)))
    }

    /// The part of the rows of the table that pass `term`, which is
    /// `column LIKE pattern` or `column GLOB pattern`, also with NOT.
    /// `without_histogram` is the estimate of LIKE for a column without
    /// statistics. `None` if the statistics do not apply to the term:
    /// REGEXP and MATCH, a pattern that is not a text constant, and a term
    /// with ESCAPE.
    pub(super) fn like(&self, term: &ast::Expr, without_histogram: f64) -> Option<f64> {
        let ast::Expr::Like {
            not,
            op,
            rhs,
            escape: None,
            ..
        } = unwrap_parens(term).ok()?
        else {
            return None;
        };
        let Value::Text(pattern) = constant(rhs)? else {
            return None;
        };
        let pattern = pattern.as_str();
        let (stats, rows) = (self.stats, self.table_rows);
        // A pattern with no wildcard is a test of equality when the test
        // and the collation of the column have the same rule for the case of
        // letters. LIKE ignores the case of ASCII letters, as NOCASE does,
        // and GLOB does not. "Pattern specifies an exact match, so estimate
        // as for '='" (patternsel_common()).
        let (matches, is_equality): (fn(&str, &str) -> bool, bool) = match op {
            ast::LikeOperator::Like => (
                |pattern, text| Value::exec_like(pattern, text, None).unwrap_or(false),
                !pattern.contains(['%', '_'])
                    && pattern.is_ascii()
                    && match stats.collation {
                        TextCollation::NoCase => true,
                        TextCollation::Binary => {
                            !pattern.contains(|c: char| c.is_ascii_alphabetic())
                        }
                        _ => false,
                    },
            ),
            ast::LikeOperator::Glob => (
                |pattern, text| Value::exec_glob(pattern, text).unwrap_or(false),
                !pattern.contains(['*', '?', '[']) && stats.collation == TextCollation::Binary,
            ),
            ast::LikeOperator::Match | ast::LikeOperator::Regexp => return None,
        };
        if is_equality {
            let value = Value::build_text(pattern.to_string());
            return Some(self.at_least_one_row(stats.equal_selectivity(&value, *not, rows)));
        }
        let matches = |value: &Value| match value {
            Value::Text(text) => matches(pattern, text.as_str()),
            // The engine matches the text of a number.
            Value::Numeric(_) => match value.exec_cast("TEXT") {
                Ok(Value::Text(text)) => matches(pattern, text.as_str()),
                _ => false,
            },
            // The engine matches the bytes of a blob. The statistics count
            // a blob as a value that does not match.
            Value::Null | Value::Blob(_) => false,
        };
        Some(self.at_least_one_row(stats.pattern_selectivity(matches, *not, without_histogram)))
    }

    /// The comparison of `key_use` compares the stored values of the column
    /// in the order of the statistics.
    fn compares_stored_values(&self, key_use: &KeyUse) -> bool {
        self.is_for_comparison(key_use.typed, key_use.collation.as_ref(), key_use.affinity)
    }

    /// A comparison with this collation and this affinity compares the
    /// stored values of the column in the order of the statistics. `typed`
    /// is [KeyUse::typed].
    pub(super) fn is_for_comparison(
        &self,
        typed: bool,
        collation: Option<&CollationSeq>,
        affinity: Option<Affinity>,
    ) -> bool {
        !typed
            && collation == Some(&CollationSeq::Text(self.stats.collation))
            && affinity.is_none_or(|affinity| self.column.affinity().index_affinity_ok(affinity))
    }

    /// The number of different values of the column
    /// (get_variable_numdistinct() of selfuncs.c).
    pub(super) fn values(&self) -> f64 {
        self.stats.distinct_for(self.table_rows)
    }

    /// The part of the rows of the table with a value in the column that is
    /// not NULL.
    pub(super) fn not_null_part(&self) -> f64 {
        1.0 - self.stats.null_part()
    }

    /// The part of the rows of the table that have `value` in the column
    /// (var_eq_const()). `value` is a value of a column that an equality
    /// compares with this column.
    pub(super) fn selectivity_of_value(&self, value: &Value) -> f64 {
        self.stats.equal_selectivity(value, false, self.table_rows)
    }

    /// The part of the pairs of a row of the table of this column and a row
    /// of the table of `other` in which the two columns are equal, when the
    /// statistics of the two columns have a list of the most common values.
    /// `None` if a column has no list, or if the two columns have different
    /// collations: the lists then do not have the same order.
    ///
    /// Without a list for each column, eqjoinsel_inner() of PostgreSQL has
    /// the estimate that [Self::values] and [Self::not_null_part] give.
    pub(super) fn join_selectivity(&self, other: &ColumnEstimate) -> Option<f64> {
        (self.stats.collation == other.stats.collation
            && !self.stats.most_common.is_empty()
            && !other.stats.most_common.is_empty())
        .then(|| {
            self.stats
                .join_selectivity(self.table_rows, other.stats, other.table_rows)
        })
    }

    /// The value that the comparison of `key_use` compares the column with,
    /// when `probe` is a constant: the constant after the affinity of the
    /// comparison.
    fn constant_probe(&self, key_use: &KeyUse, probe: &ast::Expr) -> Option<Value> {
        let mut value = constant(probe)?;
        if let Some(affinity) = key_use.affinity {
            apply_affinity_to_value(&mut value, affinity);
        }
        Some(value)
    }
}

/// The rows of the row sample of a table that pass the conditions of the
/// table with a constant.
///
/// This is the first step of index-based join sampling (Leis, Radke,
/// Gubichev, Kemper, Neumann, "Cardinality Estimation Done Right:
/// Index-Based Join Sampling", CIDR 2017, section 3.1): "we pick random
/// tuples (without replacement) from A and apply the selection A.x = 1 to
/// obtain a sample". Two things are different from the paper:
///
/// - The sample is a stored sample, and it has each row of the table. The
///   paper makes a sample of 1,000 rows for each query at planning time.
///   With each row of the table, the rows that pass are the exact rows, and
///   a sample with no row that passes means that no row passes.
/// - The paper counts the join partners of a sample row in an index. The
///   estimate of a join reads the frequency of the value of the row from
///   the statistics of the other column
///   ([ColumnEstimate::selectivity_of_value]), because the optimizer reads
///   no index at planning time.
#[derive(Debug)]
pub(super) struct SampleFilter {
    /// The stored sample. [Self::of] makes a filter only for a sample that
    /// the reader accepts.
    sample: Arc<StoredRowSample>,
    /// For each row of the sample, whether it passes each condition that
    /// [Self::keep] applied.
    passes: Vec<bool>,
    /// The positions in the WHERE clause of the terms whose conditions
    /// [Self::keep] applied.
    applied_terms: Vec<usize>,
}

impl SampleFilter {
    /// The filter of `table` with no condition, or `None` if the table has
    /// no row sample that the optimizer can use.
    pub(super) fn of(schema: &Schema, resolver: &Resolver, table: &JoinedTable) -> Option<Self> {
        if resolver.ignore_column_stats
            || !matches!(table.table, Table::BTree(_))
            || table.namespace != NamespaceRef::root_of(crate::MAIN_DB_ID)
        {
            return None;
        }
        let sample = schema.analyze_stats.row_sample(table.table.name())?;
        let rows = sample.get()?.rows().len();
        Some(Self {
            sample,
            passes: vec![true; rows],
            applied_terms: Vec::new(),
        })
    }

    /// The part of the rows of the table that pass the conditions of the
    /// terms of [Self::applied_terms]. The sample has each row of the table,
    /// so this is the exact part. HyPer estimates the conditions of a table
    /// in this way: it "applies the predicates on that sample" (Leis et al.,
    /// VLDB 2015, section 3.1).
    pub(super) fn selectivity(&self) -> f64 {
        let rows = self.passes.len().max(1) as f64;
        self.passes.iter().filter(|passes| **passes).count() as f64 / rows
    }

    /// The positions in the WHERE clause of the terms whose conditions the
    /// filter applied. [Self::selectivity] has the selectivity of these
    /// terms together.
    pub(super) fn applied_terms(&self) -> &[usize] {
        &self.applied_terms
    }

    /// The condition of the WHERE term at position `term` was applied.
    fn applied(&mut self, term: usize, was_applied: bool) {
        if was_applied && !self.applied_terms.contains(&term) {
            self.applied_terms.push(term);
        }
    }

    /// The rows of the sample.
    fn sample(&self) -> &RowSample {
        self.sample
            .get()
            .expect("a filter has a sample that the reader accepts")
    }

    /// Keep the rows whose value of `column` passes `test`. A row with NULL
    /// in the column passes if `null_passes`. The filter does not change if
    /// the sample does not have the column. Return whether the filter
    /// applied the test.
    fn keep(&mut self, column: &Column, null_passes: bool, test: impl Fn(&Value) -> bool) -> bool {
        let Some(sample) = self.sample.get() else {
            return false;
        };
        let Some(position) = sample.position_of(column) else {
            return false;
        };
        for (passes, row) in self.passes.iter_mut().zip(sample.rows()) {
            *passes &= match &row[position] {
                Value::Null => null_passes,
                value => test(value),
            };
        }
        true
    }

    /// Keep the rows that pass `column <operator> probe` for the operator
    /// of `key_use`, if the comparison compares the stored values of the
    /// column and `probe` is a constant. `term` is the position of the
    /// condition in the WHERE clause.
    pub(super) fn keep_comparison(
        &mut self,
        term: usize,
        column: &Column,
        key_use: &KeyUse,
        probe: &ast::Expr,
    ) {
        use ast::Operator::{
            Equals, Greater, GreaterEquals, Is, IsNot, Less, LessEquals, NotEquals,
        };
        let Some(order) = order_of_stored_values(column, key_use) else {
            return;
        };
        let (Some(operator), Some(mut value)) =
            (key_use.operator.as_ast_operator(), constant(probe))
        else {
            return;
        };
        if let Some(affinity) = key_use.affinity {
            apply_affinity_to_value(&mut value, affinity);
        }
        let is_null = matches!(value, Value::Null);
        let compare = |stored: &Value| order.compare(stored.as_value_ref(), value.as_value_ref());
        let was_applied = match operator {
            // A comparison with NULL is not true for each row.
            Equals | NotEquals | Less | LessEquals | Greater | GreaterEquals if is_null => {
                self.keep(column, false, |_| false)
            }
            Equals => self.keep(column, false, |stored| compare(stored).is_eq()),
            NotEquals => self.keep(column, false, |stored| compare(stored).is_ne()),
            Less => self.keep(column, false, |stored| compare(stored).is_lt()),
            LessEquals => self.keep(column, false, |stored| compare(stored).is_le()),
            Greater => self.keep(column, false, |stored| compare(stored).is_gt()),
            GreaterEquals => self.keep(column, false, |stored| compare(stored).is_ge()),
            // IS and IS NOT are `=` and `<>` for which NULL is a value.
            Is if is_null => self.keep(column, true, |_| false),
            IsNot if is_null => self.keep(column, false, |_| true),
            Is => self.keep(column, false, |stored| compare(stored).is_eq()),
            IsNot => self.keep(column, true, |stored| compare(stored).is_ne()),
            _ => false,
        };
        self.applied(term, was_applied);
    }

    /// Keep the rows that pass `column IN (values)`, or `column NOT IN
    /// (values)` with `negate`, if each value is a constant. `key_use` is
    /// that of the comparison of the column with one value.
    pub(super) fn keep_in_list<'e>(
        &mut self,
        term: usize,
        column: &Column,
        key_use: &KeyUse,
        values: impl Iterator<Item = &'e ast::Expr>,
        negate: bool,
    ) {
        let Some(order) = order_of_stored_values(column, key_use) else {
            return;
        };
        let mut constants = Vec::new();
        let mut has_null = false;
        for probe in values {
            let Some(mut value) = constant(probe) else {
                return;
            };
            if let Some(affinity) = key_use.affinity {
                apply_affinity_to_value(&mut value, affinity);
            }
            if matches!(value, Value::Null) {
                has_null = true;
            } else {
                constants.push(value);
            }
        }
        let is_in_list = |stored: &Value| {
            constants.iter().any(|value| {
                order
                    .compare(stored.as_value_ref(), value.as_value_ref())
                    .is_eq()
            })
        };
        let was_applied = if negate {
            // `x NOT IN (..., NULL)` is not true for each row.
            self.keep(column, false, |stored| !has_null && !is_in_list(stored))
        } else {
            self.keep(column, false, is_in_list)
        };
        self.applied(term, was_applied);
    }

    /// Keep the rows that pass `like`, which is `column LIKE pattern` or
    /// `column GLOB pattern`, also with NOT, if the pattern is a text
    /// constant and the term has no ESCAPE. `term` is the position of the
    /// condition in the WHERE clause.
    pub(super) fn keep_like(&mut self, term: usize, column: &Column, like: &ast::Expr) {
        let Ok(ast::Expr::Like {
            not,
            op,
            rhs,
            escape: None,
            ..
        }) = unwrap_parens(like)
        else {
            return;
        };
        let Some(Value::Text(pattern)) = constant(rhs) else {
            return;
        };
        let pattern = pattern.as_str();
        let matches: fn(&str, &str) -> bool = match op {
            ast::LikeOperator::Like => {
                |pattern, text| Value::exec_like(pattern, text, None).unwrap_or(false)
            }
            ast::LikeOperator::Glob => {
                |pattern, text| Value::exec_glob(pattern, text).unwrap_or(false)
            }
            ast::LikeOperator::Match | ast::LikeOperator::Regexp => return,
        };
        // The engine matches the bytes of a blob. This filter does not, so
        // it answers only for a column whose rows have no blob.
        let sample = self.sample();
        if sample.position_of(column).is_none_or(|position| {
            sample
                .rows()
                .iter()
                .any(|row| matches!(row[position], Value::Blob(_)))
        }) {
            return;
        }
        let not = *not;
        let was_applied = self.keep(column, false, |stored| {
            let is_match = match stored {
                Value::Text(text) => matches(pattern, text.as_str()),
                // The engine matches the text of a number.
                Value::Numeric(_) => match stored.exec_cast("TEXT") {
                    Ok(Value::Text(text)) => matches(pattern, text.as_str()),
                    _ => false,
                },
                Value::Null | Value::Blob(_) => false,
            };
            is_match != not
        });
        self.applied(term, was_applied);
    }

    /// The values of `column` in the rows that pass, or `None` if the sample
    /// does not have the column.
    pub(super) fn values_of<'s>(
        &'s self,
        column: &Column,
    ) -> Option<impl Iterator<Item = &'s Value>> {
        let sample = self.sample();
        let position = sample.position_of(column)?;
        Some(
            sample
                .rows()
                .iter()
                .zip(&self.passes)
                .filter(|(_, passes)| **passes)
                .map(move |(row, _)| &row[position]),
        )
    }
}

/// The order in which the comparison of `key_use` compares the stored values
/// of `column`, or `None` if the comparison does not compare the stored
/// values: it has a different collation or a different affinity than the
/// column, or the column is one that gets no statistics
/// ([crate::column_stats::ColumnSpec::of]).
fn order_of_stored_values(column: &Column, key_use: &KeyUse) -> Option<CollationSeq> {
    let spec = crate::column_stats::ColumnSpec::of(column)?;
    let order = CollationSeq::Text(spec.collation);
    (!key_use.typed
        && key_use.collation.as_ref() == Some(&order)
        && key_use
            .affinity
            .is_none_or(|affinity| column.affinity().index_affinity_ok(affinity)))
    .then_some(order)
}

/// The value of `expr` when it is a constant at planning time: a literal, a
/// literal with a sign, or arithmetic on such values. The arithmetic is that
/// of the engine, so the value is the value that the statement compares
/// with.
fn constant(expr: &ast::Expr) -> Option<Value> {
    match expr {
        ast::Expr::Literal(literal) if !literal.varies_between_statements() => {
            literal_default_value(literal).ok()
        }
        ast::Expr::Parenthesized(exprs) => match exprs.as_slice() {
            [expr] => constant(expr),
            _ => None,
        },
        ast::Expr::Unary(ast::UnaryOperator::Positive, expr) => constant(expr),
        ast::Expr::Unary(ast::UnaryOperator::Negative, expr) => match expr.as_ref() {
            // 9223372036854775808 is a REAL, and with the sign it is the
            // smallest integer.
            ast::Expr::Literal(ast::Literal::Numeric(text))
                if !text.starts_with("0x") && !text.starts_with("0X") =>
            {
                parse_negated_numeric_literal(text).ok()
            }
            expr => Some(Value::from_i64(0).exec_subtract(&constant(expr)?)),
        },
        ast::Expr::Binary(lhs, operator, rhs) => {
            let (lhs, rhs) = (constant(lhs)?, constant(rhs)?);
            match operator {
                ast::Operator::Add => Some(lhs.exec_add(&rhs)),
                ast::Operator::Subtract => Some(lhs.exec_subtract(&rhs)),
                ast::Operator::Multiply => Some(lhs.exec_multiply(&rhs)),
                ast::Operator::Divide => Some(lhs.exec_divide(&rhs)),
                _ => None,
            }
        }
        _ => None,
    }
}
