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
use crate::turso_assert;
use crate::types::{AsValueRef, Value};
use crate::util::parse_negated_numeric_literal;
use crate::vdbe::affinity::Affinity;
use std::sync::{Arc, OnceLock};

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
/// - The sample is a stored sample. The paper makes a sample of 1,000 rows
///   for each query at planning time. The stored sample of a small table
///   has each row of the table: the rows that pass are then the exact rows,
///   and a sample with no row that passes means that no row passes
///   ([Self::is_exact]).
/// - The paper counts the join partners of a sample row in an index. The
///   optimizer reads no index at planning time. It finds the partners in
///   the sample of the other table when that sample has each row
///   ([Self::join_partners]), and if not, it reads the frequency of the
///   value of the row from the statistics of the other column
///   ([ColumnEstimate::selectivity_of_value]).
///
/// The filter keeps the conditions, and it applies them to the rows of the
/// sample when an estimate first needs the rows that pass. Many statements
/// need no such estimate, and the work is one test for each row and each
/// condition.
pub(super) struct SampleFilter {
    /// The stored sample. [Self::of] makes a filter only for a sample that
    /// the reader accepts.
    sample: Arc<StoredRowSample>,
    /// The conditions of the table that the filter can apply, each with the
    /// position of its term in the WHERE clause. For a filter of the parts
    /// of a term with OR ([Self::of_parts]), the position is that of the
    /// part.
    conditions: Vec<(usize, Condition)>,
    /// The positions in the WHERE clause of the terms of `conditions`.
    applied_terms: Vec<usize>,
    /// Whether this is a filter for the parts of a term with OR.
    is_of_parts: bool,
    /// The rows of the sample for `conditions` together, after their first
    /// use.
    rows: OnceLock<SampleRows>,
}

impl std::fmt::Debug for SampleFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SampleFilter")
            .field("sample", &self.sample)
            .field("applied_terms", &self.applied_terms)
            .finish()
    }
}

/// The rows of a sample for the conditions of a [SampleFilter].
struct SampleRows {
    /// For each row of the sample, whether it passes each condition that has
    /// an answer for the row.
    passes: Vec<bool>,
    /// For each row of the sample, whether a condition has no answer for the
    /// row.
    no_answer: Vec<bool>,
}

/// A condition that a [SampleFilter] can apply to the rows of its sample.
enum Condition {
    Test(ColumnTest),
    And(Box<Condition>, Box<Condition>),
    Or(Box<Condition>, Box<Condition>),
}

/// A test of the value of one column.
struct ColumnTest {
    /// The position of the column in a row of the sample.
    position: usize,
    /// Whether a row with NULL in the column passes.
    null_passes: bool,
    test: Box<ValueTest>,
}

/// Whether a value that is not NULL passes a condition. `None` if the
/// condition has no answer for the value.
type ValueTest = dyn Fn(&Value) -> Option<bool> + Send + Sync;

/// The rows of a sample for one condition.
struct RowsOfCondition {
    /// For each row of the sample, whether the condition is true.
    is_true: Vec<bool>,
    /// For each row of the sample, whether the condition has no answer: the
    /// sample does not have a value that the condition reads.
    no_answer: Vec<bool>,
}

impl Condition {
    /// The rows of `sample` for the condition.
    fn rows(&self, sample: &RowSample) -> RowsOfCondition {
        let is_false =
            |rows: &RowsOfCondition, row: usize| !rows.is_true[row] && !rows.no_answer[row];
        match self {
            Self::Test(ColumnTest {
                position,
                null_passes,
                test,
            }) => {
                let mut rows = RowsOfCondition {
                    is_true: Vec::with_capacity(sample.rows().len()),
                    no_answer: vec![false; sample.rows().len()],
                };
                for (row_position, row) in sample.rows().iter().enumerate() {
                    let answer = match &row[*position] {
                        Value::Null => Some(*null_passes),
                        value => test(value),
                    };
                    rows.is_true.push(answer == Some(true));
                    rows.no_answer[row_position] = answer.is_none();
                }
                // The sample has NULL in place of a value that it does not
                // have.
                for row in sample.rows_without_value(*position) {
                    rows.is_true[*row as usize] = false;
                    rows.no_answer[*row as usize] = true;
                }
                rows
            }
            Self::And(left, right) => {
                let (left, right) = (left.rows(sample), right.rows(sample));
                // False if one side is false. If not, no answer if one side
                // has no answer.
                let rows = 0..left.is_true.len();
                RowsOfCondition {
                    is_true: rows
                        .clone()
                        .map(|row| left.is_true[row] && right.is_true[row])
                        .collect(),
                    no_answer: rows
                        .map(|row| {
                            (left.no_answer[row] || right.no_answer[row])
                                && !is_false(&left, row)
                                && !is_false(&right, row)
                        })
                        .collect(),
                }
            }
            Self::Or(left, right) => {
                let (left, right) = (left.rows(sample), right.rows(sample));
                // True if one side is true. If not, no answer if one side
                // has no answer.
                let rows = 0..left.is_true.len();
                RowsOfCondition {
                    is_true: rows
                        .clone()
                        .map(|row| left.is_true[row] || right.is_true[row])
                        .collect(),
                    no_answer: rows
                        .map(|row| {
                            (left.no_answer[row] || right.no_answer[row])
                                && !left.is_true[row]
                                && !right.is_true[row]
                        })
                        .collect(),
                }
            }
        }
    }
}

/// The condition of a filter for `condition`, which AND and OR make from
/// other conditions. `of_leaf` gives the condition of a filter for a
/// condition that is not made with them, or `None` if the filter cannot
/// apply it. The function calls `of_leaf` one time for each such leaf, from
/// left to right, as [leaves_of_condition] gives them. Return `None` if the
/// filter cannot apply the condition.
///
/// A leaf that the filter cannot apply removes no rows of an AND, as a WHERE
/// term that the filter cannot apply. An OR with such a leaf has no
/// condition. A NOT is a leaf: the rows for which a condition is not true
/// are not the rows for which its negation is true, because of NULL.
fn condition_of(
    condition: &ast::Expr,
    of_leaf: &mut impl FnMut() -> Option<Condition>,
) -> Option<Condition> {
    let condition = unwrap_parens(condition).unwrap_or(condition);
    match condition {
        ast::Expr::Binary(left, ast::Operator::And, right) => {
            let left = condition_of(left, of_leaf);
            let right = condition_of(right, of_leaf);
            match (left, right) {
                (Some(left), Some(right)) => Some(Condition::And(Box::new(left), Box::new(right))),
                (one, other) => one.or(other),
            }
        }
        ast::Expr::Binary(left, ast::Operator::Or, right) => {
            let left = condition_of(left, of_leaf);
            let right = condition_of(right, of_leaf);
            Some(Condition::Or(Box::new(left?), Box::new(right?)))
        }
        _ => of_leaf(),
    }
}

/// The conditions that AND and OR combine in `condition`, from left to
/// right.
pub(super) fn leaves_of_condition<'e>(condition: &'e ast::Expr, leaves: &mut Vec<&'e ast::Expr>) {
    let condition = unwrap_parens(condition).unwrap_or(condition);
    match condition {
        ast::Expr::Binary(left, ast::Operator::And | ast::Operator::Or, right) => {
            leaves_of_condition(left, leaves);
            leaves_of_condition(right, leaves);
        }
        leaf => leaves.push(leaf),
    }
}

/// The part of `rows` sample rows that `matching` of them are, as an
/// estimate of the part of all rows. The sample is a part of the rows.
///
/// With no row or one row that matches, the count is not a good estimate of
/// a small part. Hertzschuch, Moerkotte, Lehner, May, Wolf, Fricke ("Small
/// Selectivities Matter: Lifting the Burden of Empty Samples", SIGMOD 2021)
/// give the two values. For no row (equation 8 of section 5.2): "our initial
/// and unbiased estimate in 0-TS is given by p0 := ln(2) / (2m)". It is the
/// part for which a sample of two times the size has one matching row or
/// more with the probability one half. For a sample that an earlier
/// condition filtered, m is the number of rows that pass that condition
/// (section 6.1: "m_B := Cnt(P_B, S)"). For one row (patch 1 of section
/// 6.3): "estimating the selectivity as ln(2) / m instead of 1 / m is most
/// beneficial for skewed distributions".
fn part_of_sample(matching: usize, rows: usize) -> f64 {
    let rows = rows.max(1) as f64;
    match matching {
        0 => std::f64::consts::LN_2 / (2.0 * rows),
        1 => std::f64::consts::LN_2 / rows,
        matching => matching as f64 / rows,
    }
}

impl SampleFilter {
    /// The filter of `table` with no condition, or `None` if the table has
    /// no row sample that the optimizer can use. `joins_other_tables` says
    /// whether the statement joins the table with a different table: a
    /// sample of a part of the rows is only for the estimate of a join.
    pub(super) fn of(
        schema: &Schema,
        resolver: &Resolver,
        table: &JoinedTable,
        joins_other_tables: bool,
    ) -> Option<Self> {
        if resolver.ignore_column_stats
            || !matches!(table.table, Table::BTree(_))
            || table.namespace != NamespaceRef::root_of(crate::MAIN_DB_ID)
        {
            return None;
        }
        let stored = schema.analyze_stats.row_sample(table.table.name())?;
        let sample = stored.get()?;
        if !sample.has_each_row() && !joins_other_tables {
            return None;
        }
        Some(Self {
            sample: stored,
            conditions: Vec::new(),
            applied_terms: Vec::new(),
            is_of_parts: false,
            rows: OnceLock::new(),
        })
    }

    /// A filter with the sample of this filter for the parts of a term with
    /// OR. The positions of its terms are the positions of the parts
    /// ([leaves_of_condition]), and [Self::keep_condition] reads it.
    pub(super) fn of_parts(&self) -> Self {
        Self {
            sample: self.sample.clone(),
            conditions: Vec::new(),
            applied_terms: Vec::new(),
            is_of_parts: true,
            rows: OnceLock::new(),
        }
    }

    /// Whether this is a filter for the parts of a term with OR.
    pub(super) fn is_of_parts(&self) -> bool {
        self.is_of_parts
    }

    /// Keep the rows that pass `condition`, which is the WHERE term at
    /// position `term` and has AND and OR. `of_parts` has the conditions of
    /// its leaves ([Self::of_parts]).
    pub(super) fn keep_condition(&mut self, term: usize, condition: &ast::Expr, of_parts: Self) {
        let mut leaves = of_parts.conditions;
        let mut leaf = 0;
        let condition = condition_of(condition, &mut || {
            // Two conditions of one leaf are an AND.
            let mut of_leaf: Option<Condition> = None;
            while let Some(position) = leaves.iter().position(|(part, _)| *part == leaf) {
                let (_, next) = leaves.swap_remove(position);
                of_leaf = Some(match of_leaf {
                    Some(known) => Condition::And(Box::new(known), Box::new(next)),
                    None => next,
                });
            }
            leaf += 1;
            of_leaf
        });
        if let Some(condition) = condition {
            self.add(term, condition);
        }
    }

    /// Add the condition of the WHERE term at position `term`.
    fn add(&mut self, term: usize, condition: Condition) {
        turso_assert!(
            self.rows.get().is_none(),
            "a filter gets its conditions before their use"
        );
        self.conditions.push((term, condition));
        if !self.applied_terms.contains(&term) {
            self.applied_terms.push(term);
        }
    }

    /// The rows of the sample for the conditions together.
    fn rows(&self) -> &SampleRows {
        self.rows.get_or_init(|| {
            let sample = self.sample();
            let mut all = SampleRows {
                passes: vec![true; sample.rows().len()],
                no_answer: vec![false; sample.rows().len()],
            };
            for (_, condition) in &self.conditions {
                let rows = condition.rows(sample);
                for (passes, (is_true, no_answer)) in all
                    .passes
                    .iter_mut()
                    .zip(rows.is_true.iter().zip(&rows.no_answer))
                {
                    *passes &= *is_true || *no_answer;
                }
                for (known, no_answer) in all.no_answer.iter_mut().zip(&rows.no_answer) {
                    *known |= *no_answer;
                }
            }
            all
        })
    }

    /// Whether the rows that pass are exactly the rows of the table that
    /// pass the conditions of [Self::applied_terms]: the sample has each row
    /// of the table, and each condition has an answer for each row that the
    /// other conditions keep.
    pub(super) fn is_exact(&self) -> bool {
        self.sample().has_each_row() && {
            let rows = self.rows();
            !rows
                .passes
                .iter()
                .zip(&rows.no_answer)
                .any(|(passes, no_answer)| *passes && *no_answer)
        }
    }

    /// The part of the rows of the table that pass the conditions of the
    /// terms of [Self::applied_terms], if the filter is exact. HyPer
    /// estimates the conditions of a table in this way: it "applies the
    /// predicates on that sample" (Leis et al., VLDB 2015, section 3.1).
    pub(super) fn exact_selectivity(&self) -> Option<f64> {
        self.is_exact().then(|| {
            let rows = self.sample().rows().len().max(1) as f64;
            self.passing_rows() as f64 / rows
        })
    }

    /// The number of rows of the sample that pass the conditions.
    pub(super) fn passing_rows(&self) -> usize {
        let rows = self.rows();
        rows.passes
            .iter()
            .zip(&rows.no_answer)
            .filter(|(passes, no_answer)| **passes && !**no_answer)
            .count()
    }

    /// The positions in the WHERE clause of the terms whose conditions the
    /// filter applies.
    pub(super) fn applied_terms(&self) -> &[usize] {
        &self.applied_terms
    }

    /// The rows of the sample.
    fn sample(&self) -> &RowSample {
        self.sample
            .get()
            .expect("a filter has a sample that the reader accepts")
    }

    /// Keep the rows whose value of `column` passes `test`, for the condition
    /// of the WHERE term at position `term`. A row with NULL in the column
    /// passes if `null_passes`. `test` gives `None` for a value for which it
    /// has no answer. The filter does not change if the sample does not have
    /// the column.
    fn keep(
        &mut self,
        term: usize,
        column: &Column,
        null_passes: bool,
        test: impl Fn(&Value) -> Option<bool> + Send + Sync + 'static,
    ) {
        let Some(position) = self.sample().position_of(column) else {
            return;
        };
        self.add(
            term,
            Condition::Test(ColumnTest {
                position,
                null_passes,
                test: Box::new(test),
            }),
        );
    }

    /// The values of `column` in the rows that pass, or `None` if the sample
    /// does not have the column. The rows for which a condition has no
    /// answer, and the rows whose value of the column the sample does not
    /// have, are not in the result.
    pub(super) fn values_of<'s>(
        &'s self,
        column: &Column,
    ) -> Option<impl Iterator<Item = &'s Value>> {
        let sample = self.sample();
        let position = sample.position_of(column)?;
        let rows_without_value = sample.rows_without_value(position);
        let rows = self.rows();
        Some(
            sample
                .rows()
                .iter()
                .enumerate()
                .filter(move |(row_position, _)| {
                    rows.passes[*row_position]
                        && !rows.no_answer[*row_position]
                        && (rows_without_value.is_empty()
                            || rows_without_value
                                .binary_search(&(*row_position as u32))
                                .is_err())
                })
                .map(move |(_, row)| &row[position]),
        )
    }

    /// The part of the rows that pass the conditions of the table and that
    /// do not have NULL in `column`. `None` if the sample does not say more
    /// than the statistics of the column, which have the part for all rows
    /// of the table:
    ///
    /// - The filter has no condition.
    /// - The sample does not have the column, or no row of the sample has
    ///   NULL in the column. The sample then cannot show that the rows that
    ///   pass have NULL more often.
    /// - No row of the sample passes.
    ///
    /// A condition on a different column of the table can keep rows with
    /// NULL in this column more often or less often than all rows have it.
    pub(super) fn not_null_part(&self, column: &Column) -> Option<f64> {
        if self.applied_terms.is_empty() {
            return None;
        }
        let sample = self.sample();
        let position = sample.position_of(column)?;
        // The sample has NULL also in place of a value that it does not
        // have.
        if !sample
            .rows()
            .iter()
            .any(|row| matches!(row[position], Value::Null))
        {
            return None;
        }
        let (mut rows, mut not_null) = (0, 0);
        for value in self.values_of(column)? {
            rows += 1;
            not_null += usize::from(!matches!(value, Value::Null));
        }
        if rows == 0 {
            return None;
        }
        Some(if self.is_exact() {
            not_null as f64 / rows as f64
        } else if not_null == rows {
            1.0
        } else {
            part_of_sample(not_null, rows)
        })
    }

    /// The mean number of join partners of a row of this table that passes
    /// its conditions, in the rows of the table of `partners` that pass
    /// their conditions. A partner of a row has the value of the row in
    /// `partner_column`, in the order `order`. `None` if the estimate does
    /// not apply:
    ///
    /// - `partners` is not exact, so its rows are not each possible partner.
    /// - This filter has no condition. The statistics of `column` then have
    ///   the frequency of each value in the table.
    /// - A sample does not have its column, or no row of this sample passes.
    ///
    /// Index-based join sampling has this step (Leis et al., CIDR 2017,
    /// section 3.1): for the join of a table A with a condition and a table
    /// B, "using a sample of B, one can probe in the index A.p, and finally
    /// apply the selection A.x = 1". Here A is `partners`, which the
    /// optimizer has in memory with its conditions applied, so the probe
    /// needs no index.
    pub(super) fn join_partners(
        &self,
        column: &Column,
        partners: &SampleFilter,
        partner_column: &Column,
        order: CollationSeq,
    ) -> Option<f64> {
        if self.applied_terms.is_empty() || !partners.is_exact() {
            return None;
        }
        let mut partner_values: Vec<&Value> = partners
            .values_of(partner_column)?
            .filter(|value| !matches!(value, Value::Null))
            .collect();
        // The rows of `partners` are each possible partner, so a row of this
        // table has no partner when they have none.
        if partner_values.is_empty() {
            return Some(0.0);
        }
        partner_values.sort_unstable_by(|a, b| order.compare(a.as_value_ref(), b.as_value_ref()));
        let (mut rows, mut rows_with_partner, mut pairs) = (0, 0, 0);
        for value in self.values_of(column)? {
            rows += 1;
            // A row with NULL joins no row.
            if matches!(value, Value::Null) {
                continue;
            }
            let compare =
                |partner: &&Value| order.compare(partner.as_value_ref(), value.as_value_ref());
            let first = partner_values.partition_point(|partner| compare(partner).is_lt());
            let partners_of_row =
                partner_values[first..].partition_point(|partner| compare(partner).is_eq());
            rows_with_partner += usize::from(partners_of_row > 0);
            pairs += partners_of_row;
        }
        if rows == 0 {
            return None;
        }
        if self.is_exact() || rows_with_partner >= 2 {
            return Some(pairs as f64 / rows as f64);
        }
        // The part of the rows with a partner, for a small number of such
        // sample rows. A row with a partner has the mean number of partners
        // of the sample rows with a partner, or one partner.
        let partners_of_row = if rows_with_partner == 0 {
            1.0
        } else {
            pairs as f64 / rows_with_partner as f64
        };
        Some(part_of_sample(rows_with_partner, rows) * partners_of_row)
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
        let compare =
            move |stored: &Value| order.compare(stored.as_value_ref(), value.as_value_ref());
        match operator {
            // A comparison with NULL is not true for each row.
            Equals | NotEquals | Less | LessEquals | Greater | GreaterEquals if is_null => {
                self.keep(term, column, false, |_| Some(false))
            }
            Equals => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_eq())
            }),
            NotEquals => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_ne())
            }),
            Less => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_lt())
            }),
            LessEquals => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_le())
            }),
            Greater => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_gt())
            }),
            GreaterEquals => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_ge())
            }),
            // IS and IS NOT are `=` and `<>` for which NULL is a value.
            Is if is_null => self.keep(term, column, true, |_| Some(false)),
            IsNot if is_null => self.keep(term, column, false, |_| Some(true)),
            Is => self.keep(term, column, false, move |stored| {
                Some(compare(stored).is_eq())
            }),
            IsNot => self.keep(term, column, true, move |stored| {
                Some(compare(stored).is_ne())
            }),
            _ => {}
        }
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
        self.keep(term, column, false, move |stored| {
            let is_in_list = constants.iter().any(|value| {
                order
                    .compare(stored.as_value_ref(), value.as_value_ref())
                    .is_eq()
            });
            // `x NOT IN (..., NULL)` is not true for each row.
            Some(if negate {
                !has_null && !is_in_list
            } else {
                is_in_list
            })
        });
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
        let pattern = pattern.as_str().to_string();
        let matches: fn(&str, &str) -> bool = match op {
            ast::LikeOperator::Like => {
                |pattern, text| Value::exec_like(pattern, text, None).unwrap_or(false)
            }
            ast::LikeOperator::Glob => {
                |pattern, text| Value::exec_glob(pattern, text).unwrap_or(false)
            }
            ast::LikeOperator::Match | ast::LikeOperator::Regexp => return,
        };
        let not = *not;
        self.keep(term, column, false, move |stored| {
            let is_match = match stored {
                Value::Text(text) => matches(&pattern, text.as_str()),
                // The engine matches the text of a number.
                Value::Numeric(_) => match stored.exec_cast("TEXT") {
                    Ok(Value::Text(text)) => matches(&pattern, text.as_str()),
                    _ => false,
                },
                // The engine matches the bytes of a blob. This filter does
                // not, so it has no answer for the row.
                Value::Blob(_) => return None,
                Value::Null => false,
            };
            Some(is_match != not)
        });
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
