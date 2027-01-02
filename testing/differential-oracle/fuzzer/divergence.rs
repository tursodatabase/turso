//! The kinds of difference between Turso and the reference engine.
//!
//! The oracle reports each failure with a [`Divergence`]. The shrinker keeps
//! an edit of a failing script only when the edited script shows the same
//! divergence, so that it cannot move from one bug to another. The signature
//! of a failure starts with its divergence, so that two different bugs in the
//! same statement do not share a bucket.

use std::fmt;

use query_result_oracle::{ResultSetDiff, Value};

/// How the engines differ on one statement. The reference engine is SQLite,
/// or PostgreSQL in PostgreSQL mode.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Divergence {
    /// Turso fails and the reference does not. Holds the class of Turso's
    /// error message (see [`error_class`]).
    TursoError(String),
    /// The reference fails and Turso does not. Holds the class of the
    /// reference's error message.
    ReferenceError(String),
    /// Turso refuses to prepare the statement, and the reference runs it.
    /// Holds the class of Turso's error message. Neither database changes:
    /// the reference runs the statement in a way that leaves its database
    /// as it was (see `oracle::refusal_of_one_engine`).
    ///
    /// The message says what the engine refuses, and the same refusal shows
    /// in many statements: Turso gives "ambiguous column name" for a join
    /// with USING in a SELECT, in a WITH clause and in a subquery. So the
    /// statement is not a part of the signature (see `Signature::of`): the
    /// refusals with one message after a setup of the same kinds have one
    /// id.
    TursoRefusal(String),
    /// The reference refuses to prepare the statement, and Turso runs it.
    /// Holds the class of the reference's error message. See
    /// [`Divergence::TursoRefusal`].
    ReferenceRefusal(String),
    /// Both engines fail, with different error codes (PostgreSQL mode
    /// compares SQLSTATEs).
    ErrorCodes { turso: String, reference: String },
    /// One engine returns a result set and the other returns none.
    ResultKind,
    /// Both engines return rows, and the rows differ.
    Rows(RowsDifference),
    /// The statement ran on both engines, and afterwards a table holds
    /// different rows.
    Tables(RowsDifference),
    /// One engine has an open transaction after the statement and the other
    /// has none.
    TransactionState,
    /// The engines report different foreign key violations.
    ForeignKeys,
    /// The engines have different schemas after the statement.
    Schema,
    /// `PRAGMA integrity_check` does not report "ok".
    Integrity,
    /// Turso returns different rows when it runs the statement again.
    Reexecution,
    /// Turso returns different rows with subquery unnesting forced and
    /// disabled.
    Unnesting,
    /// A materialized view differs from its query.
    MaterializedView,
    /// Turso panicked. Holds the class of the panic message.
    Panic(String),
    /// A check of the fuzzer itself failed, for example a query that reads
    /// a table to compare it.
    Harness,
    /// One engine fails with the error of an expression that the other
    /// engine does not evaluate in the statement, or the engines fail with
    /// the errors of two such expressions. Each of these expressions fails
    /// in both engines when it runs by itself. Holds the difference of the
    /// statement: [`Divergence::TursoError`], [`Divergence::ReferenceError`]
    /// or [`Divergence::ErrorCodes`].
    ///
    /// SQL does not say whether a statement evaluates an expression whose
    /// value it does not need, nor in which order it evaluates two
    /// expressions. An engine can drop an ORDER BY that changes nothing, or
    /// compute `1 / 0` before it reads a row. The statement around the
    /// expression is then not the cause, and the signature leaves it out.
    SkippedExpression(Box<Divergence>),
}

impl Divergence {
    /// The divergence as the oracle gives it, before `shrinker::Classifier`
    /// put it in a class with a proof.
    pub(crate) fn without_proof(&self) -> Divergence {
        match self {
            Divergence::SkippedExpression(errors) => (**errors).clone(),
            Divergence::Rows(RowsDifference::ChosenDuplicate) => {
                Divergence::Rows(RowsDifference::EqualNumbers)
            }
            other => other.clone(),
        }
    }

    /// Whether one engine refused to prepare the statement, so that the
    /// databases are as before the statement.
    pub(crate) fn is_refusal(&self) -> bool {
        matches!(
            self,
            Divergence::TursoRefusal(_) | Divergence::ReferenceRefusal(_)
        )
    }

    /// The errors of a statement that fails on one engine only, or with
    /// different errors on the two engines: (Turso, reference).
    pub(crate) fn one_sided_errors(&self) -> Option<(Option<&str>, Option<&str>)> {
        match self {
            Divergence::TursoError(turso) | Divergence::TursoRefusal(turso) => {
                Some((Some(turso), None))
            }
            Divergence::ReferenceError(reference) | Divergence::ReferenceRefusal(reference) => {
                Some((None, Some(reference)))
            }
            Divergence::ErrorCodes { turso, reference } => Some((Some(turso), Some(reference))),
            Divergence::ResultKind
            | Divergence::Rows(_)
            | Divergence::Tables(_)
            | Divergence::TransactionState
            | Divergence::ForeignKeys
            | Divergence::Schema
            | Divergence::Integrity
            | Divergence::Reexecution
            | Divergence::Unnesting
            | Divergence::MaterializedView
            | Divergence::Panic(_)
            | Divergence::Harness
            | Divergence::SkippedExpression(_) => None,
        }
    }
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Divergence::TursoError(class) => write!(f, "only Turso fails ({class})"),
            Divergence::ReferenceError(class) => write!(f, "only the reference fails ({class})"),
            Divergence::TursoRefusal(class) => {
                write!(f, "only Turso refuses the statement ({class})")
            }
            Divergence::ReferenceRefusal(class) => {
                write!(f, "only the reference refuses the statement ({class})")
            }
            Divergence::ErrorCodes { turso, reference } => {
                write!(f, "error code {turso}, reference {reference}")
            }
            Divergence::ResultKind => f.write_str("one engine returns rows, the other none"),
            Divergence::Rows(difference) => write!(f, "rows differ ({difference})"),
            Divergence::Tables(difference) => write!(f, "tables differ ({difference})"),
            Divergence::TransactionState => f.write_str("transaction state differs"),
            Divergence::ForeignKeys => f.write_str("foreign key violations differ"),
            Divergence::Schema => f.write_str("schemas differ"),
            Divergence::Integrity => f.write_str("integrity check fails"),
            Divergence::Reexecution => f.write_str("second run returns other rows"),
            Divergence::Unnesting => f.write_str("subquery unnesting changes the rows"),
            Divergence::MaterializedView => f.write_str("materialized view differs"),
            Divergence::Panic(class) => write!(f, "Turso panics ({class})"),
            Divergence::Harness => f.write_str("fuzzer check failed"),
            Divergence::SkippedExpression(errors) => write!(
                f,
                "{errors}, from an expression that fails in both engines by itself and that the result does not need"
            ),
        }
    }
}

/// A failed oracle check: what kind of difference it is, and the full text
/// for the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub(crate) divergence: Divergence,
    pub(crate) reason: String,
    /// The error with which one engine refuses the statement, as the engine
    /// wrote it: with the names of the run. `None` for a failure that is
    /// not a refusal.
    pub(crate) refusal: Option<String>,
}

impl Failure {
    pub(crate) fn new(divergence: Divergence, reason: impl Into<String>) -> Self {
        Self {
            divergence,
            reason: reason.into(),
            refusal: None,
        }
    }

    /// The failure of a statement that one engine refuses with `error`.
    pub(crate) fn refusal(divergence: Divergence, error: &str, reason: impl Into<String>) -> Self {
        assert!(divergence.is_refusal(), "{divergence} is not a refusal");
        Self {
            divergence,
            reason: reason.into(),
            refusal: Some(error.to_string()),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

/// The storage class of a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueClass {
    Null,
    Integer,
    Real,
    Text,
    Blob,
}

impl ValueClass {
    fn of(value: &Value) -> Self {
        match value {
            Value::Null => ValueClass::Null,
            Value::Integer(_) => ValueClass::Integer,
            Value::Real(_) => ValueClass::Real,
            Value::Text(_) => ValueClass::Text,
            Value::Blob(_) => ValueClass::Blob,
        }
    }

    fn name(self) -> &'static str {
        match self {
            ValueClass::Null => "null",
            ValueClass::Integer => "integer",
            ValueClass::Real => "real",
            ValueClass::Text => "text",
            ValueClass::Blob => "blob",
        }
    }
}

/// How two sets of rows differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowsDifference {
    /// The results have different numbers of columns.
    Columns,
    /// Turso has rows that the reference lacks, and more of them than the
    /// reference has rows that Turso lacks.
    MoreRows,
    /// The opposite of `MoreRows`.
    FewerRows,
    /// Both sides have the same number of rows that the other lacks, and a
    /// pair of them differs first in a value of these classes.
    Values {
        turso: ValueClass,
        reference: ValueClass,
    },
    /// Like `Values` for two reals that are within [`CLOSE_REAL_ULPS`] of
    /// each other: the last digits of a floating point result.
    CloseReals,
    /// Like `Values` for an integer and a real that are equal in SQL, such
    /// as 0 and 0.0.
    EqualNumbers,
    /// Like `EqualNumbers`, with the proof of `shrinker::Classifier` that
    /// each row of Turso is one of several equal rows from which the
    /// statement keeps one (DISTINCT, GROUP BY, UNION). SQL does not say
    /// which row the statement keeps, so the statement is not the cause of
    /// the difference, and the signature leaves it out (see
    /// `Signature::of`).
    ChosenDuplicate,
}

impl fmt::Display for RowsDifference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RowsDifference::Columns => f.write_str("column count"),
            RowsDifference::MoreRows => f.write_str("Turso has more rows"),
            RowsDifference::FewerRows => f.write_str("Turso has fewer rows"),
            RowsDifference::Values { turso, reference } => {
                write!(
                    f,
                    "{} where the reference has {}",
                    turso.name(),
                    reference.name()
                )
            }
            RowsDifference::CloseReals => f.write_str("last digits of a real"),
            RowsDifference::EqualNumbers => {
                f.write_str("an integer and a real that are equal, such as 0 and 0.0")
            }
            RowsDifference::ChosenDuplicate => f.write_str(
                "another one of several equal rows, such as 0 where the reference keeps 0.0",
            ),
        }
    }
}

/// Two reals at most this many representable values apart count as close.
/// A sum of many reals can differ by a few such steps when the engines add
/// in another order, and so can a conversion between text and real.
const CLOSE_REAL_ULPS: u64 = 16;

/// The number of representable reals between `a` and `b`, when both are
/// finite.
fn ulps_apart(a: f64, b: f64) -> Option<u64> {
    if !a.is_finite() || !b.is_finite() {
        return None;
    }
    // Map the bit pattern to an integer that orders as the reals do.
    let ordered = |x: f64| {
        let bits = x.to_bits() as i64;
        if bits < 0 { i64::MIN - bits } else { bits }
    };
    Some(ordered(a).abs_diff(ordered(b)))
}

impl RowsDifference {
    /// Classify the difference between rows of PostgreSQL text values:
    /// `only_turso` are the rows that the reference lacks, `only_reference`
    /// the rows that Turso lacks, both sorted. One of them is not empty.
    pub(crate) fn of_text_rows(
        only_turso: &[&Vec<Option<String>>],
        only_reference: &[&Vec<Option<String>>],
    ) -> Self {
        match only_turso.len().cmp(&only_reference.len()) {
            std::cmp::Ordering::Greater => return RowsDifference::MoreRows,
            std::cmp::Ordering::Less => return RowsDifference::FewerRows,
            std::cmp::Ordering::Equal => {}
        }
        if only_turso[0].len() != only_reference[0].len() {
            return RowsDifference::Columns;
        }
        let class = |value: &Option<String>| match value {
            Some(_) => ValueClass::Text,
            None => ValueClass::Null,
        };
        let (turso, reference) = closest_rows(
            only_turso.iter().map(|row| row.as_slice()),
            only_reference.iter().map(|row| row.as_slice()),
        )
        .expect("each side has a row");
        let differing = turso.iter().zip(reference).find(|(a, b)| a != b);
        let Some((turso, reference)) = differing else {
            unreachable!("rows that only one side has differ in a value")
        };
        if let (Some(a), Some(b)) = (turso, reference) {
            if let (Ok(a), Ok(b)) = (a.parse::<f64>(), b.parse::<f64>()) {
                if ulps_apart(a, b).is_some_and(|ulps| ulps <= CLOSE_REAL_ULPS) {
                    return RowsDifference::CloseReals;
                }
            }
        }
        RowsDifference::Values {
            turso: class(turso),
            reference: class(reference),
        }
    }

    /// Classify the difference `diff`, whose left side is Turso and whose
    /// right side is the reference. `diff` is not empty.
    pub(crate) fn of(diff: &ResultSetDiff) -> Self {
        if diff.column_counts_differ() {
            return RowsDifference::Columns;
        }
        match diff.total_only_in_left.cmp(&diff.total_only_in_right) {
            std::cmp::Ordering::Greater => return RowsDifference::MoreRows,
            std::cmp::Ordering::Less => return RowsDifference::FewerRows,
            std::cmp::Ordering::Equal => {}
        }
        let pair = closest_rows(
            diff.only_in_left().map(|row| row.0.as_slice()),
            diff.only_in_right().map(|row| row.0.as_slice()),
        );
        let Some((turso, reference)) = pair else {
            return RowsDifference::Columns;
        };
        let first = turso.iter().zip(reference).find(|(a, b)| a != b);
        match first {
            Some((Value::Real(a), Value::Real(b)))
                if ulps_apart(*a, *b).is_some_and(|ulps| ulps <= CLOSE_REAL_ULPS) =>
            {
                RowsDifference::CloseReals
            }
            // The conversion is exact for the integers that a real holds.
            Some((Value::Integer(integer), Value::Real(real)))
            | Some((Value::Real(real), Value::Integer(integer)))
                if *integer as f64 == *real && real.abs() < 9_007_199_254_740_992.0 =>
            {
                RowsDifference::EqualNumbers
            }
            Some((a, b)) => RowsDifference::Values {
                turso: ValueClass::of(a),
                reference: ValueClass::of(b),
            },
            // The rows match under the plain comparison and differ only in
            // a column that the oracle compares under a collation.
            None => RowsDifference::Values {
                turso: ValueClass::Text,
                reference: ValueClass::Text,
            },
        }
    }
}

/// The same number of rows is on each side, so each Turso row stands for a
/// reference row with other values. Returns the pair of rows that differ in
/// the fewest values, among the first rows of each side.
fn closest_rows<'a, V: PartialEq>(
    turso: impl Iterator<Item = &'a [V]>,
    reference: impl Iterator<Item = &'a [V]>,
) -> Option<(&'a [V], &'a [V])> {
    const ROWS_TO_PAIR: usize = 8;
    let reference: Vec<&[V]> = reference.take(ROWS_TO_PAIR).collect();
    let differing_values =
        |turso: &[V], reference: &[V]| turso.iter().zip(reference).filter(|(a, b)| a != b).count();
    turso
        .take(ROWS_TO_PAIR)
        .flat_map(|turso| reference.iter().map(move |reference| (turso, *reference)))
        .min_by_key(|(turso, reference)| differing_values(turso, reference))
}

/// The class of an error message: the message without the names and numbers
/// that change from one statement to the next. `no such table: aux.tbl_a`
/// and `no such table: t0` have the class `no such table: ?`.
///
/// A quoted part and a word with a digit, an underscore, a dot or a
/// non-ASCII letter count as a name or a number. A plain word such as
/// `users` stays, so the classes of two errors about such names differ.
pub(crate) fn error_class(message: &str) -> String {
    let chars: Vec<char> = message.chars().collect();
    let mut out = String::new();
    let mut at = 0;
    let push_placeholder = |out: &mut String| {
        if !out.ends_with('?') {
            out.push('?');
        }
    };
    while at < chars.len() && out.len() < 120 {
        let c = chars[at];
        if matches!(c, '"' | '\'' | '`') {
            let close = chars[at + 1..].iter().position(|other| *other == c);
            match close {
                Some(offset) => {
                    push_placeholder(&mut out);
                    at += offset + 2;
                }
                None => at += 1,
            }
        } else if c.is_alphanumeric() || c == '_' {
            let mut end = at;
            while end < chars.len()
                && (chars[end].is_alphanumeric() || matches!(chars[end], '_' | '.' | '$'))
            {
                end += 1;
            }
            // A dot that ends a sentence is not part of the word.
            while chars[end - 1] == '.' {
                end -= 1;
            }
            let word = &chars[at..end];
            let is_name = word
                .iter()
                .any(|c| c.is_ascii_digit() || matches!(c, '_' | '.' | '$') || !c.is_ascii());
            if is_name {
                push_placeholder(&mut out);
            } else {
                out.extend(word.iter().map(char::to_ascii_lowercase));
            }
            at = end;
        } else if c.is_whitespace() {
            if !out.ends_with(' ') {
                out.push(' ');
            }
            at += 1;
        } else {
            out.push(c);
            at += 1;
        }
    }
    out.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use query_result_oracle::Row;
    use query_result_oracle::{ResultSet, diff_result_sets};

    fn rows(rows: Vec<Vec<Value>>) -> ResultSet {
        let width = rows.first().map_or(1, Vec::len);
        ResultSet::new(width, rows.into_iter().map(Row).collect()).unwrap()
    }

    fn difference(turso: Vec<Vec<Value>>, reference: Vec<Vec<Value>>) -> RowsDifference {
        RowsDifference::of(&diff_result_sets(&rows(turso), &rows(reference)))
    }

    #[test]
    fn text_rows_are_paired_by_the_fewest_different_values() {
        let row = |values: [&str; 2]| values.map(|value| Some(value.to_string())).to_vec();
        // In sorted order, the first row of Turso stands next to the other
        // row of the reference. Each row differs from its own row only in
        // the last digits of the real.
        let turso = [
            row(["100.00000000000001", "1"]),
            row(["9.999999999999998", "2"]),
        ];
        let reference = [row(["10", "2"]), row(["100", "1"])];
        assert_eq!(
            RowsDifference::of_text_rows(
                &turso.iter().collect::<Vec<_>>(),
                &reference.iter().collect::<Vec<_>>()
            ),
            RowsDifference::CloseReals
        );
    }

    #[test]
    fn an_integer_and_the_same_real_are_equal_numbers() {
        assert_eq!(
            difference(vec![vec![Value::Integer(0)]], vec![vec![Value::Real(0.0)]]),
            RowsDifference::EqualNumbers
        );
        assert_eq!(
            difference(
                vec![vec![Value::Real(-3.0)]],
                vec![vec![Value::Integer(-3)]]
            ),
            RowsDifference::EqualNumbers
        );
        assert_eq!(
            difference(vec![vec![Value::Integer(1)]], vec![vec![Value::Real(1.5)]]),
            RowsDifference::Values {
                turso: ValueClass::Integer,
                reference: ValueClass::Real,
            }
        );
    }

    #[test]
    fn error_classes_drop_names_and_numbers() {
        assert_eq!(
            error_class("Parse error: no such table: aux.tbl_persistent_farrow"),
            "parse error: no such table: ?"
        );
        assert_eq!(error_class("no such table: t0"), "no such table: ?");
        assert_eq!(
            error_class(
                "cannot drop column \"col_a\": it is referenced in the index idx_b; position in index is 0"
            ),
            "cannot drop column ?: it is referenced in the index ?; position in index is ?"
        );
        assert_eq!(
            error_class("UNIQUE constraint failed: t1.c2 (19)"),
            "unique constraint failed: ? (?)"
        );
        assert_eq!(error_class("integer overflow"), "integer overflow");
    }

    #[test]
    fn a_blob_where_the_reference_has_text_is_a_value_difference() {
        assert_eq!(
            difference(
                vec![vec![Value::Integer(1), Value::Blob(vec![0x41])]],
                vec![vec![Value::Integer(1), Value::Text("A".to_string())]],
            ),
            RowsDifference::Values {
                turso: ValueClass::Blob,
                reference: ValueClass::Text,
            }
        );
    }

    #[test]
    fn the_pair_with_the_fewest_differences_decides_the_classes() {
        // The first rows of each side differ in both columns; the rows that
        // belong together differ in the second column only.
        assert_eq!(
            difference(
                vec![
                    vec![Value::Integer(1), Value::Integer(5)],
                    vec![Value::Integer(2), Value::Integer(6)],
                ],
                vec![
                    vec![Value::Integer(1), Value::Real(5.5)],
                    vec![Value::Integer(2), Value::Real(6.5)],
                ],
            ),
            RowsDifference::Values {
                turso: ValueClass::Integer,
                reference: ValueClass::Real,
            }
        );
    }

    #[test]
    fn row_counts_decide_before_values() {
        let one = || vec![Value::Integer(1)];
        assert_eq!(
            difference(vec![one(), one()], vec![one()]),
            RowsDifference::MoreRows
        );
        assert_eq!(
            difference(vec![one()], vec![one(), one()]),
            RowsDifference::FewerRows
        );
    }

    #[test]
    fn reals_a_few_steps_apart_are_close() {
        let sum = 0.1 + 0.2;
        assert_eq!(
            difference(vec![vec![Value::Real(sum)]], vec![vec![Value::Real(0.3)]]),
            RowsDifference::CloseReals
        );
        assert_eq!(
            difference(vec![vec![Value::Real(0.3)]], vec![vec![Value::Real(0.31)]]),
            RowsDifference::Values {
                turso: ValueClass::Real,
                reference: ValueClass::Real,
            }
        );
        assert_eq!(ulps_apart(-0.0, 0.0), Some(0));
        assert_eq!(ulps_apart(f64::NAN, 0.0), None);
    }
}
