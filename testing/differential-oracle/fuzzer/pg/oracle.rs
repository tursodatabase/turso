//! The comparison rules of the PostgreSQL mode.
//!
//! PostgreSQL is the reference. A statement matches when both engines report
//! the same kind of outcome, the same transaction state, the same SQLSTATE
//! for an error, and the same rows, compared as multisets. A SQLSTATE pair in
//! [`KNOWN_SQLSTATE_GAPS`] also matches when the run avoids its gap and the
//! statement is of a kind that the gap covers. Error messages are not
//! compared.

use std::collections::BTreeMap;

use sql_gen::{AvoidedGaps, KnownGap};

use super::engine::{Outcome, Row, StepResult};
use crate::divergence::{Divergence, Failure, RowsDifference, error_class};

/// A pair of SQLSTATEs that the oracle accepts although they differ, because
/// tursopg has a known gap there.
#[derive(Debug, PartialEq, Eq)]
pub struct SqlstateGap {
    /// The SQLSTATE that PostgreSQL reports.
    pub(super) postgres: &'static str,
    /// The SQLSTATE that tursopg reports instead.
    pub(super) turso: &'static str,
    /// The statements that can show the gap. The pair is a mismatch for any
    /// other statement.
    statements: GapStatements,
    /// The gap that causes the difference. The pair is accepted only when
    /// the run avoids it.
    pub(super) gap: KnownGap,
}

/// The kinds of statement that a [`SqlstateGap`] covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GapStatements {
    /// DROP INDEX.
    DropIndex,
}

impl GapStatements {
    /// Whether `sql` is one of these statements, which its first keyword
    /// names.
    fn cover(self, sql: &str) -> bool {
        let sql = sql.trim_start();

        match self {
            GapStatements::DropIndex => sql.starts_with("DROP INDEX "),
        }
    }
}

/// The SQLSTATE differences that the oracle can accept. Remove an entry when
/// its gap is closed.
pub const KNOWN_SQLSTATE_GAPS: &[SqlstateGap] = &[SqlstateGap {
    postgres: "42704",
    turso: "22000",
    statements: GapStatements::DropIndex,
    gap: KnownGap::TursopgReportsMissingIndexAs22000,
}];

/// The result of comparing one statement.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Both engines agree.
    Match,
    /// The engines report different SQLSTATEs that [`KNOWN_SQLSTATE_GAPS`]
    /// accepts for an avoided gap.
    KnownGap(&'static SqlstateGap),
    /// The engines return different rows, but the statement has a LIMIT that
    /// does not fix which rows it returns, so both results are correct.
    Warning(String),
    /// The engines disagree.
    Mismatch(Failure),
}

/// Compare the results of statement `sql`. `unordered_limit` tells that the
/// statement has a LIMIT whose rows depend on the scan order. `avoided` are
/// the gaps whose SQLSTATE differences the comparison accepts.
pub fn compare_steps(
    sql: &str,
    postgres: &StepResult,
    turso: &StepResult,
    unordered_limit: bool,
    avoided: &AvoidedGaps,
) -> Verdict {
    let verdict = compare_outcomes(
        sql,
        &postgres.outcome,
        &turso.outcome,
        unordered_limit,
        avoided,
    );
    if postgres.tx != turso.tx {
        let states = format!(
            "transaction state differs: postgres {:?}, tursopg {:?}",
            postgres.tx, turso.tx
        );
        return Verdict::Mismatch(match verdict {
            // The results differ too. They are the failure: an error of one
            // engine alone is what gives that engine another state.
            Verdict::Mismatch(failure) => {
                let reason = format!("{states}\n{failure}");
                Failure::new(failure.divergence, reason)
            }
            Verdict::Match | Verdict::KnownGap(_) | Verdict::Warning(_) => {
                Failure::new(Divergence::TransactionState, states)
            }
        });
    }
    verdict
}

fn compare_outcomes(
    sql: &str,
    postgres: &Outcome,
    turso: &Outcome,
    unordered_limit: bool,
    avoided: &AvoidedGaps,
) -> Verdict {
    match (postgres, turso) {
        (Outcome::Command, Outcome::Command) => Verdict::Match,
        (Outcome::Rows(postgres_rows), Outcome::Rows(turso_rows)) => {
            match row_multiset_difference(postgres_rows, turso_rows) {
                None => Verdict::Match,
                Some(diff) if unordered_limit && postgres_rows.len() == turso_rows.len() => {
                    Verdict::Warning(format!("LIMIT without a unique ORDER BY: {diff}"))
                }
                Some(diff) => Verdict::Mismatch(Failure::new(
                    Divergence::Rows(diff.class()),
                    format!("rows differ: {diff}"),
                )),
            }
        }
        (
            Outcome::Error {
                sqlstate: postgres_code,
                ..
            },
            Outcome::Error {
                sqlstate: turso_code,
                ..
            },
        ) => {
            if postgres_code == turso_code {
                return Verdict::Match;
            }
            match known_sqlstate_gap(sql, postgres_code, turso_code, avoided) {
                Some(gap) => Verdict::KnownGap(gap),
                None => Verdict::Mismatch(Failure::new(
                    Divergence::ErrorCodes {
                        turso: turso_code.clone(),
                        reference: postgres_code.clone(),
                    },
                    format!(
                        "SQLSTATE differs: postgres {}, tursopg {}",
                        describe(postgres),
                        describe(turso)
                    ),
                )),
            }
        }
        (Outcome::Command | Outcome::Rows(_) | Outcome::Error { .. }, _) => {
            let divergence = match (postgres, turso) {
                (Outcome::Error { sqlstate, message }, _) => {
                    Divergence::ReferenceError(class_of_error(sqlstate, message))
                }
                (_, Outcome::Error { sqlstate, message }) => {
                    Divergence::TursoError(class_of_error(sqlstate, message))
                }
                (Outcome::Command | Outcome::Rows(_), Outcome::Command | Outcome::Rows(_)) => {
                    Divergence::ResultKind
                }
            };
            Verdict::Mismatch(Failure::new(
                divergence,
                format!(
                    "outcome differs: postgres {}, tursopg {}",
                    describe(postgres),
                    describe(turso)
                ),
            ))
        }
    }
}

/// The class of an error that one engine alone gives: the SQLSTATE and the
/// words of the message. The message of tursopg says what it does not
/// support.
fn class_of_error(sqlstate: &str, message: &str) -> String {
    format!("{sqlstate} {}", error_class(message))
}

/// Whether the outcome of a statement on tursopg alone rules out the
/// divergence `target` for the statement: [`compare_steps`] does not give
/// `target` with that outcome, whatever PostgreSQL does. The shrinker runs
/// tursopg first, and a statement that is ruled out needs no run on the
/// server.
///
/// `turso` runs the statement. It is not called for a divergence that the
/// outcome of tursopg does not decide, such as tables that differ after the
/// statement. `false` says nothing.
pub(super) fn turso_rules_out(
    target: &Divergence,
    turso: impl FnOnce() -> Option<Outcome>,
) -> bool {
    match target {
        Divergence::TursoError(class) => turso().is_some_and(|outcome| match outcome {
            Outcome::Error { sqlstate, message } => *class != class_of_error(&sqlstate, &message),
            Outcome::Command | Outcome::Rows(_) => true,
        }),
        Divergence::ErrorCodes { turso: code, .. } => {
            turso().is_some_and(|outcome| match outcome {
                Outcome::Error { sqlstate, .. } => *code != sqlstate,
                Outcome::Command | Outcome::Rows(_) => true,
            })
        }
        // Two errors give `ErrorCodes` or no failure.
        Divergence::ReferenceError(_) | Divergence::ResultKind => {
            turso().is_some_and(|outcome| matches!(outcome, Outcome::Error { .. }))
        }
        Divergence::Rows(_) => turso().is_some_and(|outcome| !matches!(outcome, Outcome::Rows(_))),
        Divergence::TursoRefusal(_)
        | Divergence::ReferenceRefusal(_)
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
        | Divergence::SkippedExpression(_) => false,
    }
}

/// The allow-list entry for a pair of differing SQLSTATEs of statement
/// `sql`, if there is one and the run avoids its gap.
fn known_sqlstate_gap(
    sql: &str,
    postgres: &str,
    turso: &str,
    avoided: &AvoidedGaps,
) -> Option<&'static SqlstateGap> {
    KNOWN_SQLSTATE_GAPS.iter().find(|gap| {
        gap.postgres == postgres
            && gap.turso == turso
            && gap.statements.cover(sql)
            && avoided.contains(gap.gap)
    })
}

fn describe(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Rows(rows) => format!("{} row(s)", rows.len()),
        Outcome::Command => "command completed".to_string(),
        Outcome::Error { sqlstate, message } => format!("error {sqlstate} ({message})"),
    }
}

/// The largest number of differing rows that a message lists for each engine.
const MAX_LISTED_ROWS: usize = 10;

/// How two row sets differ as multisets.
pub(super) struct RowMultisetDifference<'a> {
    postgres_rows: usize,
    turso_rows: usize,
    /// The rows that tursopg lacks, sorted, each as often as it lacks them.
    only_postgres: Vec<&'a Row>,
    /// The rows that PostgreSQL lacks.
    only_turso: Vec<&'a Row>,
}

impl RowMultisetDifference<'_> {
    /// The class of the difference, for the signature of the failure.
    pub(super) fn class(&self) -> RowsDifference {
        RowsDifference::of_text_rows(&self.only_turso, &self.only_postgres)
    }
}

impl std::fmt::Display for RowMultisetDifference<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let list =
            |rows: &[&Row]| list_rows(&rows.iter().map(|row| format_row(row)).collect::<Vec<_>>());
        write!(
            f,
            "postgres has {} row(s), tursopg has {}\n  only in postgres: {}\n  only in tursopg:  {}",
            self.postgres_rows,
            self.turso_rows,
            list(&self.only_postgres),
            list(&self.only_turso)
        )
    }
}

/// Compare two row sets as multisets: the order of the rows does not matter,
/// but how often each row occurs does. Returns `None` when they are equal,
/// else the rows that only one engine returned.
pub(super) fn row_multiset_difference<'a>(
    postgres: &'a [Row],
    turso: &'a [Row],
) -> Option<RowMultisetDifference<'a>> {
    let mut counts: BTreeMap<&Row, i64> = BTreeMap::new();
    for row in postgres {
        *counts.entry(row).or_default() += 1;
    }
    for row in turso {
        *counts.entry(row).or_default() -= 1;
    }
    let only_in = |sign: i64| -> Vec<&'a Row> {
        counts
            .iter()
            .filter(|(_, count)| count.signum() == sign)
            .flat_map(|(row, count)| std::iter::repeat_n(*row, count.unsigned_abs() as usize))
            .collect()
    };
    let only_postgres = only_in(1);
    let only_turso = only_in(-1);
    if only_postgres.is_empty() && only_turso.is_empty() {
        return None;
    }
    Some(RowMultisetDifference {
        postgres_rows: postgres.len(),
        turso_rows: turso.len(),
        only_postgres,
        only_turso,
    })
}

/// A description of how two row sets differ as multisets, or `None` when
/// they are equal.
pub fn compare_row_multisets(postgres: &[Row], turso: &[Row]) -> Option<String> {
    row_multiset_difference(postgres, turso).map(|difference| difference.to_string())
}

fn list_rows(rows: &[String]) -> String {
    let mut listed = rows
        .iter()
        .take(MAX_LISTED_ROWS)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if rows.len() > MAX_LISTED_ROWS {
        listed.push_str(&format!(", ... ({} more)", rows.len() - MAX_LISTED_ROWS));
    }
    if listed.is_empty() {
        listed.push_str("(none)");
    }
    listed
}

fn format_row(row: &Row) -> String {
    let values: Vec<String> = row
        .iter()
        .map(|value| match value {
            Some(text) => format!("{text:?}"),
            None => "NULL".to_string(),
        })
        .collect();
    format!("({})", values.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::engine::TxState;

    fn rows(values: &[&[Option<&str>]]) -> Outcome {
        Outcome::Rows(
            values
                .iter()
                .map(|row| row.iter().map(|v| v.map(str::to_string)).collect())
                .collect(),
        )
    }

    fn error(sqlstate: &str) -> Outcome {
        Outcome::Error {
            sqlstate: sqlstate.to_string(),
            message: format!("message for {sqlstate}"),
        }
    }

    fn step(outcome: Outcome, tx: TxState) -> StepResult {
        StepResult { outcome, tx }
    }

    /// Compare the results of an UPDATE with every known gap avoided, as a
    /// run does by default.
    fn compare(postgres: &StepResult, turso: &StepResult, unordered_limit: bool) -> Verdict {
        compare_steps(
            "UPDATE t SET a = 1",
            postgres,
            turso,
            unordered_limit,
            &AvoidedGaps::all(),
        )
    }

    #[test]
    fn rows_in_another_order_match() {
        let postgres = step(rows(&[&[Some("1")], &[None], &[Some("2")]]), TxState::Idle);
        let turso = step(rows(&[&[Some("2")], &[Some("1")], &[None]]), TxState::Idle);
        assert_eq!(compare(&postgres, &turso, false), Verdict::Match);
    }

    #[test]
    fn a_duplicate_row_counts() {
        let postgres = step(
            rows(&[&[Some("1")], &[Some("1")], &[Some("2")]]),
            TxState::Idle,
        );
        let turso = step(
            rows(&[&[Some("1")], &[Some("2")], &[Some("2")]]),
            TxState::Idle,
        );
        let verdict = compare(&postgres, &turso, false);
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }

    #[test]
    fn null_differs_from_empty_text() {
        let postgres = step(rows(&[&[None]]), TxState::Idle);
        let turso = step(rows(&[&[Some("")]]), TxState::Idle);
        assert!(matches!(
            compare(&postgres, &turso, false),
            Verdict::Mismatch(_)
        ));
    }

    #[test]
    fn different_rows_under_an_unordered_limit_only_warn() {
        let postgres = step(rows(&[&[Some("1")]]), TxState::Idle);
        let turso = step(rows(&[&[Some("2")]]), TxState::Idle);
        assert!(matches!(
            compare(&postgres, &turso, true),
            Verdict::Warning(_)
        ));
        let turso_two_rows = step(rows(&[&[Some("1")], &[Some("2")]]), TxState::Idle);
        assert!(matches!(
            compare(&postgres, &turso_two_rows, true),
            Verdict::Mismatch(_)
        ));
    }

    #[test]
    fn an_error_of_one_engine_keeps_its_kind_when_the_transaction_states_differ() {
        // Inside BEGIN, an error aborts the transaction of its engine only.
        let verdict = compare_steps(
            "SELECT 0 FROM t NATURAL JOIN t t4",
            &step(rows(&[]), TxState::Active),
            &step(error("0A000"), TxState::Aborted),
            false,
            &AvoidedGaps::all(),
        );
        let Verdict::Mismatch(failure) = verdict else {
            panic!("{verdict:?}");
        };
        assert!(
            matches!(failure.divergence, Divergence::TursoError(_)),
            "{:?}",
            failure.divergence
        );
        assert!(failure.reason.starts_with("transaction state differs: "));

        // The results agree, so the states are the failure.
        let verdict = compare_steps(
            "COMMIT",
            &step(Outcome::Command, TxState::Idle),
            &step(Outcome::Command, TxState::Active),
            false,
            &AvoidedGaps::all(),
        );
        let Verdict::Mismatch(failure) = verdict else {
            panic!("{verdict:?}");
        };
        assert!(matches!(failure.divergence, Divergence::TransactionState));
    }

    /// Compare the errors of `sql`, with an aborted transaction on both
    /// engines.
    fn compare_errors(
        sql: &str,
        postgres_code: &str,
        turso_code: &str,
        avoided: &AvoidedGaps,
    ) -> Verdict {
        compare_steps(
            sql,
            &step(error(postgres_code), TxState::Aborted),
            &step(error(turso_code), TxState::Aborted),
            false,
            avoided,
        )
    }

    #[test]
    fn allow_listed_sqlstates_are_known_gaps() {
        let verdict = compare_errors(
            "DROP INDEX missing_index",
            "42704",
            "22000",
            &AvoidedGaps::all(),
        );

        let Verdict::KnownGap(gap) = verdict else {
            panic!("42704 vs 22000 of DROP INDEX must be a known gap, got {verdict:?}");
        };

        assert_eq!(gap.gap, KnownGap::TursopgReportsMissingIndexAs22000);
    }

    #[test]
    fn allow_listed_sqlstates_of_other_statements_mismatch() {
        for sql in [
            "CREATE TABLE t (a my_type)",
            "DROP TABLE missing_table",
            "SELECT 1 FROM t",
        ] {
            let verdict = compare_errors(sql, "42704", "22000", &AvoidedGaps::all());
            assert!(
                matches!(verdict, Verdict::Mismatch(_)),
                "{sql}: {verdict:?}"
            );
        }
    }

    #[test]
    fn sqlstate_pairs_of_closed_gaps_mismatch() {
        // tursopg reporting 23503 (foreign_key_violation) where PostgreSQL
        // reports 23001 (restrict_violation), or 23505 (unique_violation)
        // for a statement that also violates a foreign key, is not a known
        // gap.
        for (sql, postgres_code) in [
            ("DELETE FROM p WHERE id = 1", "23001"),
            ("UPDATE c SET k = 2", "23505"),
            (
                "INSERT INTO c VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET k = 2",
                "23505",
            ),
        ] {
            let verdict = compare_errors(sql, postgres_code, "23503", &AvoidedGaps::all());
            assert!(
                matches!(verdict, Verdict::Mismatch(_)),
                "{sql}: {verdict:?}"
            );
        }
    }

    #[test]
    fn sqlstate_pairs_of_gaps_not_avoided_mismatch() {
        let mut all_but_missing_index = AvoidedGaps::all();
        all_but_missing_index.remove(KnownGap::TursopgReportsMissingIndexAs22000);

        for avoided in [all_but_missing_index, AvoidedGaps::none()] {
            let verdict = compare_errors("DROP INDEX missing_index", "42704", "22000", &avoided);
            assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
        }
    }

    #[test]
    fn the_allow_list_is_one_way() {
        // tursopg reporting 42704 (undefined_object) where PostgreSQL
        // reports 22000 (data_exception) is not the known gap.
        let verdict = compare_errors(
            "DROP INDEX missing_index",
            "22000",
            "42704",
            &AvoidedGaps::all(),
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }

    #[test]
    fn other_sqlstate_differences_mismatch() {
        let verdict = compare(
            &step(error("42P01"), TxState::Idle),
            &step(error("42703"), TxState::Idle),
            false,
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }

    #[test]
    fn same_sqlstate_with_other_message_matches() {
        let postgres = step(
            Outcome::Error {
                sqlstate: "3B001".to_string(),
                message: "savepoint \"x\" does not exist".to_string(),
            },
            TxState::Aborted,
        );
        let turso = step(
            Outcome::Error {
                sqlstate: "3B001".to_string(),
                message: "no such savepoint: x".to_string(),
            },
            TxState::Aborted,
        );
        assert_eq!(compare(&postgres, &turso, false), Verdict::Match);
    }

    #[test]
    fn outcome_kinds_must_match() {
        let verdict = compare(
            &step(Outcome::Command, TxState::Idle),
            &step(rows(&[]), TxState::Idle),
            false,
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
        let verdict = compare(
            &step(Outcome::Command, TxState::Idle),
            &step(error("23505"), TxState::Idle),
            false,
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }

    /// The outcomes of the two engines for the tests of
    /// [`turso_rules_out`]: each kind, and two of each kind that differ.
    fn outcomes() -> Vec<Outcome> {
        vec![
            Outcome::Command,
            rows(&[&[Some("1")]]),
            rows(&[&[Some("2")]]),
            error("22012"),
            error("22003"),
            error("42601"),
        ]
    }

    #[test]
    fn the_outcome_of_tursopg_never_rules_out_the_divergence_of_the_comparison() {
        for postgres in outcomes() {
            for turso in outcomes() {
                let verdict = compare(
                    &step(postgres.clone(), TxState::Idle),
                    &step(turso.clone(), TxState::Idle),
                    false,
                );
                let Verdict::Mismatch(failure) = verdict else {
                    continue;
                };
                assert!(
                    !turso_rules_out(&failure.divergence, || Some(turso.clone())),
                    "{postgres:?} and {turso:?} give {:?}",
                    failure.divergence
                );
            }
        }
    }

    #[test]
    fn the_outcome_of_tursopg_rules_out_each_divergence_that_needs_another_outcome() {
        // Each divergence of a pair of outcomes, with each outcome of
        // tursopg: it is ruled out when no outcome of PostgreSQL gives it.
        let mut ruled_out = 0;
        for postgres in outcomes() {
            for turso in outcomes() {
                let verdict = compare(
                    &step(postgres.clone(), TxState::Idle),
                    &step(turso.clone(), TxState::Idle),
                    false,
                );
                let Verdict::Mismatch(failure) = verdict else {
                    continue;
                };
                for other in outcomes() {
                    let possible = outcomes().into_iter().any(|postgres| {
                        let verdict = compare(
                            &step(postgres, TxState::Idle),
                            &step(other.clone(), TxState::Idle),
                            false,
                        );
                        matches!(verdict, Verdict::Mismatch(f) if f.divergence == failure.divergence)
                    });
                    let rules_out = turso_rules_out(&failure.divergence, || Some(other.clone()));
                    // A rows difference has a class, and the rows of
                    // tursopg alone do not decide the class.
                    if !matches!(failure.divergence, Divergence::Rows(_)) {
                        assert_eq!(
                            rules_out, !possible,
                            "{:?} with the tursopg outcome {other:?}",
                            failure.divergence
                        );
                    }
                    assert!(!rules_out || !possible);
                    ruled_out += usize::from(rules_out);
                }
            }
        }
        assert!(ruled_out > 20, "{ruled_out}");
    }

    #[test]
    fn a_divergence_that_tursopg_does_not_decide_needs_no_run_of_tursopg() {
        let tables = Divergence::Tables(RowsDifference::Columns);
        assert!(!turso_rules_out(&tables, || panic!("tursopg ran")));
        // Without an outcome of tursopg, nothing is ruled out.
        assert!(!turso_rules_out(&Divergence::ResultKind, || None));
    }

    #[test]
    fn transaction_state_must_match() {
        let verdict = compare(
            &step(error("23505"), TxState::Aborted),
            &step(error("23505"), TxState::Active),
            false,
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
        // A known SQLSTATE gap does not hide a transaction state difference.
        let verdict = compare_steps(
            "DROP INDEX missing_index",
            &step(error("42704"), TxState::Aborted),
            &step(error("22000"), TxState::Idle),
            false,
            &AvoidedGaps::all(),
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }
}
