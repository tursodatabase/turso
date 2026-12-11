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

/// A pair of SQLSTATEs that the oracle accepts although they differ, because
/// tursopg has a known gap there.
#[derive(Debug, PartialEq, Eq)]
pub struct SqlstateGap {
    /// The SQLSTATE that PostgreSQL reports.
    pub postgres: &'static str,
    /// The SQLSTATE that tursopg reports instead.
    pub turso: &'static str,
    /// The statements that can show the gap. The pair is a mismatch for any
    /// other statement.
    pub statements: GapStatements,
    /// The gap that causes the difference. The pair is accepted only when
    /// the run avoids it.
    pub gap: KnownGap,
}

/// The kinds of statement that a [`SqlstateGap`] covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GapStatements {
    /// DELETE, UPDATE, and INSERT ... ON CONFLICT DO UPDATE: the statements
    /// that delete or change a parent key.
    ParentKeyWrites,
    /// UPDATE and INSERT ... ON CONFLICT DO UPDATE.
    UpdatesAndUpserts,
    /// DROP INDEX.
    DropIndex,
}

impl GapStatements {
    /// Whether `sql` is one of these statements. The PostgreSQL dialect
    /// generates no WITH clause on a write, so the first keyword names the
    /// statement.
    fn cover(self, sql: &str) -> bool {
        let sql = sql.trim_start();
        let upsert = sql.starts_with("INSERT ") && sql.contains(" DO UPDATE SET ");
        match self {
            GapStatements::ParentKeyWrites => {
                sql.starts_with("DELETE ") || sql.starts_with("UPDATE ") || upsert
            }
            GapStatements::UpdatesAndUpserts => sql.starts_with("UPDATE ") || upsert,
            GapStatements::DropIndex => sql.starts_with("DROP INDEX "),
        }
    }
}

/// The SQLSTATE differences that the oracle can accept. Remove an entry when
/// its gap is closed.
pub const KNOWN_SQLSTATE_GAPS: &[SqlstateGap] = &[
    SqlstateGap {
        postgres: "23001",
        turso: "23503",
        statements: GapStatements::ParentKeyWrites,
        gap: KnownGap::TursopgReportsRestrictAsForeignKeyViolation,
    },
    SqlstateGap {
        postgres: "23505",
        turso: "23503",
        statements: GapStatements::UpdatesAndUpserts,
        gap: KnownGap::TursopgChecksForeignKeysBeforeUnique,
    },
    SqlstateGap {
        postgres: "42704",
        turso: "22000",
        statements: GapStatements::DropIndex,
        gap: KnownGap::TursopgReportsMissingIndexAs22000,
    },
];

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
    Mismatch(String),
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
        let outcome_note = match &verdict {
            Verdict::Mismatch(reason) => format!("\n{reason}"),
            Verdict::Match | Verdict::KnownGap(_) | Verdict::Warning(_) => String::new(),
        };
        return Verdict::Mismatch(format!(
            "transaction state differs: postgres {:?}, tursopg {:?}{outcome_note}",
            postgres.tx, turso.tx
        ));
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
            match compare_row_multisets(postgres_rows, turso_rows) {
                None => Verdict::Match,
                Some(diff) if unordered_limit && postgres_rows.len() == turso_rows.len() => {
                    Verdict::Warning(format!("LIMIT without a unique ORDER BY: {diff}"))
                }
                Some(diff) => Verdict::Mismatch(format!("rows differ: {diff}")),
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
                None => Verdict::Mismatch(format!(
                    "SQLSTATE differs: postgres {}, tursopg {}",
                    describe(postgres),
                    describe(turso)
                )),
            }
        }
        (Outcome::Command | Outcome::Rows(_) | Outcome::Error { .. }, _) => {
            Verdict::Mismatch(format!(
                "outcome differs: postgres {}, tursopg {}",
                describe(postgres),
                describe(turso)
            ))
        }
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

/// Compare two row sets as multisets: the order of the rows does not matter,
/// but how often each row occurs does. Returns `None` when they are equal,
/// else a description of the rows that only one engine returned.
pub fn compare_row_multisets(postgres: &[Row], turso: &[Row]) -> Option<String> {
    let mut counts: BTreeMap<&Row, i64> = BTreeMap::new();
    for row in postgres {
        *counts.entry(row).or_default() += 1;
    }
    for row in turso {
        *counts.entry(row).or_default() -= 1;
    }
    let only_in = |sign: i64| -> Vec<String> {
        counts
            .iter()
            .filter(|(_, count)| count.signum() == sign)
            .flat_map(|(row, count)| {
                std::iter::repeat_n(format_row(row), count.unsigned_abs() as usize)
            })
            .collect()
    };
    let only_postgres = only_in(1);
    let only_turso = only_in(-1);
    if only_postgres.is_empty() && only_turso.is_empty() {
        return None;
    }
    Some(format!(
        "postgres has {} row(s), tursopg has {}\n  only in postgres: {}\n  only in tursopg:  {}",
        postgres.len(),
        turso.len(),
        list_rows(&only_postgres),
        list_rows(&only_turso)
    ))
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
    fn allow_listed_sqlstates_are_known_gaps() {
        for (sql, postgres_code, turso_code) in [
            ("DELETE FROM p WHERE id = 1", "23001", "23503"),
            ("UPDATE c SET k = 2", "23505", "23503"),
            (
                "INSERT INTO c VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET k = 2",
                "23505",
                "23503",
            ),
            ("DROP INDEX missing_index", "42704", "22000"),
        ] {
            let verdict = compare_steps(
                sql,
                &step(error(postgres_code), TxState::Aborted),
                &step(error(turso_code), TxState::Aborted),
                false,
                &AvoidedGaps::all(),
            );
            let Verdict::KnownGap(gap) = verdict else {
                panic!(
                    "{sql}: {postgres_code} vs {turso_code} must be a known gap, got {verdict:?}"
                );
            };
            assert_eq!((gap.postgres, gap.turso), (postgres_code, turso_code));
        }
    }

    #[test]
    fn allow_listed_sqlstates_of_other_statements_mismatch() {
        for (sql, postgres_code, turso_code) in [
            ("INSERT INTO c VALUES (1, 2)", "23505", "23503"),
            (
                "INSERT INTO c VALUES (1, 2) ON CONFLICT DO NOTHING",
                "23505",
                "23503",
            ),
            ("DELETE FROM c WHERE id = 1", "23505", "23503"),
            ("INSERT INTO c VALUES (1, 2)", "23001", "23503"),
            ("CREATE TABLE t (a my_type)", "42704", "22000"),
        ] {
            let verdict = compare_steps(
                sql,
                &step(error(postgres_code), TxState::Aborted),
                &step(error(turso_code), TxState::Aborted),
                false,
                &AvoidedGaps::all(),
            );
            assert!(
                matches!(verdict, Verdict::Mismatch(_)),
                "{sql}: {verdict:?}"
            );
        }
    }

    #[test]
    fn sqlstate_pairs_of_gaps_not_avoided_mismatch() {
        let verdict = compare_steps(
            "DELETE FROM p WHERE id = 1",
            &step(error("23001"), TxState::Aborted),
            &step(error("23503"), TxState::Aborted),
            false,
            &AvoidedGaps::none(),
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }

    #[test]
    fn the_allow_list_is_one_way() {
        // tursopg reporting 23001 (restrict_violation) where PostgreSQL
        // reports 23503 (foreign_key_violation) is not a known gap: it would
        // mean that tursopg applies RESTRICT wrongly.
        let verdict = compare(
            &step(error("23503"), TxState::Idle),
            &step(error("23001"), TxState::Idle),
            false,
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

    #[test]
    fn transaction_state_must_match() {
        let verdict = compare(
            &step(error("23505"), TxState::Aborted),
            &step(error("23505"), TxState::Active),
            false,
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
        // A known SQLSTATE gap does not hide a transaction state difference.
        let verdict = compare(
            &step(error("23001"), TxState::Aborted),
            &step(error("23503"), TxState::Idle),
            false,
        );
        assert!(matches!(verdict, Verdict::Mismatch(_)), "{verdict:?}");
    }
}
