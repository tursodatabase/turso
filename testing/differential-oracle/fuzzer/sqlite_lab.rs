//! The engines of a SQLite run, for the shrinker.

use crate::divergence::{Divergence, Failure, error_class};
use crate::engine_pair::{Checks, EnginePair};
use crate::generate::GeneratedStatement;
use crate::oracle::{HiddenRowids, QueryResult};
use crate::shrinker::{Lab, Ran, RanRows, Repro};
use crate::tokens::tokenize;
use query_result_oracle::Value;
use sql_gen::AvoidedGaps;

/// A [`Lab`] with Turso and SQLite, which checks the last statement as a
/// fuzzer run checks a statement.
pub struct SqliteLab {
    checks: Checks,
    /// Turn MVCC on in Turso, as a run with `--mvcc` does.
    mvcc: bool,
    /// Check the last statement with subquery unnesting forced and
    /// disabled, as the run did for the statement that failed.
    unnesting: bool,
    /// The engines of the last script, when its last statement was a query.
    /// The next script with the same setup and a query as its last statement
    /// runs on them, because a query does not change them.
    reusable: Option<(Vec<String>, EnginePair)>,
}

impl SqliteLab {
    pub(crate) fn new(checks: Checks, mvcc: bool, unnesting: bool) -> Self {
        Self {
            checks,
            mvcc,
            unnesting,
            reusable: None,
        }
    }

    /// A lab for a script from a file, with the checks that the flags of
    /// the command line turn on.
    pub fn for_flags(mvcc: bool, reexecution: bool, integrity: bool) -> Self {
        let checks = Checks {
            rowids: HiddenRowids::for_run(mvcc, &AvoidedGaps::all()),
            reexecution,
            integrity: integrity && !mvcc,
        };
        Self::new(checks, mvcc, false)
    }

    /// The engines to run the last statement of `repro` on: the engines of
    /// the script before when they are in the same state, or fresh engines.
    /// Returns `None` when the setup does not replay.
    fn engines(&mut self, repro: &Repro, stmt: &GeneratedStatement) -> Option<EnginePair> {
        match self.reusable.take() {
            Some((setup, pair)) if stmt.is_read_only() && setup == repro.setup => Some(pair),
            _ => quietly(|| self.build(&repro.setup)).ok()?,
        }
    }

    /// Open fresh engines and run the setup. Returns `None` when the setup
    /// does not replay.
    fn build(&self, setup: &[String]) -> Option<EnginePair> {
        let pair = EnginePair::open().ok()?;
        // A run turns MVCC on after it attaches `aux`, because Turso cannot
        // attach a database in MVCC mode.
        let mut mvcc_is_on = !self.mvcc;
        for sql in setup {
            let attaches = tokenize(sql)
                .first()
                .is_some_and(|token| token.is_keyword("ATTACH"));
            if !mvcc_is_on && !attaches {
                pair.turn_mvcc_on().ok()?;
                mvcc_is_on = true;
            }
            let (turso, sqlite) = pair.run_both(sql);
            if turso.is_error() != sqlite.is_error() {
                return None;
            }
        }
        if !mvcc_is_on {
            pair.turn_mvcc_on().ok()?;
        }
        pair.state_difference(self.checks.rowids)
            .is_none()
            .then_some(pair)
    }
}

impl Lab for SqliteLab {
    fn failure(&mut self, repro: &Repro) -> Option<Failure> {
        let mut stmt = GeneratedStatement::replayed(&repro.statement);
        stmt.check_unnesting_invariant = self.unnesting && stmt.is_read_only();
        let pair = self.engines(repro, &stmt)?;
        let checks = self.checks;
        match quietly(|| pair.check_statement(&stmt, checks)) {
            Ok(failure) => {
                if stmt.is_read_only() {
                    self.reusable = Some((repro.setup.clone(), pair));
                }
                failure
            }
            Err(panic) => Some(Failure::new(
                Divergence::Panic(crate::divergence::error_class(&panic)),
                format!("Turso panicked:\n  SQL: {}\n  {panic}", repro.statement),
            )),
        }
    }

    fn runtime_errors(&mut self, repro: &Repro) -> Option<(String, String)> {
        let stmt = GeneratedStatement::replayed(&repro.statement);
        if !stmt.is_read_only() {
            return None;
        }
        let pair = self.engines(repro, &stmt)?;
        let errors = quietly(|| pair.runtime_errors(&repro.statement)).ok()?;
        self.reusable = Some((repro.setup.clone(), pair));
        errors
    }

    fn results(&mut self, repro: &Repro) -> Option<(Ran, Ran)> {
        let stmt = GeneratedStatement::replayed(&repro.statement);
        if !stmt.is_read_only() {
            return None;
        }
        let pair = self.engines(repro, &stmt)?;
        let (turso, reference) = quietly(|| pair.run_both(&repro.statement)).ok()?;
        self.reusable = Some((repro.setup.clone(), pair));
        Some((ran(turso), ran(reference)))
    }

    fn forget_engines(&mut self) {
        self.reusable = None;
    }

    fn replays_on_a_server(&self) -> bool {
        false
    }
}

fn ran(result: QueryResult) -> Ran {
    // The text of a real, also for the integers that a real holds exactly.
    let number = |value: &Value| match value {
        Value::Integer(integer)
            if (*integer as f64) as i64 == *integer && integer.unsigned_abs() < 1 << 53 =>
        {
            format!("{:?}", Value::Real(*integer as f64))
        }
        Value::Null | Value::Integer(_) | Value::Real(_) | Value::Text(_) | Value::Blob(_) => {
            format!("{value:?}")
        }
    };
    match result {
        QueryResult::Rows(rows) => Ran::Rows(RanRows::new(rows.rows().iter().map(|row| {
            let numbers: Vec<String> = row.0.iter().map(number).collect();
            (format!("{:?}", row.0), numbers.join(", "))
        }))),
        QueryResult::Ok => Ran::Done,
        QueryResult::Error(error) => Ran::Error(error_class(&error)),
    }
}

/// Run `f` and return the message of a panic in it. The panic prints
/// nothing: a shrink runs a panicking statement many times. A panic on
/// another thread still prints.
fn quietly<T>(f: impl FnOnce() -> T) -> Result<T, String> {
    thread_local! {
        static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !QUIET.with(std::cell::Cell::get) {
                previous(info);
            }
        }));
    });
    QUIET.with(|quiet| quiet.set(true));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    QUIET.with(|quiet| quiet.set(false));
    result.map_err(|panic| {
        panic
            .downcast_ref::<&str>()
            .map(|message| message.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string())
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::divergence::RowsDifference;
    use crate::shrinker::{Classifier, ShrunkScript, shrink};

    fn sqlite_shrink(script: &str) -> ShrunkScript {
        let start = Repro::from_script(script).unwrap();
        let mut lab = SqliteLab::new(Checks::default(), false, false);
        let target = lab.failure(&start).expect("the start must fail").divergence;
        shrink(&mut lab, &[start], &target, Duration::from_secs(120)).unwrap()
    }

    #[test]
    fn a_real_difference_shrinks_to_its_kernel() {
        // `x'41' || x'42'` is a BLOB in Turso and TEXT in SQLite.
        let shrunk = sqlite_shrink(
            "ATTACH ':memory:' AS aux;\n\
             CREATE TABLE tbl_a (col_1 INTEGER PRIMARY KEY, col_2 TEXT, col_3 BLOB);\n\
             CREATE TABLE aux.tbl_b (col_4 INT, col_5 REAL);\n\
             INSERT INTO tbl_a VALUES (1, 'one', X'0102'), (2, 'two', X'0304');\n\
             INSERT INTO aux.tbl_b VALUES (7, 1.5);\n\
             CREATE INDEX idx_a ON tbl_a (col_2);\n\
             SELECT col_1, CASE WHEN col_1 > 0 THEN typeof(col_3 || X'41424344') ELSE 'none' END AS e, \
             upper(col_2) FROM tbl_a WHERE col_1 IN (SELECT col_4 - 6 FROM aux.tbl_b) ORDER BY col_1;\n",
        );
        assert!(shrunk.complete);
        assert_eq!(shrunk.repro.setup, Vec::<String>::new());
        assert_eq!(shrunk.repro.statement, "SELECT X'' || X''");
    }

    #[test]
    fn shrinking_goes_down_to_an_expression_over_the_rows_of_a_table() {
        // SQLite orders the blob by the length 1 and Turso by the length 2.
        // The failure is in the length, not in the aggregate.
        let shrunk = sqlite_shrink(
            "CREATE TABLE tbl_a (col_1);\n\
             INSERT INTO tbl_a VALUES ('ab');\n\
             INSERT INTO tbl_a VALUES (X'FF80');\n\
             SELECT (SELECT group_concat(hex(col_1) ORDER BY length(CAST(col_1 AS TEXT)), col_1) FROM tbl_a);\n",
        );
        assert_eq!(
            shrunk.repro.script(),
            "SELECT length(CAST(X'FF80' AS TEXT));\n"
        );
    }

    #[test]
    fn the_value_of_a_row_replaces_the_column_that_holds_it() {
        // The text of the blob X'FF80' has one character in SQLite and two
        // in Turso. The failure needs the value, not the table.
        let shrunk = sqlite_shrink(
            "CREATE TABLE tbl_a (col_1, col_2);\n\
             INSERT INTO tbl_a VALUES (1, X'FF80');\n\
             SELECT group_concat(length(CAST(col_2 AS TEXT))) FROM tbl_a;\n",
        );
        assert_eq!(
            shrunk.repro.script(),
            "SELECT length(CAST(X'FF80' AS TEXT));\n"
        );
        // The script started with text ('2' and '1' from group_concat) and
        // ends with the integers that the texts came from.
        assert_eq!(
            shrunk.failure.divergence.to_string(),
            "rows differ (integer where the reference has integer)"
        );
    }

    #[test]
    fn equal_numbers_are_a_chosen_duplicate_when_the_reference_has_the_row_of_turso() {
        let failure = |script: &str| {
            let mut lab = SqliteLab::for_flags(false, true, true);
            Classifier::new(&mut lab).failure(&Repro::from_script(script).unwrap())
        };
        // The table holds 0 and 0.0, and DISTINCT keeps one of them.
        let Some(kept) = failure(
            "CREATE TABLE t0(c0, c1);\nINSERT INTO t0 VALUES (1, 0.0);\n\
             INSERT INTO t0 VALUES (0, 0);\nCREATE INDEX i0 ON t0(c0);\n\
             SELECT DISTINCT c1 * '' FROM t0 ORDER BY c0 NULLS LAST;\n",
        ) else {
            // The engines agree: the difference that this test needs is gone.
            return;
        };
        assert_eq!(
            kept.divergence,
            Divergence::Rows(RowsDifference::ChosenDuplicate)
        );
    }

    #[test]
    fn rows_with_the_smallest_integer_are_compared() {
        // The row holds -9223372036854775808, which has no positive value.
        let repro = Repro::from_script(
            "CREATE TABLE t0(c0);\nINSERT INTO t0 VALUES (-7.0e+19);\n\
             SELECT CAST(c0 AS INTEGER) FROM t0 WHERE CASE WHEN ABS(CAST(c0 AS INTEGER)) THEN 0 END OR '7';\n",
        )
        .unwrap();
        let mut lab = SqliteLab::for_flags(false, true, true);
        let (_, sqlite) = lab.results(&repro).unwrap();
        assert!(matches!(sqlite, Ran::Error(_) | Ran::Rows(_)));
    }

    #[test]
    fn sqlite_runs_an_abs_that_turso_skips() {
        // The OR is true for '7', so Turso does not compute the abs() of
        // the smallest integer, which is an integer overflow.
        let repro = Repro::from_script(
            "CREATE TABLE t0(c0);\nINSERT INTO t0 VALUES (-7.0e+19);\n\
             SELECT 0 FROM t0 WHERE CASE WHEN ABS(CAST(c0 AS INTEGER)) THEN 0 END OR '7';\n",
        )
        .unwrap();
        let mut lab = SqliteLab::for_flags(false, true, true);
        let Some(failure) = Classifier::new(&mut lab).failure(&repro) else {
            // The engines agree: the difference that this test needs is gone.
            return;
        };
        assert_eq!(
            failure.divergence,
            Divergence::SkippedExpression(Box::new(Divergence::ReferenceError(
                "integer overflow".to_string()
            )))
        );
        // The signature does not have the statement.
        let other = Repro::from_script("SELECT abs(-9223372036854775807 - 1) OR 1;\n").unwrap();
        assert_eq!(
            crate::signature::Signature::of(&repro, &failure.divergence, "").id(),
            crate::signature::Signature::of(&other, &failure.divergence, "").id()
        );
    }

    #[test]
    fn shrinking_goes_down_to_the_part_that_differs_by_itself() {
        // The comparison and the WHERE only show that `X'' || X''` is a
        // BLOB in Turso and TEXT in SQLite.
        for script in [
            "SELECT length(quote(X'0102' || X'03')) + 1;\n",
            "CREATE TABLE t (a);\nINSERT INTO t VALUES (1);\nSELECT a FROM t WHERE 'a' > X'01' || X'02';\n",
            "SELECT 'a' BETWEEN 0 AND X'' || X'';\n",
        ] {
            let shrunk = sqlite_shrink(script);
            assert_eq!(shrunk.repro.script(), "SELECT X'' || X'';\n", "{script}");
            assert_eq!(
                shrunk.failure.divergence,
                Divergence::Rows(crate::divergence::RowsDifference::Values {
                    turso: crate::divergence::ValueClass::Blob,
                    reference: crate::divergence::ValueClass::Text,
                })
            );
        }
    }

    #[test]
    fn a_script_in_mvcc_mode_replays_when_turso_chooses_other_rowids() {
        // After the DELETE, Turso in MVCC mode gives the new row another
        // hidden rowid than SQLite. A run in MVCC mode does not compare the
        // hidden rowids, so the replay of its script must not compare them.
        let repro = Repro::from_script(
            "CREATE TABLE t (a);\nINSERT INTO t VALUES (1);\nDELETE FROM t;\n\
             INSERT INTO t VALUES (X'01');\nSELECT a || a FROM t;\n",
        )
        .unwrap();
        let mut lab = SqliteLab::for_flags(true, true, true);
        assert!(matches!(
            lab.failure(&repro).unwrap().divergence,
            Divergence::Rows(_)
        ));
    }

    #[test]
    fn a_foreign_key_is_not_enforced_without_the_pragma_of_the_script() {
        // sqlite3 and Turso both accept this row, because no statement turns
        // foreign keys on.
        let orphan = "CREATE TABLE p(a PRIMARY KEY);\nCREATE TABLE c(x REFERENCES p(a));\n\
                      INSERT INTO c VALUES (1);\n";
        let mut lab = SqliteLab::for_flags(false, true, true);
        assert!(lab.failure(&Repro::from_script(orphan).unwrap()).is_none());

        // SQLite compares the integer with the REAL of the parent key
        // exactly and refuses the UPDATE. Turso accepts it.
        let script = "PRAGMA foreign_keys=ON;\n\
                      CREATE TABLE r(b REAL UNIQUE, d INTEGER REFERENCES r(b));\n\
                      INSERT INTO r VALUES (9007199254740992.0, NULL);\n\
                      UPDATE r SET d = 9007199254740993;\n";
        if lab.failure(&Repro::from_script(script).unwrap()).is_none() {
            // The engines agree: the difference that this test needs is gone.
            return;
        }
        let shrunk = sqlite_shrink(script);
        assert_eq!(shrunk.repro.setup[0], "PRAGMA foreign_keys=ON");
        assert!(shrunk.repro.script().contains("9007199254740993"));
    }

    #[test]
    fn a_script_whose_engines_differ_before_the_last_statement_shows_no_failure() {
        // The first SELECT leaves nothing behind, but the setup must run
        // with the same outcome on both engines.
        let mut lab = SqliteLab::new(Checks::default(), false, false);
        let repro = Repro::from_script(
            "CREATE TABLE t0 (c0);\nSELECT turso_version();\nSELECT typeof(X'' || X'');\n",
        )
        .unwrap();
        assert!(lab.failure(&repro).is_none());
    }
}
