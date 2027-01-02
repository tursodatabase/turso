//! The failures of a run, one entry for each distinct failure.
//!
//! A run does not stop at its first failure. Each failure is shrunk
//! (`shrinker`) and gets a signature (`signature`). Failures with the same
//! signature are one [`Finding`]. The run writes each finding to
//! `findings/<id>.sql` and all of them to `findings.json`.
//!
//! A known failure is a finding that a person looked at: a file
//! `<id>.sql` in `testing/differential-oracle/known-failures/` with a
//! `-- status:` line that names the issue, or says why the difference is
//! accepted. A run fails only for a finding that is not known. So a feature
//! with one known bug can stay enabled in the generator, and a difference
//! that will stay is reported once and not on every run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::divergence::{Divergence, Failure};
use crate::shrinker::{Classifier, Lab, Repro, shrink};
use crate::signature::{self, Signature};

/// How far the shrinker came with a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Shrunk {
    /// No edit makes the script smaller. The id of the finding is that of
    /// every failure with the same cause.
    Complete,
    /// The time ran out. A smaller script can exist, and the id can differ
    /// from that of another failure with the same cause.
    Partial,
    /// The run had no time left to shrink the failure, or the failure did
    /// not show again on fresh engines, so there is no script. The id
    /// comes from the statement as the run generated it.
    No,
}

/// Where a run found a failure.
#[derive(Debug, Clone, Serialize)]
pub struct Origin {
    pub seed: u64,
    /// The index of the statement in the run.
    pub statement: usize,
    /// The statement as the run generated it.
    pub sql: String,
}

/// One distinct failure of a run.
#[derive(Debug, Clone)]
pub struct Finding {
    pub id: String,
    pub signature: Signature,
    /// The full text of the failure of `repro`.
    reason: String,
    pub repro: Repro,
    pub shrunk: Shrunk,
    /// The first failure of the run with this id.
    origin: Origin,
    /// How many failures of the run have this id.
    pub occurrences: usize,
}

impl Finding {
    /// The finding as a script with a comment header. This is also the
    /// format of a known failure file, which has a `-- status:` line more.
    pub fn file_text(&self) -> String {
        let mut out = format!("-- id: {}\n", self.id);
        out.push_str(&format!("-- difference: {}\n", self.signature.divergence));
        out.push_str(&format!("-- signature: {}\n", self.signature));
        if !self.signature.mode.is_empty() {
            out.push_str(&format!("-- mode: {}\n", self.signature.mode));
        }
        out.push_str(&format!(
            "-- shrunk: {}\n",
            match self.shrunk {
                Shrunk::Complete => "complete",
                Shrunk::Partial => "partial (the time ran out)",
                Shrunk::No => {
                    "no (the run had no time left for it, or the failure did not show again on \
                     fresh engines)"
                }
            }
        ));
        out.push_str(&format!(
            "-- found: seed {}, statement {}, {} time(s) in the run\n",
            self.origin.seed, self.origin.statement, self.occurrences
        ));
        for line in self.reason.lines() {
            out.push_str(&format!("--   {line}\n"));
        }
        out.push_str(&self.repro.script());
        out
    }
}

/// The findings of a run, and the time that the run may still spend on
/// shrinking.
#[derive(Debug, Default)]
pub struct Findings {
    findings: Vec<Finding>,
    /// The time to shrink one failure.
    time_per_failure: Duration,
    /// The time left to shrink all failures of the run. A run
    /// that meets a bug in every tenth statement must still end.
    time_left: Duration,
    /// Where to write the findings after each failure, and the known
    /// failures to mark in them (see [`Findings::saved_to`]).
    save: Option<(PathBuf, KnownFailures)>,
    /// The refusals that the run shrank completely: the kind of the
    /// failure, the error of the engine as it wrote it, and the position of
    /// the finding.
    shrunk_refusals: Vec<(Divergence, String, usize)>,
}

impl Findings {
    pub fn new(time_per_failure: Duration, time_for_run: Duration) -> Self {
        Self {
            findings: Vec::new(),
            time_per_failure,
            time_left: time_for_run,
            save: None,
            shrunk_refusals: Vec::new(),
        }
    }

    /// Write the findings into `dir` after each failure (see
    /// [`Findings::write`]). A run that the caller stops, for example at a
    /// time limit of CI, then leaves the findings that it has.
    pub(crate) fn saved_to(mut self, dir: PathBuf, known: KnownFailures) -> Self {
        self.save = Some((dir, known));
        self
    }

    pub fn iter(&self) -> impl Iterator<Item = &Finding> {
        self.findings.iter()
    }

    /// Whether a finding is not one of the known failures of
    /// [`Findings::saved_to`]. Without known failures, each finding is new.
    pub(crate) fn has_new(&self) -> bool {
        self.findings.iter().any(|finding| {
            self.save
                .as_ref()
                .is_none_or(|(_, known)| known.status(finding).is_none())
        })
    }

    pub fn len(&self) -> usize {
        self.findings.len()
    }

    pub fn is_empty(&self) -> bool {
        self.findings.is_empty()
    }

    /// Shrink a failure and put it with the findings. `starts` are scripts
    /// that can show the failure, in the order to try them; `mode` is the
    /// engine mode of the run (see [`Signature::mode`]). Returns the
    /// finding of the failure.
    pub fn record(
        &mut self,
        lab: &mut dyn Lab,
        starts: &[Repro],
        failure: &Failure,
        mode: &str,
        origin: Origin,
    ) -> &Finding {
        let position = self.record_at(lab, starts, failure, mode, origin);
        if let Some((dir, known)) = &self.save {
            if let Err(error) = self.write(dir, known) {
                tracing::warn!("Failed to write the findings: {error:#}");
            }
        }
        &self.findings[position]
    }

    /// [`Findings::record`], which returns the position of the finding.
    fn record_at(
        &mut self,
        lab: &mut dyn Lab,
        starts: &[Repro],
        failure: &Failure,
        mode: &str,
        origin: Origin,
    ) -> usize {
        // A statement that fires a trigger which one engine refuses shows
        // the same refusal for each later write to the table. The id of a
        // refusal needs the shrunk script, but the error of the engine with
        // the names of the run is the same each time. When the run shrank
        // a refusal with this error completely, one more of them needs no
        // shrinking.
        let refusal = failure.refusal.as_ref();
        let shrunk = refusal.and_then(|error| {
            self.shrunk_refusals
                .iter()
                .find(|(divergence, known, _)| *divergence == failure.divergence && known == error)
        });
        if let Some(&(_, _, position)) = shrunk {
            self.findings[position].occurrences += 1;
            return position;
        }
        let position = self.shrink_and_record(lab, starts, failure, mode, origin);
        if let (Some(error), Shrunk::Complete) = (refusal, self.findings[position].shrunk) {
            self.shrunk_refusals
                .push((failure.divergence.clone(), error.clone(), position));
        }
        position
    }

    /// Shrinks the failure and adds it to the finding with its id, or to a
    /// new finding. Returns the position of the finding.
    fn shrink_and_record(
        &mut self,
        lab: &mut dyn Lab,
        starts: &[Repro],
        failure: &Failure,
        mode: &str,
        origin: Origin,
    ) -> usize {
        let started = Instant::now();
        let budget = self.time_per_failure.min(self.time_left);
        // The proof for the start, which is a long script, takes at most a
        // quarter of the time. It runs also when the run has no time left
        // for shrinking, so that a failure of a class with a proof still
        // gets the id of its class. A run that shrinks nothing has no proofs.
        let proof_time = if self.time_per_failure.is_zero() {
            Duration::ZERO
        } else {
            (budget / 4).max(Duration::from_secs(5))
        };
        let checked = &mut Classifier::new(lab).within(proof_time);
        // The failure of a start can be in a class with a proof, such as
        // the error of a skipped expression. Then its signature has no
        // statement, and the failure can be one that the run has already,
        // which needs no shrinking.
        let start = starts.iter().find_map(|start| {
            let shown = checked.failure(start)?;
            (shown.divergence.without_proof() == failure.divergence).then_some((start, shown))
        });
        let skipped = start
            .as_ref()
            .filter(|(_, shown)| shown.divergence != failure.divergence);
        if let Some((start, shown)) = skipped {
            let id = Signature::of(start, &shown.divergence, mode).id();
            if let Some(position) = self.findings.iter().position(|finding| finding.id == id) {
                self.findings[position].occurrences += 1;
                return position;
            }
        }
        let skipped = skipped.map(|(_, shown)| shown.divergence.clone());
        let mut shrunk_script = if budget.is_zero() {
            None
        } else {
            // The shrinker runs the plain lab, which is much faster: a proof
            // runs many statements.
            let left = budget.saturating_sub(started.elapsed());
            shrink(checked.plain(), starts, &failure.divergence, left)
        };
        // The finding has the failure of the shrunk script as the check
        // sees it, so that `known_failure_state` gets the same id from the
        // script.
        if let Some(shrunk_script) = &mut shrunk_script {
            if let Some(shown) = checked.failure(&shrunk_script.repro) {
                shrunk_script.failure = shown;
            }
        }
        if let Some(skipped) = &skipped {
            if shrunk_script
                .as_ref()
                .is_some_and(|shrunk_script| shrunk_script.failure.divergence != *skipped)
            {
                // Shrinking removed what the proof needs, such as the
                // expression that fails in both engines. Shrink again and
                // keep only scripts with the proof.
                let left = (started + budget).saturating_duration_since(Instant::now());
                shrunk_script = shrink(checked, starts, skipped, left);
            }
        }
        let failure = &start
            .as_ref()
            .map_or_else(|| failure.clone(), |(_, shown)| shown.clone());
        self.time_left = self.time_left.saturating_sub(started.elapsed());

        let (repro, failure, shrunk) = match shrunk_script {
            Some(shrunk_script) => {
                tracing::info!(
                    "Shrank the failure in {} runs and {:.1} s",
                    shrunk_script.attempts,
                    started.elapsed().as_secs_f64()
                );
                let shrunk = if shrunk_script.complete {
                    Shrunk::Complete
                } else {
                    Shrunk::Partial
                };
                (shrunk_script.repro, shrunk_script.failure, shrunk)
            }
            None => (
                Repro {
                    setup: Vec::new(),
                    statement: origin.sql.clone(),
                },
                failure.clone(),
                Shrunk::No,
            ),
        };
        // Shrinking can end at a part of the statement that differs in
        // another way than the statement, so the signature has the
        // difference of the shrunk script.
        let reason = failure.reason;
        let signature = Signature::of(&repro, &failure.divergence, mode);
        let id = signature.id();
        match self.findings.iter().position(|finding| finding.id == id) {
            Some(position) => {
                let finding = &mut self.findings[position];
                finding.occurrences += 1;
                // The finding keeps the script that is shrunk the furthest:
                // only a complete shrink can be a known failure.
                if shrunk.is_further_than(finding.shrunk) {
                    finding.repro = repro;
                    finding.reason = reason;
                    finding.shrunk = shrunk;
                }
                position
            }
            None => {
                self.findings.push(Finding {
                    id,
                    signature,
                    reason,
                    repro,
                    shrunk,
                    origin,
                    occurrences: 1,
                });
                self.findings.len() - 1
            }
        }
    }

    /// The ids of the other findings whose expression the script of
    /// `finding` contains (see [`signature::contains`]).
    pub fn contained_in(&self, finding: &Finding) -> Vec<String> {
        if finding.shrunk != Shrunk::Complete {
            return Vec::new();
        }
        self.findings
            .iter()
            .filter(|other| other.id != finding.id && other.shrunk == Shrunk::Complete)
            .filter(|other| {
                signature::kernel(&other.repro)
                    .is_some_and(|kernel| signature::contains(&finding.repro, &kernel))
            })
            .map(|other| other.id.clone())
            .collect()
    }

    /// Write `findings/<id>.sql` for each finding and `findings.json` for
    /// all of them into `dir`. `known` marks the findings that are known
    /// failures. The scripts that are in `dir/findings` stay: `loop` runs
    /// many times, and its report names the findings of each run.
    pub fn write(&self, dir: &Path, known: &KnownFailures) -> Result<()> {
        let files = dir.join("findings");
        std::fs::create_dir_all(&files)?;
        let mut report = Vec::new();
        for finding in &self.findings {
            std::fs::write(
                files.join(format!("{}.sql", finding.id)),
                finding.file_text(),
            )?;
            report.push(FindingRecord {
                id: &finding.id,
                known: known.status(finding),
                contains: self.contained_in(finding),
                difference: finding.signature.divergence.to_string(),
                signature: finding.signature.to_string(),
                shrunk: finding.shrunk,
                occurrences: finding.occurrences,
                origin: &finding.origin,
                setup: &finding.repro.setup,
                statement: &finding.repro.statement,
                reason: &finding.reason,
            });
        }
        std::fs::write(
            dir.join("findings.json"),
            serde_json::to_string_pretty(&report)?,
        )?;
        Ok(())
    }
}

/// Delete the scripts that an earlier command wrote into `dir/findings`.
pub fn remove_scripts(dir: &Path) -> Result<()> {
    let files = dir.join("findings");
    if files.exists() {
        std::fs::remove_dir_all(&files)?;
    }
    Ok(())
}

impl Shrunk {
    /// Whether the shrinker came further than with `other`.
    fn is_further_than(self, other: Shrunk) -> bool {
        matches!(
            (self, other),
            (Shrunk::Complete, Shrunk::Partial | Shrunk::No) | (Shrunk::Partial, Shrunk::No)
        )
    }
}

/// One finding in `findings.json`.
#[derive(Serialize)]
struct FindingRecord<'a> {
    id: &'a str,
    /// The status of the known failure that the finding is, if it is one.
    known: Option<String>,
    /// The ids of the other findings of the run whose expression the script
    /// of this finding contains. The finding is then a result of them.
    contains: Vec<String>,
    difference: String,
    signature: String,
    shrunk: Shrunk,
    occurrences: usize,
    origin: &'a Origin,
    setup: &'a [String],
    statement: &'a str,
    reason: &'a str,
}

/// One file of the known failures directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnownFailure {
    pub id: String,
    /// The text of the `-- status:` line: the issue of the failure, or why
    /// the difference is accepted.
    pub status: String,
    /// The text of the `-- mode:` line, or empty.
    pub mode: String,
    repro: Repro,
}

impl KnownFailure {
    /// Read a known failure file. `name` is the file name without `.sql`,
    /// which must be the id.
    fn parse(name: &str, text: &str) -> Result<Self> {
        let header = |key: &str| header(text, key);
        let id = header("id:").context("the file has no `-- id:` line")?;
        if id != name {
            bail!("the file is named {name}.sql but its id is {id}");
        }
        let status = header("status:")
            .filter(|status| !status.is_empty())
            .context(
                "the file has no `-- status:` line; write the issue of the failure there, \
             or why the difference is accepted",
            )?;
        let repro = Repro::from_script(text).context("the file has no statement")?;
        let mode = mode(text)?.unwrap_or_default();
        Ok(Self {
            id,
            status,
            mode,
            repro,
        })
    }
}

/// The mode in the `-- mode:` line of a finding file, or `None` for a file
/// without the line. A mode that no run has is an error: its script would
/// run on the engines of the default mode.
pub fn mode(text: &str) -> Result<Option<String>> {
    let Some(mode) = header(text, "mode:") else {
        return Ok(None);
    };
    if !["", "mvcc", crate::pg::runner::MODE].contains(&mode.as_str()) {
        bail!(
            "the file has the mode `{mode}`. The modes are `mvcc` and `{}`, and a file \
             of the default mode has no `-- mode:` line",
            crate::pg::runner::MODE
        );
    }
    Ok(Some(mode))
}

/// The text after `key` in the header line `-- <key>` of a finding file,
/// such as `mvcc` for the key `mode:` and the line `-- mode: mvcc`.
fn header(text: &str, key: &str) -> Option<String> {
    text.lines()
        .filter_map(|line| line.strip_prefix("-- "))
        .find_map(|line| line.strip_prefix(key))
        .map(|value| value.trim().to_string())
}

/// The known failures, by id.
#[derive(Debug, Default)]
pub struct KnownFailures {
    by_id: BTreeMap<String, KnownFailure>,
}

impl KnownFailures {
    /// Read every `.sql` file of `dir`. A directory that does not exist has
    /// no known failures, and an empty path is no directory.
    pub fn load(dir: &Path) -> Result<Self> {
        let mut by_id = BTreeMap::new();
        if dir.as_os_str().is_empty() {
            return Ok(Self { by_id });
        }
        if !dir.exists() {
            // A fuzzer that runs away from its source tree has no list.
            tracing::warn!(
                "No known failures: {} does not exist. Each failure counts as new",
                dir.display()
            );
            return Ok(Self { by_id });
        }
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().is_none_or(|extension| extension != "sql") {
                continue;
            }
            let name = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .with_context(|| format!("{} has no UTF-8 name", path.display()))?;
            let known = KnownFailure::parse(name, &std::fs::read_to_string(&path)?)
                .with_context(|| format!("known failure {}", path.display()))?;
            by_id.insert(known.id.clone(), known);
        }
        Ok(Self { by_id })
    }

    pub fn iter(&self) -> impl Iterator<Item = &KnownFailure> {
        self.by_id.values()
    }

    /// The status of the known failure that `finding` is, if it is one: a
    /// known failure with the same id, or one whose expression the script of
    /// the finding contains (see [`signature::contains`]). A finding that is
    /// not shrunk to the end is never known: its script says nothing about
    /// its cause.
    ///
    /// A known failure of the default mode is also the known failure of a
    /// finding of MVCC mode: MVCC changes how Turso stores rows, so a
    /// failure that the default mode has too is not a failure of MVCC.
    pub fn status(&self, finding: &Finding) -> Option<String> {
        if finding.shrunk != Shrunk::Complete {
            return None;
        }
        let mode = &finding.signature.mode;
        let in_default_mode = (mode == "mvcc").then(|| finding.signature.id_in_default_mode());
        let same_id = [Some(&finding.id), in_default_mode.as_ref()]
            .into_iter()
            .flatten()
            .find_map(|id| self.by_id.get(id));
        if let Some(known) = same_id {
            return Some(known.status.clone());
        }
        self.by_id.values().find_map(|known| {
            let kernel = signature::kernel(&known.repro)?;
            let same_mode = known.mode == *mode || (known.mode.is_empty() && mode == "mvcc");
            (same_mode && signature::contains(&finding.repro, &kernel))
                .then(|| format!("contains {}: {}", known.id, known.status))
        })
    }
}

/// Check that a known failure still fails with its id. `Err` says why it
/// does not: its fix landed, or the failure changed.
pub fn known_failure_state(known: &KnownFailure, lab: &mut dyn Lab) -> Result<(), String> {
    let Some(failure) = Classifier::new(lab).failure(&known.repro) else {
        // Every engine runs `SELECT 1`, so a lab gives no result for it only
        // when the statements before it do not replay.
        let setup = Repro {
            setup: known.repro.setup.clone(),
            statement: "SELECT 1".to_string(),
        };
        let stale = if lab.results(&setup).is_some() {
            "its script does not fail any more. Delete the file, and close its issue if it has one"
        } else {
            "a statement before its last statement does not run alike on both engines any more, \
             so the script does not say whether its bug is fixed. Find that statement, and \
             write the script without it"
        };
        return Err(stale.to_string());
    };
    let id = Signature::of(&known.repro, &failure.divergence, &known.mode).id();
    if id != known.id {
        return Err(format!(
            "its script now fails in another way, with the id {id}: {}",
            failure.divergence
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shrinker::{Ran, RanRows};

    /// A lab where a script fails when SQLite can run it and its last
    /// statement has every one of the given texts.
    struct NeedsLab(&'static [&'static str]);

    impl Lab for NeedsLab {
        fn failure(&mut self, repro: &Repro) -> Option<Failure> {
            (self.0.iter().all(|text| repro.statement.contains(text))
                && crate::shrinker::tests::sqlite_rows(repro).is_some())
            .then(|| Failure::new(Divergence::ResultKind, "abs differs".to_string()))
        }

        fn runtime_errors(&mut self, _repro: &Repro) -> Option<(String, String)> {
            None
        }

        fn results(&mut self, _repro: &Repro) -> Option<(Ran, Ran)> {
            None
        }

        fn forget_engines(&mut self) {}

        fn replays_on_a_server(&self) -> bool {
            false
        }
    }

    /// Record a failure of `sql` that needs a call of `abs`.
    fn record(findings: &mut Findings, sql: &str, statement: usize) -> String {
        record_with(findings, NeedsLab(&["abs("]), sql, statement)
    }

    fn record_with(
        findings: &mut Findings,
        mut lab: NeedsLab,
        sql: &str,
        statement: usize,
    ) -> String {
        let failure = Failure::new(Divergence::ResultKind, "original".to_string());
        let start = Repro::from_script(&format!("CREATE TABLE t (a);\n{sql};\n")).unwrap();
        findings
            .record(
                &mut lab,
                &[start],
                &failure,
                "",
                Origin {
                    seed: 7,
                    statement,
                    sql: sql.to_string(),
                },
            )
            .id
            .clone()
    }

    fn finding_id(findings: &Findings, at: usize) -> String {
        findings.iter().nth(at).unwrap().id.clone()
    }

    /// A lab where Turso alone fails with "division by zero" for a
    /// statement that has `1 / 0`, and where `SELECT 1 / 0` fails in both
    /// engines. It counts the scripts that it runs.
    struct DivisionLab {
        runs: usize,
    }

    impl Lab for DivisionLab {
        fn failure(&mut self, repro: &Repro) -> Option<Failure> {
            self.runs += 1;
            (repro.statement.contains("1 / 0") && repro.statement != "SELECT 1 / 0").then(|| {
                Failure::new(
                    Divergence::TursoError("division by zero".to_string()),
                    "Turso fails".to_string(),
                )
            })
        }

        fn runtime_errors(&mut self, repro: &Repro) -> Option<(String, String)> {
            self.runs += 1;
            (repro.statement == "SELECT 1 / 0").then(|| {
                (
                    "division by zero".to_string(),
                    "division by zero".to_string(),
                )
            })
        }

        fn results(&mut self, repro: &Repro) -> Option<(Ran, Ran)> {
            self.runs += 1;
            let rows = Ran::Rows(RanRows::new([]));
            let turso = match self.failure(repro) {
                Some(_) => Ran::Error("division by zero".to_string()),
                None => rows.clone(),
            };
            Some((turso, rows))
        }

        fn forget_engines(&mut self) {}

        fn replays_on_a_server(&self) -> bool {
            false
        }
    }

    /// A lab where Turso refuses each statement that names the table
    /// `refused`. It counts the scripts that it runs.
    struct RefusalLab {
        runs: usize,
    }

    impl Lab for RefusalLab {
        fn failure(&mut self, repro: &Repro) -> Option<Failure> {
            self.runs += 1;
            repro.statement.contains("refused").then(|| {
                Failure::refusal(
                    Divergence::TursoRefusal("no such table: ?".to_string()),
                    "no such table: refused",
                    "Turso refuses",
                )
            })
        }

        fn runtime_errors(&mut self, _repro: &Repro) -> Option<(String, String)> {
            None
        }

        fn results(&mut self, _repro: &Repro) -> Option<(Ran, Ran)> {
            None
        }

        fn forget_engines(&mut self) {}

        fn replays_on_a_server(&self) -> bool {
            false
        }
    }

    #[test]
    fn a_refusal_that_the_run_has_shrunk_is_counted_without_a_run_of_the_lab() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let mut lab = RefusalLab { runs: 0 };
        let mut record = |lab: &mut RefusalLab, sql: &str, error: &str| {
            let failure = Failure::refusal(
                Divergence::TursoRefusal("no such table: ?".to_string()),
                error,
                "original",
            );
            let start =
                Repro::from_script(&format!("CREATE TABLE refused (a);\n{sql};\n")).unwrap();
            let origin = Origin {
                seed: 7,
                statement: 1,
                sql: sql.to_string(),
            };
            findings
                .record(lab, &[start], &failure, "", origin)
                .id
                .clone()
        };
        let insert = "INSERT INTO refused VALUES (1)";
        let update = "UPDATE refused SET a = 2 WHERE a = 1";
        let first = record(&mut lab, insert, "no such table: refused");
        let runs = lab.runs;
        assert!(runs > 0);
        let second = record(&mut lab, update, "no such table: refused");
        assert_eq!(first, second);
        assert_eq!(lab.runs, runs);

        // A refusal with another error can have another cause, so the run
        // shrinks it.
        let third = record(&mut lab, update, "no such table: other");
        assert_eq!(first, third);
        assert!(lab.runs > runs);

        let finding = findings.iter().next().unwrap();
        assert_eq!(finding.occurrences, 3);
        assert_eq!(finding.shrunk, Shrunk::Complete);
        assert_eq!(findings.len(), 1);
    }

    #[test]
    fn errors_of_a_skipped_expression_are_one_finding_whatever_the_statement() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let mut lab = DivisionLab { runs: 0 };
        let mut record = |lab: &mut DivisionLab, sql: &str| {
            let failure = Failure::new(
                Divergence::TursoError("division by zero".to_string()),
                "original".to_string(),
            );
            let start = Repro::from_script(&format!("{sql};\n")).unwrap();
            let origin = Origin {
                seed: 7,
                statement: 1,
                sql: sql.to_string(),
            };
            findings
                .record(lab, &[start], &failure, "", origin)
                .id
                .clone()
        };
        let first = record(&mut lab, "SELECT 5 WHERE CASE 0 WHEN 1 THEN 1 / 0 END");
        let runs = lab.runs;
        let second = record(&mut lab, "SELECT a FROM (SELECT 2 AS a) ORDER BY 1 / 0");
        assert_eq!(first, second);
        // The second failure needs no shrinking, only the proof: the start
        // shows what it is.
        assert!(lab.runs - runs <= 30, "{} runs", lab.runs - runs);

        let finding = findings.iter().next().unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(finding.occurrences, 2);
        assert_eq!(
            finding.signature.divergence.to_string(),
            "only Turso fails (division by zero), \
             from an expression that fails in both engines by itself \
             and that the result does not need"
        );
        // The script is shrunk, and it still has the expression.
        assert!(finding.repro.statement.contains("1 / 0"));
        assert!(
            finding.repro.statement.len() < 30,
            "{}",
            finding.repro.statement
        );
    }

    #[test]
    fn failures_with_one_cause_are_one_finding() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let first = record(&mut findings, "SELECT abs(a) + 1 FROM t WHERE a > 2", 3);
        let second = record(
            &mut findings,
            "SELECT lower('Y') || abs(-5) FROM t ORDER BY 1",
            9,
        );
        assert_eq!(first, second);
        assert_eq!(findings.len(), 1);
        let finding = findings.iter().next().unwrap();
        assert_eq!(finding.occurrences, 2);
        assert_eq!(finding.origin.statement, 3);
        assert_eq!(finding.shrunk, Shrunk::Complete);
        assert_eq!(finding.repro.script(), "SELECT abs(0);\n");
        assert_eq!(finding.reason, "abs differs");
    }

    #[test]
    fn a_failure_that_does_not_show_again_keeps_its_statement() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        record(&mut findings, "SELECT length(a) FROM t", 1);
        let finding = findings.iter().next().unwrap();
        assert_eq!(finding.shrunk, Shrunk::No);
        assert_eq!(finding.repro.statement, "SELECT length(a) FROM t");
        assert_eq!(finding.reason, "original");
        // Without shrinking, the finding is never a known failure.
        let known = KnownFailures {
            by_id: BTreeMap::from([(
                finding.id.clone(),
                KnownFailure {
                    id: finding.id.clone(),
                    status: "accepted".to_string(),
                    mode: String::new(),
                    repro: finding.repro.clone(),
                },
            )]),
        };
        assert_eq!(known.status(finding), None);
    }

    #[test]
    fn a_run_without_time_shrinks_nothing() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::ZERO);
        record(&mut findings, "SELECT abs(a) + 1 FROM t", 1);
        assert_eq!(findings.iter().next().unwrap().shrunk, Shrunk::No);
    }

    #[test]
    fn a_known_failure_of_the_default_mode_is_known_in_mvcc_mode() {
        let record = |mode: &str| {
            let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
            let sql = "SELECT abs(a) FROM t";
            let start = Repro::from_script(&format!("CREATE TABLE t (a);\n{sql};\n")).unwrap();
            findings.record(
                &mut NeedsLab(&["abs("]),
                &[start],
                &Failure::new(Divergence::ResultKind, "original".to_string()),
                mode,
                Origin {
                    seed: 7,
                    statement: 1,
                    sql: sql.to_string(),
                },
            );
            findings
        };
        let known_of = |findings: &Findings| {
            let finding = findings.iter().next().unwrap();
            let text = finding.file_text().replacen('\n', "\n-- status: #1\n", 1);
            let known = KnownFailure::parse(&finding.id, &text).unwrap();
            KnownFailures {
                by_id: BTreeMap::from([(finding.id.clone(), known)]),
            }
        };
        let (default, mvcc) = (record(""), record("mvcc"));
        let (default_finding, mvcc_finding) =
            (default.iter().next().unwrap(), mvcc.iter().next().unwrap());
        assert_ne!(default_finding.id, mvcc_finding.id);

        let known = known_of(&default);
        assert_eq!(known.status(mvcc_finding).as_deref(), Some("#1"));
        // A failure that only MVCC mode has says nothing about the default mode.
        let known = known_of(&mvcc);
        assert_eq!(known.status(mvcc_finding).as_deref(), Some("#1"));
        assert_eq!(known.status(default_finding), None);
    }

    #[test]
    fn a_run_has_a_new_finding_until_each_finding_is_a_known_failure() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let id = record(&mut findings, "SELECT abs(a) FROM t", 1);
        assert!(findings.has_new());

        let known_of = |files: Vec<(String, KnownFailure)>| {
            Some((
                PathBuf::new(),
                KnownFailures {
                    by_id: BTreeMap::from_iter(files),
                },
            ))
        };
        findings.save = known_of(Vec::new());
        assert!(findings.has_new());

        let text = findings.iter().next().unwrap().file_text();
        let text = text.replacen('\n', "\n-- status: #1\n", 1);
        let known = KnownFailure::parse(&id, &text).unwrap();
        findings.save = known_of(vec![(id.clone(), known)]);
        assert!(!findings.has_new());

        // The first failure of an id can run out of time. A later failure
        // of the id with a complete shrink makes the finding known.
        findings.findings[0].shrunk = Shrunk::Partial;
        assert!(findings.has_new());
        // Without a directory, the record writes no file.
        let save = findings.save.take();
        assert_eq!(record(&mut findings, "SELECT abs(a) FROM t", 2), id);
        findings.save = save;
        assert_eq!(findings.findings[0].shrunk, Shrunk::Complete);
        assert_eq!(findings.findings[0].occurrences, 2);
        assert!(!findings.has_new());
    }

    #[test]
    fn a_finding_file_with_a_status_line_is_a_known_failure() {
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let id = record(&mut findings, "SELECT abs(a) FROM t", 1);
        let finding = findings.iter().next().unwrap();
        let text = finding.file_text();
        assert!(
            KnownFailure::parse(&id, &text)
                .unwrap_err()
                .to_string()
                .contains("status"),
        );
        let text = text.replacen('\n', "\n-- status: accepted: SQLite rounds here\n", 1);
        let known = KnownFailure::parse(&id, &text).unwrap();
        assert_eq!(known.status, "accepted: SQLite rounds here");
        assert_eq!(known.repro, finding.repro);
        assert!(KnownFailure::parse("dfz-other", &text).is_err());
        let wrong_mode = text.replacen('\n', "\n-- mode: postgresql\n", 1);
        assert!(
            KnownFailure::parse(&id, &wrong_mode)
                .unwrap_err()
                .to_string()
                .contains("the mode `postgresql`"),
        );

        let known = KnownFailures {
            by_id: BTreeMap::from([(id, known)]),
        };
        assert_eq!(
            known.status(finding).as_deref(),
            Some("accepted: SQLite rounds here")
        );

        // A finding whose script needs the expression of a known failure is
        // known too.
        let derived = record_with(
            &mut findings,
            NeedsLab(&["abs(", ">"]),
            "SELECT abs(a) > 1 FROM t",
            2,
        );
        assert_ne!(derived, finding_id(&findings, 0));
        let derived = findings.iter().nth(1).unwrap();
        assert_eq!(derived.repro.script(), "SELECT abs(0) > 0;\n");
        assert_eq!(
            known.status(derived),
            Some(format!(
                "contains {}: accepted: SQLite rounds here",
                finding_id(&findings, 0)
            ))
        );
        assert_eq!(findings.contained_in(derived), [finding_id(&findings, 0)]);
    }

    #[test]
    fn a_known_failure_whose_setup_does_not_replay_is_not_reported_as_fixed() {
        let state = |script: &str| {
            let text = format!("-- id: dfz-0000000000\n-- status: #1\n{script}");
            let known = KnownFailure::parse("dfz-0000000000", &text).unwrap();
            let mut lab = crate::sqlite_lab::SqliteLab::for_flags(false, true, true);
            known_failure_state(&known, &mut lab).unwrap_err()
        };
        // Both engines agree on the last statement.
        assert!(state("CREATE TABLE t0 (c0);\nSELECT 1;\n").contains("Delete the file"));
        // Only Turso has `turso_version`, so the setup does not replay.
        let stale = state("CREATE TABLE t0 (c0);\nSELECT turso_version();\nSELECT 1;\n");
        assert!(stale.contains("does not run alike"), "{stale}");
    }

    #[test]
    fn findings_are_written_as_files_and_as_json() {
        let dir = tempfile::tempdir().unwrap();
        let mut findings = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let id = record(&mut findings, "SELECT abs(a) FROM t", 4);
        findings
            .write(dir.path(), &KnownFailures::default())
            .unwrap();
        let file = std::fs::read_to_string(dir.path().join(format!("findings/{id}.sql"))).unwrap();
        assert!(file.starts_with(&format!("-- id: {id}\n")), "{file}");
        assert!(file.ends_with("SELECT abs(0);\n"), "{file}");
        let json: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(dir.path().join("findings.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(json[0]["id"], id.as_str());
        assert_eq!(json[0]["statement"], "SELECT abs(0)");
        assert_eq!(json[0]["shrunk"], "complete");
        assert_eq!(json[0]["known"], serde_json::Value::Null);
        assert_eq!(json[0]["origin"]["statement"], 4);

        // The next run of a `loop` keeps the script of this run.
        let mut next = Findings::new(Duration::from_secs(30), Duration::from_secs(60));
        let next_id = record_with(
            &mut next,
            NeedsLab(&["length("]),
            "SELECT length(a) FROM t",
            1,
        );
        assert_ne!(next_id, id);
        next.write(dir.path(), &KnownFailures::default()).unwrap();
        for id in [&id, &next_id] {
            assert!(dir.path().join(format!("findings/{id}.sql")).exists());
        }
        remove_scripts(dir.path()).unwrap();
        assert!(!dir.path().join("findings").exists());
    }
}
