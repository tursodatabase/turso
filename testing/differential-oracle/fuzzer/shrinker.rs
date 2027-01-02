//! The shrinker: it makes a failing script smaller and keeps the failure.
//! The result is the shrunk script.
//!
//! A failure of the fuzzer is a long statement after a long history. The
//! shrinker makes both small, so that a person can read the failure, and so
//! that two failures with one cause become the same script (see
//! `signature`).
//!
//! The method is that of delta debugging and C-Reduce: try an edit that makes
//! the script smaller, run the script, and keep the edit when the script
//! still fails. The edits repeat until none of them is kept.
//!
//! - The setup statements are shrunk with the ddmin algorithm.
//! - Each statement is shrunk on its syntax tree
//!   (`engine_pair::candidates`) and on its tokens (`token_edits`).
//! - A column of a table goes together with its values in the INSERTs.
//! - The names become `t0`, `c0`, `i0`, in the order of their definition.
//!
//! "Still fails" means: on fresh engines, the setup runs with the same
//! outcome on both engines, the engines have the same state before the last
//! statement, and the last statement gives the same [`Divergence`] as the
//! original failure. An edit that changes the kind of the failure is not
//! kept, so the shrinker cannot move from one bug to another.
//!
//! Each kept edit makes the [`Weight`] of the script smaller, so the
//! shrinking ends.

use std::collections::{BTreeMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::{Duration, Instant};

use crate::divergence::{Divergence, Failure, RowsDifference};
use crate::generate::GeneratedStatement;
use crate::token_edits::{self, Edit};
use crate::tokens::{Nesting, Token, TokenKind, render, tokenize};

/// A script that shows a failure: the statements of `setup` build the
/// state, and `statement` fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repro {
    pub setup: Vec<String>,
    pub statement: String,
}

impl Repro {
    /// Read a script with one statement per line. Lines that are empty or
    /// start with `--` are skipped. The last statement is the one that
    /// fails. Returns `None` for a script without a statement.
    pub fn from_script(script: &str) -> Option<Self> {
        let mut statements: Vec<String> = script
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with("--"))
            .map(|line| line.trim_end_matches(';').trim_end().to_string())
            .filter(|line| !line.is_empty())
            .collect();
        let statement = statements.pop()?;
        Some(Self {
            setup: statements,
            statement,
        })
    }

    /// The script, one statement per line.
    pub(crate) fn script(&self) -> String {
        self.setup
            .iter()
            .chain(std::iter::once(&self.statement))
            .map(|statement| format!("{statement};\n"))
            .collect()
    }
}

/// A place that runs a script on fresh engines.
pub trait Lab {
    /// Run `repro` and return the failure of its last statement. Returns
    /// `None` when the last statement does not fail, and when the setup
    /// does not replay: a setup statement fails on one engine only, or the
    /// engines differ before the last statement.
    fn failure(&mut self, repro: &Repro) -> Option<Failure>;

    /// Whether the failure of `repro` is `target`. The shrinker asks this
    /// for each script that it tries, and most of them do not show the
    /// failure. A lab that can tell so without a full run of the script
    /// answers here without one.
    fn shows(&mut self, repro: &Repro, target: &Divergence) -> bool {
        self.failure(repro)
            .is_some_and(|failure| failure.divergence == *target)
    }

    /// The classes of the errors (Turso, reference) of the last statement
    /// of `repro`, when both engines fail while the statement runs: the
    /// statement is valid, and a value makes it fail. Returns `None` in
    /// every other case, also when the setup does not replay.
    fn runtime_errors(&mut self, repro: &Repro) -> Option<(String, String)>;

    /// What the engines (Turso, reference) did with the last statement of
    /// `repro`, when the statement only reads. Returns `None` for a
    /// statement that writes, and when the setup does not replay.
    fn results(&mut self, repro: &Repro) -> Option<(Ran, Ran)>;

    /// Drop the engines that the lab keeps to run the next script faster.
    /// The next script then runs on engines that no other script used.
    fn forget_engines(&mut self);

    /// Whether a script with a new setup costs much more than a statement
    /// on the engines that the lab keeps, because the lab replays the setup
    /// on a server. The shrinker then edits the statement first.
    fn replays_on_a_server(&self) -> bool;
}

/// What one engine did with a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ran {
    Rows(RanRows),
    /// The statement ran, and its kind gives no rows.
    Done,
    /// The class of the error.
    Error(String),
}

/// The rows of a result as texts, in sorted order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RanRows {
    /// Each row with the type of each value.
    exact: Vec<String>,
    /// Each row with one text for an integer and the real that is equal to
    /// it, such as 0 and 0.0.
    equal_numbers: Vec<String>,
}

impl RanRows {
    /// `rows` holds the two texts of each row.
    pub(crate) fn new(rows: impl IntoIterator<Item = (String, String)>) -> Self {
        let (mut exact, mut equal_numbers): (Vec<String>, Vec<String>) = rows.into_iter().unzip();
        exact.sort();
        equal_numbers.sort();
        Self {
            exact,
            equal_numbers,
        }
    }
}

/// A [`Lab`] that puts a failure in one of two classes when it can prove
/// that the engines agree on every value, and differ only where SQL does
/// not say what the result is. Without the proof the failure stays as the
/// inner lab gave it.
///
/// [`Divergence::SkippedExpression`]: the last statement fails on one
/// engine only, or with two different errors. Example: PostgreSQL gives no
/// error for `SELECT * FROM t WHERE CASE 0 WHEN 1 THEN 1 / 0 END` and Turso
/// gives "division by zero". The proof has two parts:
///
/// 1. An expression of the statement fails in both engines by itself with
///    the error of the statement: `SELECT 1 / 0`.
/// 2. With a value in place of the expression, the engines agree, and the
///    engine that did not fail gives the result that it gave before. This
///    holds for each value that the statement accepts, and for two values
///    at least. So the result does not need the expression.
///
/// [`RowsDifference::ChosenDuplicate`]: the rows differ only in an integer
/// where the other engine has the real that is equal to it. Example: a
/// table holds 0 and 0.0, and `SELECT DISTINCT a FROM t` gives 0 in one
/// engine and 0.0 in the other. The proof: each row of Turso is a row that
/// the reference gives for the statement when the statement keeps equal
/// rows (`SELECT a FROM t`).
pub(crate) struct Classifier<'a> {
    lab: &'a mut dyn Lab,
    /// The statements that showed the error of an expression in both
    /// engines. They are tried first: the next script of a shrink mostly
    /// has the same expression.
    witnesses: Vec<String>,
    /// The time for the search of one failure for an expression that
    /// fails in both engines. Without such an expression in that time, the
    /// failure stays as the inner lab gave it.
    limit: Duration,
}

/// The largest number of statements that [`Classifier`] runs to find an
/// expression that fails in both engines.
const MAX_SKIP_CHECK_RUNS: usize = 400;

/// The largest number of expressions for which [`Classifier`] looks at the
/// statement with a value in place of the expression.
const MAX_SKIP_WITNESSES: usize = 3;

/// The values that take the place of an expression. A statement of
/// PostgreSQL accepts only those of the type of the expression.
const PLACEHOLDER_VALUES: [&str; 6] = ["NULL", "0", "1", "''", "TRUE", "FALSE"];

/// The largest number of literals of the statement that take the place of
/// an expression after [`PLACEHOLDER_VALUES`]. A statement compares its
/// expressions with its literals, as in `(1 / 0) = 7`, so a literal is a
/// value for which the result can change.
const MAX_STATEMENT_LITERALS: usize = 8;

/// The engine whose error a check looks at.
#[derive(Clone, Copy)]
enum Side {
    Turso,
    Reference,
}

impl<'a> Classifier<'a> {
    pub(crate) fn new(lab: &'a mut dyn Lab) -> Self {
        Self {
            lab,
            witnesses: Vec::new(),
            limit: Duration::from_secs(15),
        }
    }

    /// The classifier with another time limit for one failure.
    pub(crate) fn within(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    /// The lab without the classes.
    pub(crate) fn plain(&mut self) -> &mut dyn Lab {
        self.lab
    }

    /// The class of `plain`, which is the divergence that the inner lab
    /// gives for `repro`: the class when there is a proof for it, and
    /// `plain` itself without one.
    fn class_of(&mut self, repro: &Repro, plain: &Divergence) -> Divergence {
        if *plain == Divergence::Rows(RowsDifference::EqualNumbers) {
            return if self.chose_another_duplicate(repro) {
                Divergence::Rows(RowsDifference::ChosenDuplicate)
            } else {
                plain.clone()
            };
        }
        let Some((turso, reference)) = plain.one_sided_errors() else {
            return plain.clone();
        };
        // The error of each engine must be the error of an expression that
        // the result does not need.
        let proven = turso.is_none_or(|error| self.skipped(repro, Side::Turso, error))
            && reference.is_none_or(|error| self.skipped(repro, Side::Reference, error));
        if proven {
            Divergence::SkippedExpression(Box::new(plain.clone()))
        } else {
            plain.clone()
        }
    }

    /// Whether `error`, which the engine `side` gives for the last
    /// statement of `repro`, comes from an expression that fails in both
    /// engines by itself and that the result does not need.
    fn skipped(&mut self, repro: &Repro, side: Side, error: &str) -> bool {
        let Some(original) = self.lab.results(repro) else {
            return false;
        };
        let deadline = Instant::now() + self.limit;
        let mut shown = 0;
        for (statement, expression) in self.candidates(repro) {
            if Instant::now() >= deadline {
                break;
            }
            let candidate = Repro {
                setup: repro.setup.clone(),
                statement: statement.clone(),
            };
            let Some((turso_error, reference_error)) = self.lab.runtime_errors(&candidate) else {
                continue;
            };
            // An error code alone (PostgreSQL mode) starts the class.
            let fails_with_the_error = match side {
                Side::Turso => turso_error.starts_with(error),
                Side::Reference => reference_error.starts_with(error),
            };
            if !fails_with_the_error {
                continue;
            }
            if !self.witnesses.contains(&statement) {
                self.witnesses.insert(0, statement);
                self.witnesses.truncate(4);
            }
            if self.result_does_not_need(repro, &expression, side, &original) {
                return true;
            }
            shown += 1;
            if shown == MAX_SKIP_WITNESSES {
                break;
            }
        }
        false
    }

    /// `SELECT <expression>` for each expression of the last statement,
    /// also with each table of the setup in a FROM clause, so that the
    /// expression can read the columns of the table. Each comes with its
    /// expression.
    fn candidates(&self, repro: &Repro) -> Vec<(String, Vec<Token>)> {
        let tables = setup_tables(&repro.setup);
        let expressions = token_edits::expressions(&tokenize(&repro.statement));
        let mut candidates = Vec::new();
        for expression in expressions {
            let select = format!("SELECT {}", render(&expression));
            // A subquery reads its own tables.
            if !expression.iter().any(|token| token.is_keyword("SELECT")) {
                for table in &tables {
                    candidates.push((
                        format!("{select} FROM {}", render(table)),
                        expression.clone(),
                    ));
                }
            }
            candidates.push((select, expression));
        }
        // A statement that showed the error before comes first. It counts
        // only when it is an expression of this statement too. The sort
        // keeps the shortest expressions first.
        candidates.sort_by_key(|(statement, expression)| {
            (!self.witnesses.contains(statement), expression.len())
        });
        candidates.truncate(MAX_SKIP_CHECK_RUNS);
        candidates
    }

    /// Whether the last statement of `repro` gives the same result when a
    /// value takes the place of `expression`: the engines agree then, and
    /// the engine that is not `side` gives its result of `original`.
    fn result_does_not_need(
        &mut self,
        repro: &Repro,
        expression: &[Token],
        side: Side,
        original: &(Ran, Ran),
    ) -> bool {
        let tokens = tokenize(&repro.statement);
        let other = |results: &(Ran, Ran)| match side {
            Side::Turso => results.1.clone(),
            Side::Reference => results.0.clone(),
        };
        let mut values: Vec<&str> = PLACEHOLDER_VALUES.to_vec();
        for token in &tokens {
            let is_literal = matches!(
                token.kind,
                TokenKind::Text | TokenKind::Blob | TokenKind::Number
            );
            if is_literal
                && !values.contains(&token.text.as_str())
                && values.len() < PLACEHOLDER_VALUES.len() + MAX_STATEMENT_LITERALS
            {
                values.push(&token.text);
            }
        }
        let mut accepted = 0;
        for value in values {
            let replaced = Repro {
                setup: repro.setup.clone(),
                statement: render(&token_edits::with_value(&tokens, expression, value)),
            };
            let Some(results) = self.lab.results(&replaced) else {
                return false;
            };
            if other(&results) != other(original) {
                // When both engines fail, the statement does not accept
                // the value: it has another type than the expression.
                if matches!(results, (Ran::Error(_), Ran::Error(_))) {
                    continue;
                }
                // The value changes the result, so the result needs it.
                return false;
            }
            if self.lab.failure(&replaced).is_some() {
                // The engines differ without the expression too.
                return false;
            }
            accepted += 1;
        }
        accepted >= 2
    }

    /// Whether each row that Turso gives for the last statement of `repro`
    /// is a row of the reference before the statement drops equal rows,
    /// and the results of the engines are equal when an integer is equal
    /// to the same real.
    fn chose_another_duplicate(&mut self, repro: &Repro) -> bool {
        let Some(keeping) = token_edits::with_duplicates(&tokenize(&repro.statement)) else {
            return false;
        };
        let keeping = Repro {
            setup: repro.setup.clone(),
            statement: render(&keeping),
        };
        let Some((Ran::Rows(turso), Ran::Rows(reference))) = self.lab.results(repro) else {
            return false;
        };
        let Some((_, Ran::Rows(all))) = self.lab.results(&keeping) else {
            return false;
        };
        turso.equal_numbers == reference.equal_numbers
            && turso.exact.iter().all(|row| all.exact.contains(row))
    }
}

impl Lab for Classifier<'_> {
    fn failure(&mut self, repro: &Repro) -> Option<Failure> {
        let failure = self.lab.failure(repro)?;
        let divergence = self.class_of(repro, &failure.divergence);
        Some(Failure {
            divergence,
            ..failure
        })
    }

    fn shows(&mut self, repro: &Repro, target: &Divergence) -> bool {
        // A class is a class of one divergence of the inner lab, so a
        // script with another divergence needs no search for a proof.
        let plain = target.without_proof();
        self.lab.shows(repro, &plain) && self.class_of(repro, &plain) == *target
    }

    fn runtime_errors(&mut self, repro: &Repro) -> Option<(String, String)> {
        self.lab.runtime_errors(repro)
    }

    fn results(&mut self, repro: &Repro) -> Option<(Ran, Ran)> {
        self.lab.results(repro)
    }

    fn forget_engines(&mut self) {
        self.lab.forget_engines();
    }

    fn replays_on_a_server(&self) -> bool {
        self.lab.replays_on_a_server()
    }
}

/// The result of a shrink.
#[derive(Debug, Clone)]
pub(crate) struct ShrunkScript {
    pub(crate) repro: Repro,
    /// The failure of `repro`.
    pub(crate) failure: Failure,
    /// How many scripts the shrinker ran.
    pub(crate) attempts: usize,
    /// Whether the shrink ended because no edit was kept. When it is
    /// false, the time ran out, and a smaller script can exist.
    pub(crate) complete: bool,
}

/// Shrink the first of `starts` that shows the divergence `target`. Returns
/// `None` when none of them shows it. The shrink stops after `budget`.
pub(crate) fn shrink(
    lab: &mut dyn Lab,
    starts: &[Repro],
    target: &Divergence,
    budget: Duration,
) -> Option<ShrunkScript> {
    let mut judge = Judge {
        lab,
        target: target.clone(),
        deadline: Instant::now() + budget,
        attempts: 0,
        seen: HashSet::new(),
    };
    let mut script = starts.iter().find_map(|start| {
        let script = Script::new(start);
        judge.reproduces(&script).then_some(script)
    })?;

    // A lab keeps its engines for the next script with the same setup
    // when the statement left them as they were. When the setup replays
    // on a server, the edits of a query are much cheaper than the edits of
    // the setup, so they come first: a shrink that runs out of time has a
    // short statement at least. In other labs, and for a statement that
    // writes, the setup comes first: with few rows a slow statement runs
    // fast.
    let statement_first = judge.lab.replays_on_a_server()
        && GeneratedStatement::replayed(&script.repro().statement).is_read_only();
    loop {
        let before = script.weight();
        if statement_first {
            shrink_line(&mut script, None, &mut judge);
        }
        shrink_setup(&mut script, &mut judge);
        shrink_line(&mut script, None, &mut judge);
        undo_table_renames(&mut script, &mut judge);
        drop_columns(&mut script, &mut judge);
        // The edits of a setup statement cost one run of the whole script
        // each, so they come after the setup is short.
        for index in (0..script.setup.len()).rev() {
            shrink_line(&mut script, Some(index), &mut judge);
        }
        rename(&mut script, &mut judge);
        if judge.out_of_time() {
            break;
        }
        // When no edit is kept any more, look for a part of the statement
        // that differs by itself, and shrink again from there.
        if script.weight() == before && !descend(&mut script, &mut judge) {
            break;
        }
    }

    let complete = !judge.out_of_time();
    let target = &judge.target.clone();
    let repro = script.repro();
    // The shrunk script ran on engines that an earlier script may have
    // used, so run it once more on engines that no script used.
    judge.lab.forget_engines();
    let failure = judge
        .lab
        .failure(&repro)
        .filter(|failure| failure.divergence == *target)?;
    Some(ShrunkScript {
        repro,
        failure,
        attempts: judge.attempts,
        complete,
    })
}

/// What the shrinker makes smaller, most important first: the number of
/// tokens, the number of words (a literal is simpler than a name), the
/// number of names that are not in the form `t0`, the distance of the
/// literals from the smallest literals, and the number of characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
struct Weight {
    tokens: usize,
    words: usize,
    raw_names: usize,
    literal_rank: usize,
    chars: usize,
}

impl Weight {
    fn of(sql: &str) -> Self {
        let tokens = tokenize(sql);
        let is_word =
            |token: &&Token| matches!(token.kind, TokenKind::Word | TokenKind::QuotedName);
        Self {
            tokens: tokens.len(),
            words: tokens.iter().filter(is_word).count(),
            raw_names: tokens
                .iter()
                .filter(is_word)
                .filter(|token| !token.name().is_some_and(|name| is_canonical_name(&name)))
                .count(),
            literal_rank: tokens.iter().map(token_edits::literal_rank).sum(),
            chars: sql.len(),
        }
    }

    fn plus(self, other: Self) -> Self {
        Self {
            tokens: self.tokens + other.tokens,
            words: self.words + other.words,
            raw_names: self.raw_names + other.raw_names,
            literal_rank: self.literal_rank + other.literal_rank,
            chars: self.chars + other.chars,
        }
    }
}

/// Whether `name` is a name that [`rename`] gives: `t0`, `c12`, `tr3`.
fn is_canonical_name(name: &str) -> bool {
    let digits = name.trim_start_matches(|c: char| c.is_ascii_lowercase());
    let prefix = &name[..name.len() - digits.len()];
    matches!(prefix, "t" | "c" | "i" | "tr" | "v")
        && !digits.is_empty()
        && digits.chars().all(|c| c.is_ascii_digit())
}

/// One statement of a script with its weight.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Line {
    sql: String,
    weight: Weight,
}

impl Line {
    fn new(sql: String) -> Self {
        let weight = Weight::of(&sql);
        Self { sql, weight }
    }
}

/// The script that the shrinker works on.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Script {
    setup: Vec<Line>,
    statement: Line,
}

impl Script {
    fn new(repro: &Repro) -> Self {
        Self {
            setup: repro.setup.iter().cloned().map(Line::new).collect(),
            statement: Line::new(repro.statement.clone()),
        }
    }

    fn repro(&self) -> Repro {
        Repro {
            setup: self.setup.iter().map(|line| line.sql.clone()).collect(),
            statement: self.statement.sql.clone(),
        }
    }

    fn weight(&self) -> Weight {
        self.setup
            .iter()
            .fold(self.statement.weight, |sum, line| sum.plus(line.weight))
    }

    /// The statement at `index` of the setup, or the last statement for
    /// `None`.
    fn line(&self, index: Option<usize>) -> &Line {
        match index {
            Some(index) => &self.setup[index],
            None => &self.statement,
        }
    }

    /// The script with `sql` in place of one statement.
    fn with_line(&self, index: Option<usize>, sql: String) -> Self {
        let mut script = self.clone();
        match index {
            Some(index) => script.setup[index] = Line::new(sql),
            None => script.statement = Line::new(sql),
        }
        script
    }
}

/// Decides whether an edited script still shows the failure.
struct Judge<'a> {
    lab: &'a mut dyn Lab,
    target: Divergence,
    deadline: Instant,
    attempts: usize,
    /// The hashes of the scripts that ran, so that no script runs twice.
    seen: HashSet<u64>,
}

impl Judge<'_> {
    fn out_of_time(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Whether `script` shows the target divergence.
    fn reproduces(&mut self, script: &Script) -> bool {
        let repro = script.repro();
        let mut hasher = DefaultHasher::new();
        repro.setup.hash(&mut hasher);
        repro.statement.hash(&mut hasher);
        if !self.seen.insert(hasher.finish()) {
            return false;
        }
        self.attempts += 1;
        self.lab.shows(&repro, &self.target)
    }

    /// Put `candidate` in place of `script` when it is smaller and still
    /// shows the failure. Returns whether it did.
    fn keep_if_smaller(&mut self, script: &mut Script, candidate: Script) -> bool {
        if self.out_of_time() || candidate.weight() >= script.weight() {
            return false;
        }
        if !self.reproduces(&candidate) {
            return false;
        }
        *script = candidate;
        true
    }
}

/// Put a part of an expression of the last statement in place of the
/// expression, when the engines also return different rows for the part.
/// The kind of the difference can change: `quote(x)` differs as text where
/// `x` differs as a blob. The part becomes the failure to shrink. Returns
/// whether it found such a part.
///
/// This is the one place where the shrinker accepts another kind of
/// difference. It is safe for these reasons: the statement is shrunk, so
/// the failure needs every part that is left; the edit only removes what is
/// around a part; and when the engines differ on the part itself, the cause
/// is in the part and not around it.
fn descend(script: &mut Script, judge: &mut Judge<'_>) -> bool {
    if !matches!(judge.target, Divergence::Rows(_))
        || !GeneratedStatement::replayed(&script.statement.sql).is_read_only()
    {
        return false;
    }
    let tokens = tokenize(&script.statement.sql);
    let mut statements: Vec<String> = token_edits::subexpressions(&tokens)
        .iter()
        .map(|edit| render(&edit.apply(&tokens)))
        .collect();
    // An expression with a column runs on each row of a table of the setup:
    // `group_concat(a ORDER BY length(b))` differs because `length(b)`
    // differs.
    let setup: Vec<String> = script.setup.iter().map(|line| line.sql.clone()).collect();
    for expression in token_edits::expressions(&tokens) {
        for table in setup_tables(&setup) {
            statements.push(format!(
                "SELECT {} FROM {}",
                render(&expression),
                render(&table)
            ));
        }
    }
    for statement in statements {
        if judge.out_of_time() {
            return false;
        }
        let candidate = script.with_line(None, statement);
        if candidate.weight() >= script.weight() {
            continue;
        }
        judge.attempts += 1;
        let divergence = judge
            .lab
            .failure(&candidate.repro())
            .map(|failure| failure.divergence);
        if let Some(divergence @ Divergence::Rows(_)) = divergence {
            *script = candidate;
            judge.target = divergence;
            // What ran with the old target can be kept with the new one.
            judge.seen.clear();
            return true;
        }
    }
    false
}

/// The tables that the setup creates, each as the tokens of its name with
/// its schema: `auth.t0`.
fn setup_tables(setup: &[String]) -> Vec<Vec<Token>> {
    setup
        .iter()
        .filter_map(|line| {
            let tokens = tokenize(line);
            let table = tokens.iter().position(|token| token.is_keyword("TABLE"))?;
            let open = tokens.iter().position(|token| token.is_punct("("))?;
            let is_create = tokens
                .first()
                .is_some_and(|token| token.is_keyword("CREATE"));
            // The name is the last tokens before the bracket:
            // `CREATE TABLE IF NOT EXISTS auth.t0 (`.
            let name_start = (table + 1..open)
                .rev()
                .take_while(|&i| !tokens[i].is_keyword("EXISTS"))
                .last()?;
            is_create.then(|| tokens[name_start..open].to_vec())
        })
        .collect()
}

/// Delete setup statements with the ddmin algorithm: delete chunks of the
/// setup, first halves, then smaller chunks down to single statements.
fn shrink_setup(script: &mut Script, judge: &mut Judge<'_>) {
    if script.setup.is_empty() || judge.out_of_time() {
        return;
    }
    // Many failures need no state at all.
    let mut empty = script.clone();
    empty.setup.clear();
    if judge.keep_if_smaller(script, empty) {
        return;
    }
    let mut chunks = 2usize;
    while !script.setup.is_empty() && !judge.out_of_time() {
        let len = script.setup.len();
        let chunk = len.div_ceil(chunks);
        let mut deleted = false;
        let mut start = 0;
        while start < script.setup.len() && !judge.out_of_time() {
            let end = (start + chunk).min(script.setup.len());
            let mut candidate = script.clone();
            candidate.setup.drain(start..end);
            if judge.keep_if_smaller(script, candidate) {
                deleted = true;
                // The next chunk now starts at `start`.
            } else {
                start = end;
            }
        }
        if deleted {
            chunks = chunks.saturating_sub(1).max(2);
        } else if chunk <= 1 {
            break;
        } else {
            chunks = (chunks * 2).min(len);
        }
    }
}

/// Shrink one statement: first on its syntax tree, then on its tokens.
fn shrink_line(script: &mut Script, index: Option<usize>, judge: &mut Judge<'_>) {
    // The syntax tree edits remove whole clauses and subqueries in one
    // step. They apply to the statements that the SQLite parser reads.
    loop {
        // To make a candidate costs time too, so no candidate is made
        // after the time is up.
        if judge.out_of_time() {
            return;
        }
        let candidates = crate::engine_pair::candidates(&script.line(index).sql);
        let kept = candidates.into_iter().any(|candidate| {
            if judge.out_of_time() {
                return false;
            }
            let candidate = script.with_line(index, candidate);
            judge.keep_if_smaller(script, candidate)
        });
        if !kept {
            break;
        }
    }
    loop {
        let before = script.weight();
        // The values of the rows of the setup, to put in place of a column
        // of the last statement. A shrunk setup has few of them.
        let values = match index {
            None => setup_literals(script),
            Some(_) => Vec::new(),
        };
        for structural in [true, false] {
            let edits = |tokens: &[Token]| -> Vec<Edit> {
                if structural {
                    token_edits::structural_edits(tokens, &values)
                } else {
                    token_edits::literal_shrinks(tokens)
                }
            };
            // After a kept edit the list of edits is made again from the
            // new statement, and the pass goes on at the same position: the
            // edits before it were tried on almost the same statement.
            let mut position = 0;
            loop {
                if judge.out_of_time() {
                    return;
                }
                let tokens = tokenize(&script.line(index).sql);
                let candidates = edits(&tokens);
                let mut kept = None;
                for (at, edit) in candidates.iter().enumerate().skip(position) {
                    if judge.out_of_time() {
                        return;
                    }
                    let candidate = script.with_line(index, render(&edit.apply(&tokens)));
                    if judge.keep_if_smaller(script, candidate) {
                        kept = Some(at);
                        break;
                    }
                }
                match kept {
                    Some(at) => position = at,
                    None => break,
                }
            }
        }
        if script.weight() == before || judge.out_of_time() {
            break;
        }
    }
}

/// The largest number of setup literals that the shrinker tries in place of
/// a name. Each one costs a run for each name of the statement.
const MAX_SETUP_LITERALS: usize = 8;

/// The distinct literals of the INSERT statements of the setup, when there
/// are at most [`MAX_SETUP_LITERALS`] of them.
fn setup_literals(script: &Script) -> Vec<Token> {
    let mut literals: Vec<Token> = Vec::new();
    for line in &script.setup {
        let tokens = tokenize(&line.sql);
        if !tokens
            .first()
            .is_some_and(|token| token.is_keyword("INSERT"))
        {
            continue;
        }
        for token in tokens {
            let is_literal = matches!(
                token.kind,
                TokenKind::Text | TokenKind::Blob | TokenKind::Number
            );
            if is_literal && token_edits::literal_rank(&token) > 0 && !literals.contains(&token) {
                literals.push(token);
            }
        }
        if literals.len() > MAX_SETUP_LITERALS {
            return Vec::new();
        }
    }
    literals
}

/// The parts of a CREATE TABLE statement that the shrinker edits.
struct TableDefinition {
    /// The name of the table, without a schema name, in lower case.
    name: String,
    /// The token ranges of the column definitions, without the commas.
    columns: Vec<(usize, usize)>,
    /// For each column, whether an INSERT gives it a value: a generated
    /// column has none.
    stored: Vec<bool>,
}

/// Keywords that start a table constraint in the list of a CREATE TABLE.
const TABLE_CONSTRAINTS: &[&str] = &["PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "CONSTRAINT"];

/// Read `tokens` as a CREATE TABLE statement with a column list.
fn table_definition(tokens: &[Token], nesting: &Nesting) -> Option<TableDefinition> {
    if !tokens.first()?.is_keyword("CREATE") {
        return None;
    }
    let open = tokens.iter().position(|token| token.is_punct("("))?;
    let close = nesting.close_of(open)?;
    let head = &tokens[..open];
    if !head.iter().any(|token| token.is_keyword("TABLE"))
        || head.iter().any(|token| token.is_keyword("AS"))
    {
        return None;
    }
    let name = head.last()?.name()?.to_ascii_lowercase();
    let mut columns = Vec::new();
    let mut stored = Vec::new();
    for (from, to) in list_items(tokens, nesting, open, close) {
        let first = &tokens[from];
        if TABLE_CONSTRAINTS
            .iter()
            .any(|keyword| first.is_keyword(keyword))
        {
            continue;
        }
        let generated = (from..to).any(|at| {
            tokens[at].is_keyword("GENERATED")
                || (tokens[at].is_keyword("AS")
                    && tokens.get(at + 1).is_some_and(|t| t.is_punct("(")))
        });
        columns.push((from, to));
        stored.push(!generated);
    }
    Some(TableDefinition {
        name,
        columns,
        stored,
    })
}

/// The token ranges of the items of the bracket group `open..=close`.
fn list_items(
    tokens: &[Token],
    nesting: &Nesting,
    open: usize,
    close: usize,
) -> Vec<(usize, usize)> {
    items_between(tokens, nesting, open + 1, close, nesting.depth(open) + 1)
}

/// The token ranges of the items of `from..to`, which commas at the depth
/// `depth` separate.
fn items_between(
    tokens: &[Token],
    nesting: &Nesting,
    from: usize,
    to: usize,
    depth: usize,
) -> Vec<(usize, usize)> {
    let mut items = Vec::new();
    let mut start = from;
    for (at, token) in tokens.iter().enumerate().take(to).skip(from) {
        if nesting.depth(at) == depth && token.is_punct(",") {
            if at > start {
                items.push((start, at));
            }
            start = at + 1;
        }
    }
    if to > start {
        items.push((start, to));
    }
    items
}

/// The token range of the item `item` of `items` with the comma that
/// separates it from its neighbour. Returns `None` for the only item of a
/// list and for an item that the list does not have.
fn item_with_comma(items: &[(usize, usize)], item: usize) -> Option<(usize, usize)> {
    if items.len() <= 1 {
        return None;
    }
    let &(from, to) = items.get(item)?;
    Some(match items.get(item + 1) {
        Some(&(next, _)) => (from, next),
        None => (items[item - 1].1, to),
    })
}

/// `tokens` without the item `item` of `items`, and without the comma that
/// separates it from its neighbour.
fn without_item(tokens: &[Token], items: &[(usize, usize)], item: usize) -> Vec<Token> {
    let (from, to) = item_with_comma(items, item).unwrap_or(items[item]);
    let mut out = tokens[..from].to_vec();
    out.extend_from_slice(&tokens[to..]);
    out
}

/// `tokens` without the value that each INSERT into the table `table`
/// gives to the column `column`. The INSERT can be the statement or a
/// statement in the body of a trigger. Its values are the rows of a VALUES
/// or the result columns of one SELECT. `stored_position` is the position
/// of the column among the columns that an INSERT without a column list
/// gives values to. Returns `None` when no INSERT of `tokens` gives the
/// column a value.
fn insert_without_column(
    tokens: &[Token],
    table: &str,
    column: &str,
    stored_position: Option<usize>,
) -> Option<Vec<Token>> {
    let nesting = Nesting::of(tokens);
    let mut deletions: Vec<(usize, usize)> = (0..tokens.len())
        .filter(|&at| tokens[at].is_keyword("INTO"))
        .filter_map(|into| {
            insert_value_ranges(tokens, &nesting, into, table, column, stored_position)
        })
        .flatten()
        .collect();
    if deletions.is_empty() {
        return None;
    }
    // Delete from the end, so that the earlier indexes stay valid.
    deletions.sort_unstable();
    let mut out = tokens.to_vec();
    for (from, to) in deletions.into_iter().rev() {
        out.drain(from..to);
    }
    Some(out)
}

/// The token ranges that hold the value and the name of the column
/// `column` in the INSERT whose INTO is the token `into`. Returns `None`
/// when the INSERT is not into the table `table`, when it does not give the
/// column a value, and when its values are not rows of a VALUES or the
/// result columns of one SELECT.
fn insert_value_ranges(
    tokens: &[Token],
    nesting: &Nesting,
    into: usize,
    table: &str,
    column: &str,
    stored_position: Option<usize>,
) -> Option<Vec<(usize, usize)>> {
    // The name of the table can follow the name of its database.
    let qualified = tokens
        .get(into + 2)
        .is_some_and(|token| token.is_punct("."));
    let name_at = into + if qualified { 3 } else { 1 };
    if tokens.get(name_at)?.name()? != table {
        return None;
    }
    let column_list = match tokens.get(name_at + 1) {
        Some(token) if token.is_punct("(") => Some((name_at + 1, nesting.close_of(name_at + 1)?)),
        _ => None,
    };
    let mut ranges = Vec::new();
    let position = match column_list {
        Some((open, close)) => {
            let items = list_items(tokens, nesting, open, close);
            let position = items.iter().position(|&(from, to)| {
                to == from + 1
                    && tokens[from]
                        .name()
                        .is_some_and(|name| name.eq_ignore_ascii_case(column))
            })?;
            ranges.push(item_with_comma(&items, position)?);
            position
        }
        None => stored_position?,
    };

    let source = column_list.map_or(name_at + 1, |(_, close)| close + 1);
    let depth = nesting.depth(source);
    if tokens.get(source)?.is_keyword("VALUES") {
        let mut at = source + 1;
        while at < tokens.len() && nesting.depth(at) == depth {
            if tokens[at].is_punct("(") {
                let close = nesting.close_of(at)?;
                let items = list_items(tokens, nesting, at, close);
                ranges.push(item_with_comma(&items, position)?);
                at = close + 1;
            } else if tokens[at].is_punct(",") {
                at += 1;
            } else {
                // What follows the rows (ON CONFLICT, RETURNING) stays.
                break;
            }
        }
    } else if tokens[source].is_keyword("SELECT") {
        // The statement ends at the semicolon of a trigger body, at the
        // bracket that holds it, or with the tokens.
        let end = (source..tokens.len())
            .find(|&at| nesting.depth(at) < depth || tokens[at].is_punct(";"))
            .unwrap_or(tokens.len());
        let at_depth = |at: &usize| nesting.depth(*at) == depth;
        let is_one_of = |at: usize, keywords: &[&str]| {
            keywords
                .iter()
                .any(|keyword| tokens[at].is_keyword(keyword))
        };
        // Each part of a compound SELECT has its own result columns.
        if (source..end)
            .filter(at_depth)
            .any(|at| is_one_of(at, &["UNION", "EXCEPT", "INTERSECT"]))
        {
            return None;
        }
        let first = source + 1 + usize::from(is_one_of(source + 1, &["DISTINCT", "ALL"]));
        const AFTER_RESULT_COLUMNS: &[&str] = &[
            "FROM",
            "WHERE",
            "GROUP",
            "HAVING",
            "WINDOW",
            "ORDER",
            "LIMIT",
            "ON",
            "RETURNING",
        ];
        let last = (first..end)
            .filter(at_depth)
            .find(|&at| is_one_of(at, AFTER_RESULT_COLUMNS))
            .unwrap_or(end);
        let items = items_between(tokens, nesting, first, last, depth);
        ranges.push(item_with_comma(&items, position)?);
    } else {
        return None;
    }
    // An INSERT without rows gives no value.
    (ranges.len() > usize::from(column_list.is_some())).then_some(ranges)
}

/// Delete each `ALTER TABLE .. RENAME TO` statement of the setup, and give
/// the table its name from before in the statements after it. The edits of
/// a table then find its INSERT statements by the name of the CREATE TABLE.
fn undo_table_renames(script: &mut Script, judge: &mut Judge<'_>) {
    for at in (0..script.setup.len()).rev() {
        if judge.out_of_time() {
            break;
        }
        let Some((old, new)) = table_rename(&tokenize(&script.setup[at].sql)) else {
            continue;
        };
        let mut before = script.clone();
        let after = Script {
            setup: before.setup.split_off(at + 1),
            statement: before.statement,
        };
        before.setup.pop();
        let after = renamed(&after, &BTreeMap::from([(new, old)]));
        before.setup.extend(after.setup);
        let candidate = Script {
            setup: before.setup,
            statement: after.statement,
        };
        judge.keep_if_smaller(script, candidate);
    }
}

/// Read `tokens` as `ALTER TABLE old RENAME TO new`, and return the two
/// names.
fn table_rename(tokens: &[Token]) -> Option<(String, String)> {
    let [alter, table, .., old, rename, to, new] = tokens else {
        return None;
    };
    let is_rename = alter.is_keyword("ALTER")
        && table.is_keyword("TABLE")
        && rename.is_keyword("RENAME")
        && to.is_keyword("TO");
    is_rename.then_some((old.name()?, new.name()?))
}

/// Delete each column of each table of the setup together with its values
/// in the INSERT statements of the script.
fn drop_columns(script: &mut Script, judge: &mut Judge<'_>) {
    let mut table_at = 0;
    while table_at < script.setup.len() && !judge.out_of_time() {
        // The columns from the last to the first, so that a kept deletion
        // does not move the columns still to try.
        let mut column = usize::MAX;
        loop {
            let tokens = tokenize(&script.setup[table_at].sql);
            let nesting = Nesting::of(&tokens);
            let Some(table) = table_definition(&tokens, &nesting) else {
                break;
            };
            column = column.min(table.columns.len());
            if column == 0 || table.columns.len() <= 1 || judge.out_of_time() {
                break;
            }
            column -= 1;
            let (from, _) = table.columns[column];
            let Some(column_name) = tokens[from].name() else {
                continue;
            };
            let stored_position =
                table.stored[column].then(|| table.stored[..column].iter().filter(|&&s| s).count());
            let mut candidate = script.clone();
            candidate.setup[table_at] =
                Line::new(render(&without_item(&tokens, &table.columns, column)));
            // The last statement can be an INSERT into the table too.
            let Script { setup, statement } = &mut candidate;
            for line in setup.iter_mut().chain([statement]) {
                let insert = tokenize(&line.sql);
                if let Some(edited) =
                    insert_without_column(&insert, &table.name, &column_name, stored_position)
                {
                    *line = Line::new(render(&edited));
                }
            }
            judge.keep_if_smaller(script, candidate);
        }
        table_at += 1;
    }
    drop_added_columns(script, judge);
}

/// Delete each `ALTER TABLE .. ADD` statement of the setup together with the
/// values of its column in the INSERT statements after it.
fn drop_added_columns(script: &mut Script, judge: &mut Judge<'_>) {
    for at in (0..script.setup.len()).rev() {
        if judge.out_of_time() {
            break;
        }
        let Some(added) = added_column(&tokenize(&script.setup[at].sql)) else {
            continue;
        };
        // The column comes after the stored columns of the CREATE TABLE and
        // of the ADD statements before this one.
        let stored_before: usize = script.setup[..at]
            .iter()
            .map(|line| {
                let tokens = tokenize(&line.sql);
                let created = table_definition(&tokens, &Nesting::of(&tokens))
                    .filter(|table| table.name == added.table)
                    .map_or(0, |table| table.stored.iter().filter(|&&s| s).count());
                let earlier = added_column(&tokens)
                    .is_some_and(|earlier| earlier.table == added.table && earlier.stored);
                created + usize::from(earlier)
            })
            .sum();
        let mut candidate = script.clone();
        candidate.setup.remove(at);
        let Script { setup, statement } = &mut candidate;
        for line in setup[at..].iter_mut().chain([statement]) {
            let insert = tokenize(&line.sql);
            if let Some(edited) = insert_without_column(
                &insert,
                &added.table,
                &added.column,
                added.stored.then_some(stored_before),
            ) {
                *line = Line::new(render(&edited));
            }
        }
        judge.keep_if_smaller(script, candidate);
    }
}

/// The column of an `ALTER TABLE .. ADD` statement.
struct AddedColumn {
    /// The table, in lower case.
    table: String,
    column: String,
    /// Whether an INSERT gives the column a value: a generated column has
    /// none.
    stored: bool,
}

/// Read `tokens` as an `ALTER TABLE .. ADD [COLUMN]` statement.
fn added_column(tokens: &[Token]) -> Option<AddedColumn> {
    if !(tokens.first()?.is_keyword("ALTER") && tokens.get(1)?.is_keyword("TABLE")) {
        return None;
    }
    let add = tokens.iter().position(|token| token.is_keyword("ADD"))?;
    let table = tokens[add - 1].name()?.to_ascii_lowercase();
    let column_at = add + 1 + usize::from(tokens.get(add + 1)?.is_keyword("COLUMN"));
    let generated = (column_at..tokens.len()).any(|at| {
        tokens[at].is_keyword("GENERATED")
            || (tokens[at].is_keyword("AS") && tokens.get(at + 1).is_some_and(|t| t.is_punct("(")))
    });
    Some(AddedColumn {
        table,
        // A column with a name that is no identifier, such as `''`, has
        // its values only in an INSERT without a column list.
        column: tokens.get(column_at)?.name().unwrap_or_default(),
        stored: !generated,
    })
}

/// Give the tables, columns, indexes, triggers and views of the setup the
/// names `t0`, `c0`, `i0`, `tr0` and `v0`, in the order of their
/// definition. Two failures with one cause then have the same script, with
/// no trace of the names that the generator chose.
fn rename(script: &mut Script, judge: &mut Judge<'_>) {
    let names = canonical_names(script);
    if names.is_empty() || judge.out_of_time() {
        return;
    }
    let all = renamed(script, &names);
    if judge.keep_if_smaller(script, all) {
        return;
    }
    // One of the names cannot change, for example because a text value
    // must be equal to it. Change the others one by one.
    for (old, new) in &names {
        let one = BTreeMap::from([(old.clone(), new.clone())]);
        if judge.out_of_time() {
            return;
        }
        // The new name must not be in use by a name that stays.
        if names.keys().any(|other| other == new) {
            continue;
        }
        let candidate = renamed(script, &one);
        judge.keep_if_smaller(script, candidate);
    }
}

/// The new name of each name that the setup defines, by the old name in
/// lower case. A name that already has its new name is left out.
fn canonical_names(script: &Script) -> BTreeMap<String, String> {
    let setup: Vec<String> = script.setup.iter().map(|line| line.sql.clone()).collect();
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    let mut names = BTreeMap::new();
    for (name, prefix) in definitions(&setup) {
        let count = counts.entry(prefix).or_default();
        names.insert(name, format!("{prefix}{count}"));
        *count += 1;
    }
    names.retain(|old, new| old != new);
    names
}

/// The names that the setup statements define, in lower case, each with
/// the letters of its kind: `t` for a table, `c` for a column, `i` for an
/// index, `tr` for a trigger and `v` for a view.
pub(crate) fn defined_names(setup: &[String]) -> BTreeMap<String, &'static str> {
    definitions(setup).into_iter().collect()
}

/// The names of [`defined_names`] in the order of their definition, each
/// once.
fn definitions(setup: &[String]) -> Vec<(String, &'static str)> {
    let mut names: Vec<(String, &'static str)> = Vec::new();
    let mut define = |name: Option<String>, prefix: &'static str| {
        let Some(name) = name else { return };
        let name = name.to_ascii_lowercase();
        if !names.iter().any(|(defined, _)| *defined == name) {
            names.push((name, prefix));
        }
    };
    for line in setup {
        let tokens = tokenize(line);
        let nesting = Nesting::of(&tokens);
        let starts_with = |keyword: &str| {
            tokens
                .first()
                .is_some_and(|token| token.is_keyword(keyword))
        };
        if starts_with("ALTER") {
            // `ADD [COLUMN] <column>`, `RENAME TO <table>` and
            // `RENAME [COLUMN] <old> TO <column>`.
            let keyword_at = |keyword: &str| tokens.iter().position(|t| t.is_keyword(keyword));
            if let Some(add) = keyword_at("ADD") {
                let at = match tokens.get(add + 1) {
                    Some(token) if token.is_keyword("COLUMN") => add + 2,
                    _ => add + 1,
                };
                let is_constraint = tokens.get(at).is_some_and(|token| {
                    TABLE_CONSTRAINTS
                        .iter()
                        .any(|keyword| token.is_keyword(keyword))
                });
                if !is_constraint {
                    define(tokens.get(at).and_then(Token::name), "c");
                }
            } else if let Some(to) = keyword_at("TO") {
                let prefix = if tokens[to - 1].is_keyword("RENAME") {
                    "t"
                } else {
                    "c"
                };
                define(tokens.get(to + 1).and_then(Token::name), prefix);
            }
            continue;
        }
        if !starts_with("CREATE") {
            continue;
        }
        let kind = tokens.iter().take(5).find_map(|token| {
            [
                ("TABLE", "t"),
                ("INDEX", "i"),
                ("TRIGGER", "tr"),
                ("VIEW", "v"),
            ]
            .into_iter()
            .find(|(keyword, _)| token.is_keyword(keyword))
        });
        let Some((keyword, prefix)) = kind else {
            continue;
        };
        let after_keyword = tokens
            .iter()
            .position(|token| token.is_keyword(keyword))
            .expect("the keyword was found above")
            + 1;
        // The name is the last token before the column list, the ON of an
        // index, the AS of a view, or the event of a trigger.
        let name_end = (after_keyword..tokens.len())
            .find(|&at| {
                let token = &tokens[at];
                token.is_punct("(")
                    || [
                        "ON", "AS", "BEFORE", "AFTER", "INSTEAD", "INSERT", "UPDATE", "DELETE",
                        "USING",
                    ]
                    .iter()
                    .any(|keyword| token.is_keyword(keyword))
            })
            .unwrap_or(tokens.len());
        if name_end > after_keyword {
            define(tokens[name_end - 1].name(), prefix);
        }
        if let Some(table) = table_definition(&tokens, &nesting) {
            for (from, _) in table.columns {
                define(tokens[from].name(), "c");
            }
        }
    }
    names
}

/// `script` with each name of `names` replaced in every statement.
fn renamed(script: &Script, names: &BTreeMap<String, String>) -> Script {
    let rename_line = |line: &Line| {
        let mut tokens = tokenize(&line.sql);
        let mut changed = false;
        for token in &mut tokens {
            if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedName) {
                continue;
            }
            let new = token
                .name()
                .and_then(|name| names.get(&name.to_ascii_lowercase()));
            if let Some(new) = new {
                *token = Token::word(new);
                changed = true;
            }
        }
        if changed {
            Line::new(render(&tokens))
        } else {
            line.clone()
        }
    };
    Script {
        setup: script.setup.iter().map(rename_line).collect(),
        statement: rename_line(&script.statement),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A lab without engines: the script fails when `fails` says so.
    struct RuleLab<F: Fn(&Repro) -> Option<Divergence>> {
        fails: F,
    }

    impl<F: Fn(&Repro) -> Option<Divergence>> Lab for RuleLab<F> {
        fn failure(&mut self, repro: &Repro) -> Option<Failure> {
            (self.fails)(repro).map(|divergence| Failure::new(divergence, "rule".to_string()))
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

    fn shrink_with(script: &str, fails: impl Fn(&Repro) -> Option<Divergence>) -> ShrunkScript {
        let start = Repro::from_script(script).unwrap();
        let target = fails(&start).expect("the start must fail");
        shrink(
            &mut RuleLab { fails },
            &[start],
            &target,
            Duration::from_secs(60),
        )
        .expect("the start reproduces")
    }

    #[test]
    fn a_script_is_read_one_statement_per_line() {
        let repro = Repro::from_script(
            "-- state\nCREATE TABLE t (a);\n\nINSERT INTO t VALUES (1);\n-- FAILING\nSELECT a FROM t;\n",
        )
        .unwrap();
        assert_eq!(
            repro.setup,
            ["CREATE TABLE t (a)", "INSERT INTO t VALUES (1)"]
        );
        assert_eq!(repro.statement, "SELECT a FROM t");
        assert_eq!(
            repro.script(),
            "CREATE TABLE t (a);\nINSERT INTO t VALUES (1);\nSELECT a FROM t;\n"
        );
        assert!(Repro::from_script("-- nothing\n").is_none());
    }

    #[test]
    fn setup_statements_that_the_failure_does_not_need_are_deleted() {
        let mut script = String::new();
        for i in 0..40 {
            script.push_str(&format!("CREATE TABLE junk{i} (x);\n"));
        }
        script.push_str("CREATE TABLE t0 (c0);\n");
        for i in 0..40 {
            script.push_str(&format!("INSERT INTO junk{i} VALUES ({i});\n"));
        }
        script.push_str("INSERT INTO t0 VALUES (0);\nSELECT c0 FROM t0;\n");
        let shrunk = shrink_with(&script, |repro| {
            let has = |sql: &str| repro.setup.iter().any(|line| line == sql);
            (has("CREATE TABLE t0 (c0)") && has("INSERT INTO t0 VALUES (0)"))
                .then_some(Divergence::ResultKind)
        });
        assert!(shrunk.complete);
        assert_eq!(
            shrunk.repro.setup,
            ["CREATE TABLE t0 (c0)", "INSERT INTO t0 VALUES (0)"]
        );
    }

    #[test]
    fn an_edit_that_changes_the_kind_of_failure_is_not_kept() {
        // Every script fails, but only a script with `abs` fails in the
        // same way as the start.
        let shrunk = shrink_with("SELECT abs(c0) + length('text') FROM t0;\n", |repro| {
            Some(if repro.statement.contains("abs") {
                Divergence::ResultKind
            } else {
                Divergence::TransactionState
            })
        });
        assert!(shrunk.repro.statement.contains("abs"), "{shrunk:?}");
        assert!(!shrunk.repro.statement.contains("length"), "{shrunk:?}");
        assert_eq!(shrunk.failure.divergence, Divergence::ResultKind);
    }

    #[test]
    fn shrinking_ends_when_every_edit_is_kept() {
        let shrunk = shrink_with(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\n\
             INSERT INTO users VALUES (1, 'a'), (2, 'b');\n\
             SELECT max(id, 3), name || 'x' FROM users WHERE id > 0 ORDER BY 1;\n",
            |_| Some(Divergence::ResultKind),
        );
        assert!(shrunk.complete);
        assert!(shrunk.repro.setup.is_empty());
        assert!(
            shrunk.repro.statement.len() <= "SELECT 0".len(),
            "{shrunk:?}"
        );
    }

    #[test]
    fn the_time_budget_stops_a_shrink() {
        let start = Repro::from_script("SELECT 1 + 2 + 3 + 4;\n").unwrap();
        let shrunk = shrink(
            &mut RuleLab {
                fails: |_: &Repro| Some(Divergence::ResultKind),
            },
            std::slice::from_ref(&start),
            &Divergence::ResultKind,
            Duration::ZERO,
        )
        .unwrap();
        assert!(!shrunk.complete);
        assert_eq!(shrunk.repro, start);
    }

    /// The rows of the last statement of `repro` on SQLite, each value as
    /// SQL text, when every statement of the script runs.
    pub(crate) fn sqlite_rows(repro: &Repro) -> Option<Vec<String>> {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for sql in &repro.setup {
            conn.execute_batch(sql).ok()?;
        }
        let quoted = format!("WITH q(x) AS ({}) SELECT quote(x) FROM q", repro.statement);
        let mut statement = conn.prepare(&quoted).ok()?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .ok()?
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        Some(rows)
    }

    #[test]
    fn a_column_goes_together_with_its_values() {
        // The script fails when its last statement gives these three
        // blobs. Only the column `c` is needed for them.
        let shrunk = shrink_with(
            "CREATE TABLE t (a INT, b TEXT, g AS (a + 1), c BLOB);\n\
             INSERT INTO t VALUES (1, 'x', X'01'), (2, 'y', X'02');\n\
             INSERT INTO t (c, a) VALUES (X'03', 3);\n\
             SELECT c FROM t;\n",
            |repro| {
                let mut rows = sqlite_rows(repro)?;
                rows.sort();
                (rows == ["X'01'", "X'02'", "X'03'"]).then_some(Divergence::ResultKind)
            },
        );
        assert!(shrunk.complete);
        assert_eq!(
            shrunk.repro.script(),
            "CREATE TABLE t0(c0);\n\
             INSERT INTO t0 VALUES (X'01'), (X'02');\n\
             INSERT INTO t0 VALUES (X'03');\n\
             SELECT c0 FROM t0;\n"
        );
    }

    #[test]
    fn a_failing_insert_loses_the_values_of_the_columns_that_it_does_not_need() {
        // The script fails when its INSERT stores an empty blob. The table
        // has three columns in one script and five in the other.
        let shrunk = |script: &str| {
            let shrunk = shrink_with(script, |repro| {
                // The table has the name `t`, or `u` after a rename.
                let rows = ["t", "u"].into_iter().find_map(|table| {
                    let query = format!("SELECT b FROM {table} WHERE typeof(b) = 'blob';\n");
                    sqlite_rows(&Repro::from_script(&(repro.script() + &query))?)
                })?;
                (rows == ["X''"]).then_some(Divergence::ResultKind)
            });
            assert!(shrunk.complete);
            shrunk.repro.script()
        };
        let three = shrunk(
            "CREATE TABLE t (a, b, c);\n\
             INSERT INTO t VALUES (NULL, X'', 0);\n",
        );
        let five = shrunk(
            "CREATE TABLE t (a, e, b, c, d);\n\
             INSERT INTO t VALUES (NULL, 1, X'', 0, 2);\n",
        );
        // A column that ALTER TABLE adds goes with its statement.
        let added = shrunk(
            "CREATE TABLE t (a, b);\n\
             ALTER TABLE t ADD '';\n\
             ALTER TABLE t ADD d;\n\
             INSERT INTO t VALUES (NULL, X'', 0, 1);\n",
        );
        // A WITH clause that the INSERT does not use goes first.
        let with = shrunk(
            "CREATE TABLE t (a, b, c);\n\
             WITH x AS (SELECT 1), y (z) AS (SELECT 2) INSERT INTO t VALUES (NULL, X'', 0);\n",
        );
        // An INSERT into a renamed table goes back to the first name.
        let renamed = shrunk(
            "CREATE TABLE t (a, b, c);\n\
             ALTER TABLE t RENAME TO u;\n\
             INSERT INTO u VALUES (NULL, X'', 0);\n",
        );
        // The values can be the result columns of a SELECT.
        let select = shrunk(
            "CREATE TABLE t (a, e, b, c);\n\
             INSERT INTO t SELECT NULL, 1, X'', 0;\n",
        );
        assert_eq!(three, "CREATE TABLE t(b);\nINSERT INTO t VALUES (X'');\n");
        assert_eq!(renamed, three);
        assert_eq!(select, "CREATE TABLE t(b);\nINSERT INTO t SELECT X'';\n");

        // An INSERT in the body of a trigger loses the values too.
        let trigger = shrunk(
            "CREATE TABLE t (a, b, c);\n\
             CREATE TABLE s (x);\n\
             CREATE TRIGGER r AFTER INSERT ON s BEGIN INSERT INTO t VALUES (NULL, X'', 0); END;\n\
             INSERT INTO s VALUES (1);\n",
        );
        assert!(
            trigger.starts_with("CREATE TABLE t(b);\n") && trigger.contains("INTO t VALUES (X'');"),
            "{trigger}"
        );
        assert_eq!(five, three);
        assert_eq!(added, three);
        assert_eq!(with, three);
    }

    #[test]
    fn names_become_canonical_in_the_order_of_definition() {
        let script = Script::new(
            &Repro::from_script(
                "CREATE TABLE aux.orders (id INTEGER PRIMARY KEY, \"user id\" INT, UNIQUE (id));\n\
                 CREATE TABLE t0 (c0, id);\n\
                 CREATE UNIQUE INDEX idx_orders ON orders (\"user id\" DESC);\n\
                 CREATE TRIGGER trg AFTER INSERT ON orders BEGIN DELETE FROM t0; END;\n\
                 CREATE VIEW recent AS SELECT id FROM orders;\n\
                 SELECT o.id, 'orders' FROM orders AS o JOIN t0 ON t0.c0 = o.\"user id\";\n",
            )
            .unwrap(),
        );
        let names = canonical_names(&script);
        let renamed = renamed(&script, &names).repro();
        assert_eq!(
            renamed.setup,
            [
                "CREATE TABLE aux.t0(c0 INTEGER PRIMARY KEY, c1 INT, UNIQUE (c0))",
                "CREATE TABLE t1(c2, c0)",
                "CREATE UNIQUE INDEX i0 ON t0(c1 DESC)",
                "CREATE TRIGGER tr0 AFTER INSERT ON t0 BEGIN DELETE FROM t1; END",
                "CREATE VIEW v0 AS SELECT c0 FROM t0",
            ]
        );
        assert_eq!(
            renamed.statement,
            "SELECT o.c0, 'orders' FROM t0 AS o JOIN t1 ON t1.c2 = o.c1"
        );
    }

    #[test]
    fn alter_table_defines_names_too() {
        let setup = [
            "CREATE TABLE tbl_a (col_1)",
            "ALTER TABLE tbl_a ADD col_2",
            "ALTER TABLE tbl_a ADD COLUMN col_3 INT",
            "ALTER TABLE tbl_a RENAME COLUMN col_1 TO col_4",
            "ALTER TABLE tbl_a RENAME TO tbl_b",
            "ALTER TABLE tbl_b ADD CONSTRAINT k UNIQUE (col_2)",
        ]
        .map(str::to_string);
        assert_eq!(
            definitions(&setup),
            [
                ("tbl_a", "t"),
                ("col_1", "c"),
                ("col_2", "c"),
                ("col_3", "c"),
                ("col_4", "c"),
                ("tbl_b", "t"),
            ]
            .map(|(name, prefix)| (name.to_string(), prefix))
        );
    }

    /// A lab with two model engines. An engine fails for a statement with
    /// the error of the first of its expressions that the statement has.
    /// Each statement of `alone` fails in both engines with the given
    /// errors (Turso, reference). A statement gives one row when it has the
    /// text `row_when`, and no rows when it does not.
    #[derive(Default)]
    struct ModelLab {
        turso: Vec<(&'static str, &'static str)>,
        reference: Vec<(&'static str, &'static str)>,
        alone: Vec<(&'static str, &'static str, &'static str)>,
        row_when: Option<&'static str>,
        /// How often a classifier asked for the errors of a statement.
        error_checks: usize,
    }

    impl Lab for ModelLab {
        fn failure(&mut self, repro: &Repro) -> Option<Failure> {
            let divergence = match self.results(repro)? {
                (Ran::Error(turso), Ran::Error(reference)) if turso[..5] != reference[..5] => {
                    Divergence::ErrorCodes {
                        turso: turso[..5].to_string(),
                        reference: reference[..5].to_string(),
                    }
                }
                (Ran::Error(turso), Ran::Rows(_)) => Divergence::TursoError(turso),
                (Ran::Rows(_), Ran::Error(reference)) => Divergence::ReferenceError(reference),
                _ => return None,
            };
            Some(Failure::new(divergence, "rule".to_string()))
        }

        fn runtime_errors(&mut self, repro: &Repro) -> Option<(String, String)> {
            self.error_checks += 1;
            self.alone
                .iter()
                .find(|(statement, _, _)| *statement == repro.statement)
                .map(|(_, turso, reference)| (turso.to_string(), reference.to_string()))
        }

        fn results(&mut self, repro: &Repro) -> Option<(Ran, Ran)> {
            let has_row = self
                .row_when
                .is_some_and(|text| repro.statement.contains(text));
            let row = has_row.then(|| ("1".to_string(), "1".to_string()));
            let ran = |expressions: &[(&str, &str)]| {
                expressions
                    .iter()
                    .find(|(expression, _)| repro.statement.contains(expression))
                    .map_or_else(
                        || Ran::Rows(RanRows::new(row.clone())),
                        |(_, error)| Ran::Error(error.to_string()),
                    )
            };
            Some((ran(&self.turso), ran(&self.reference)))
        }

        fn forget_engines(&mut self) {}

        fn replays_on_a_server(&self) -> bool {
            false
        }
    }

    fn classified(lab: &mut ModelLab, script: &str) -> Divergence {
        Classifier::new(lab)
            .failure(&Repro::from_script(script).unwrap())
            .unwrap()
            .divergence
    }

    const DIVISION: &str = "22012 division by zero";

    const OVERFLOW: &str = "22003 integer out of range";

    const SKIPPED: &str =
        "CREATE TABLE t (a);\nSELECT 1 FROM t WHERE CASE 0 WHEN 1 THEN 1 / 0 END ORDER BY a * 9;\n";

    #[test]
    fn an_error_is_of_a_skipped_expression_when_the_result_does_not_need_the_expression() {
        let only_turso = Divergence::TursoError(DIVISION.to_string());
        // The expression fails in both engines by itself, and the engines
        // agree with a value in its place.
        let mut lab = ModelLab {
            turso: vec![("1 / 0", DIVISION)],
            alone: vec![("SELECT 1 / 0", DIVISION, DIVISION)],
            ..ModelLab::default()
        };
        assert_eq!(
            classified(&mut lab, SKIPPED),
            Divergence::SkippedExpression(Box::new(only_turso.clone()))
        );

        // An expression that showed the error for one statement shows
        // nothing for a statement that does not have it.
        lab.turso.push(("ORDER BY 3", DIVISION));
        let mut classifier = Classifier::new(&mut lab);
        assert!(
            classifier
                .failure(&Repro::from_script(SKIPPED).unwrap())
                .is_some()
        );
        assert_eq!(
            classifier
                .failure(&Repro::from_script("SELECT 2 FROM t ORDER BY 3;\n").unwrap())
                .unwrap()
                .divergence,
            only_turso
        );

        // No expression fails in both engines with the error of Turso: the
        // error stays a failure of Turso.
        for alone in [vec![], vec![("SELECT 1 / 0", OVERFLOW, OVERFLOW)]] {
            let mut lab = ModelLab {
                turso: vec![("1 / 0", DIVISION)],
                alone,
                ..ModelLab::default()
            };
            assert_eq!(classified(&mut lab, SKIPPED), only_turso);
        }
    }

    #[test]
    fn an_error_is_a_failure_when_the_result_needs_the_expression() {
        // The reference computes the division and fails. Turso does not
        // compute it and gives no row, but the statement gives a row for
        // the value 1: the WHERE needs the value.
        let mut lab = ModelLab {
            reference: vec![("1 / 0", DIVISION)],
            alone: vec![("SELECT 1 / 0", DIVISION, DIVISION)],
            row_when: Some("WHERE (1) >"),
            ..ModelLab::default()
        };
        assert_eq!(
            classified(
                &mut lab,
                "CREATE TABLE t (a);\nSELECT 1 FROM t WHERE (1 / 0) > 0;\n"
            ),
            Divergence::ReferenceError(DIVISION.to_string())
        );

        // The statement gives a row only for the value 7, which is a
        // literal of the statement.
        let mut lab = ModelLab {
            reference: vec![("1 / 0", DIVISION)],
            alone: vec![("SELECT 1 / 0", DIVISION, DIVISION)],
            row_when: Some("WHERE (7) ="),
            ..ModelLab::default()
        };
        assert_eq!(
            classified(
                &mut lab,
                "CREATE TABLE t (a);\nSELECT 1 FROM t WHERE (1 / 0) = 7;\n"
            ),
            Divergence::ReferenceError(DIVISION.to_string())
        );

        // The engines differ with a value in place of the expression too:
        // another expression gives the error of Turso.
        let mut lab = ModelLab {
            turso: vec![("1 / 0", DIVISION), ("a * 9", DIVISION)],
            alone: vec![("SELECT 1 / 0", DIVISION, DIVISION)],
            ..ModelLab::default()
        };
        assert_eq!(
            classified(&mut lab, SKIPPED),
            Divergence::TursoError(DIVISION.to_string())
        );
    }

    #[test]
    fn a_classifier_looks_for_a_proof_only_when_the_script_shows_the_divergence() {
        let only_turso = Divergence::TursoError(DIVISION.to_string());
        let skipped = Divergence::SkippedExpression(Box::new(only_turso.clone()));
        let mut lab = ModelLab {
            turso: vec![("1 / 0", DIVISION)],
            alone: vec![("SELECT 1 / 0", DIVISION, DIVISION)],
            ..ModelLab::default()
        };
        let repro = Repro::from_script(SKIPPED).unwrap();
        // `shows` gives the answer of `failure`.
        let mut classifier = Classifier::new(&mut lab);
        assert!(classifier.shows(&repro, &skipped));
        assert!(!classifier.shows(&repro, &only_turso));

        // The script fails with a division by zero. For another error it
        // needs no search for an expression that fails by itself.
        let checks = lab.error_checks;
        assert!(checks > 0);
        let overflow = Divergence::TursoError(OVERFLOW.to_string());
        for target in [
            overflow.clone(),
            Divergence::SkippedExpression(Box::new(overflow)),
        ] {
            assert!(!Classifier::new(&mut lab).shows(&repro, &target));
        }
        assert_eq!(lab.error_checks, checks);
    }

    #[test]
    fn two_errors_are_of_skipped_expressions_when_each_engine_gives_the_other_error_too() {
        let codes = Divergence::ErrorCodes {
            turso: "22012".to_string(),
            reference: "22003".to_string(),
        };
        let division_alone = ("SELECT 1 / 0", DIVISION, DIVISION);
        // The expression with a column runs with the table in a FROM clause.
        let overflow_alone = ("SELECT a * 9 FROM t", OVERFLOW, OVERFLOW);
        let lab = |alone| ModelLab {
            turso: vec![("1 / 0", DIVISION), ("a * 9", OVERFLOW)],
            reference: vec![("a * 9", OVERFLOW), ("1 / 0", DIVISION)],
            alone,
            ..ModelLab::default()
        };
        // Each error must be the error of an expression that fails in both
        // engines.
        assert_eq!(classified(&mut lab(vec![division_alone]), SKIPPED), codes);
        assert_eq!(
            classified(&mut lab(vec![division_alone, overflow_alone]), SKIPPED),
            Divergence::SkippedExpression(Box::new(codes))
        );

        // The engines give two different errors for the same expression.
        // That is a failure: no engine skips an expression.
        let mut lab = ModelLab {
            turso: vec![("1 / 0", OVERFLOW)],
            reference: vec![("1 / 0", DIVISION)],
            alone: vec![("SELECT 1 / 0", OVERFLOW, DIVISION)],
            ..ModelLab::default()
        };
        assert_eq!(
            classified(&mut lab, SKIPPED),
            Divergence::ErrorCodes {
                turso: "22003".to_string(),
                reference: "22012".to_string(),
            }
        );
    }
}
