//! The signature of a failure: what two failures with one cause have in
//! common.
//!
//! The fuzzer finds the same bug again and again, each time in another
//! statement over other tables. After the shrinker shrank the script, what
//! is left is the cause. The signature drops the last traces of the
//! run from it:
//!
//! - the kind of difference between the engines ([`Divergence`]),
//! - the shrunk statement, with a type in place of each literal and a
//!   number in place of each name of a table, column, index, trigger or
//!   view,
//! - the words of the shrunk setup, as a sorted set (`CREATE`, `INDEX`,
//!   `TEXT`, ...), and the types of its literals.
//!
//! A statement that only one engine refuses has a signature without the
//! statement, and with only the kinds of the setup statements (`ATTACH`,
//! `CREATE TEMP TRIGGER`).
//!
//! The [`Signature::id`] is a hash of these. Failures with the same id go
//! into one bucket, a known failure is a file with the id as its name, and
//! CI opens one issue for each id. This is the method of the crash buckets
//! of ClusterFuzz and of the "fuzzer taming" papers, with the shrunk SQL in
//! the place of the stack trace.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::divergence::{Divergence, RowsDifference};
use crate::shrinker::{Repro, defined_names};
use crate::token_edits::{is_clause_keyword, literal_rank};
use crate::tokens::{Nesting, Token, TokenKind, render, tokenize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signature {
    pub divergence: Divergence,
    /// The statement with literals and names replaced.
    statement: String,
    /// The words and literal types of the setup, sorted.
    setup: Vec<String>,
    /// The engine mode that the failure needs, for example `mvcc`. Empty
    /// for the default mode.
    pub(crate) mode: String,
}

impl Signature {
    pub(crate) fn of(repro: &Repro, divergence: &Divergence, mode: &str) -> Self {
        // In these classes the statement is not the cause of the failure
        // (see the variants), so the script is not a part of the signature.
        let without_script = matches!(
            divergence,
            Divergence::SkippedExpression(_) | Divergence::Rows(RowsDifference::ChosenDuplicate)
        );
        if without_script {
            return Self {
                divergence: divergence.clone(),
                statement: String::new(),
                setup: Vec::new(),
                mode: mode.to_string(),
            };
        }
        // The message of a refusal names what the engine refuses, and the
        // same refusal shows in many statements. The kinds of the setup
        // statements keep two causes of one message apart: "no such table"
        // after ATTACH and CREATE TEMP TRIGGER is another failure than "no
        // such table" after CREATE VIEW.
        if divergence.is_refusal() {
            return Self {
                divergence: divergence.clone(),
                statement: String::new(),
                setup: statement_kinds(&repro.setup),
                mode: mode.to_string(),
            };
        }
        let names = defined_names(&repro.setup);
        let mut numbers = Numbering::default();
        let statement = tokenize(&repro.statement);
        // The aliases that the statement defines are names of the run too:
        // the name after AS, and the name after the name of a table. The
        // word after AS in a CAST is a type, and the word after the table
        // of ALTER TABLE is an action. Both are a part of the failure.
        let alters = statement
            .first()
            .is_some_and(|token| token.is_keyword("ALTER"));
        // For each open bracket around the token, whether it is the bracket
        // of a CAST.
        let mut casts: Vec<bool> = Vec::new();
        let mut aliases = BTreeSet::new();
        for (index, token) in statement.iter().enumerate() {
            if token.is_punct("(") {
                casts.push(index > 0 && statement[index - 1].is_keyword("CAST"));
            } else if token.is_punct(")") {
                casts.pop();
            }
            let Some(next) = statement.get(index + 1) else {
                break;
            };
            let after_table = !alters
                && token
                    .name()
                    .is_some_and(|name| names.get(&name) == Some(&"t"));
            let defines = (token.is_keyword("AS") && casts.last() != Some(&true))
                || (after_table && !is_clause_keyword(next));
            if defines && matches!(next.kind, TokenKind::Word | TokenKind::QuotedName) {
                aliases.extend(next.name());
            }
        }
        let statement: Vec<Token> = statement
            .iter()
            .map(|token| skeleton_token(token, &names, &aliases, &mut numbers))
            .collect();

        let mut setup = BTreeSet::new();
        for line in &repro.setup {
            for token in tokenize(line) {
                let word = match token.kind {
                    TokenKind::Word | TokenKind::QuotedName => {
                        let Some(name) = token.name() else { continue };
                        if names.contains_key(&name.to_ascii_lowercase()) {
                            continue;
                        }
                        name.to_ascii_uppercase()
                    }
                    TokenKind::Text | TokenKind::Blob | TokenKind::Number => literal_type(&token),
                    TokenKind::Punct => continue,
                };
                setup.insert(word);
            }
        }
        Self {
            divergence: divergence.clone(),
            statement: render(&statement),
            setup: setup.into_iter().collect(),
            mode: mode.to_string(),
        }
    }

    /// The id that the failure has when the default mode shows it too.
    pub(crate) fn id_in_default_mode(&self) -> String {
        Self {
            mode: String::new(),
            ..self.clone()
        }
        .id()
    }

    /// The name of the bucket of the failure: `dfz-` and 10 hex digits.
    pub(crate) fn id(&self) -> String {
        // FNV-1a, which gives the same value on every platform and in every
        // version of Rust. The id is written to files and issue titles.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in self.to_string().bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        format!("dfz-{:010x}", hash >> 24)
    }
}

impl fmt::Display for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} | {}", self.divergence, self.statement)?;
        if !self.setup.is_empty() {
            write!(f, " | {}", self.setup.join(" "))?;
        }
        if !self.mode.is_empty() {
            write!(f, " | mode {}", self.mode)?;
        }
        Ok(())
    }
}

/// The kinds of the statements of a setup, sorted and each once. The kind
/// is the first word of the statement. For a CREATE it has also the words
/// that say what the statement creates: `CREATE TEMP TRIGGER`.
fn statement_kinds(setup: &[String]) -> Vec<String> {
    const MODIFIERS: [&str; 4] = ["TEMP", "TEMPORARY", "UNIQUE", "VIRTUAL"];
    const OBJECTS: [&str; 4] = ["TABLE", "INDEX", "VIEW", "TRIGGER"];
    let mut kinds = BTreeSet::new();
    for line in setup {
        let tokens = tokenize(line);
        let mut tokens = tokens.iter();
        let Some(first) = tokens.next().and_then(Token::name) else {
            continue;
        };
        let mut kind = first.to_ascii_uppercase();
        if kind == "CREATE" {
            for token in tokens {
                let word_of = |words: &[&'static str]| {
                    words.iter().copied().find(|word| token.is_keyword(word))
                };
                if let Some(modifier) = word_of(&MODIFIERS) {
                    kind.push(' ');
                    kind.push_str(if modifier == "TEMPORARY" {
                        "TEMP"
                    } else {
                        modifier
                    });
                } else {
                    if let Some(object) = word_of(&OBJECTS) {
                        kind.push(' ');
                        kind.push_str(object);
                    }
                    break;
                }
            }
        }
        kinds.insert(kind);
    }
    kinds.into_iter().collect()
}

/// The expression of a failure that needs no table and no clause: the
/// tokens `X'' || X''` for the script `SELECT X'' || X''`. Returns `None`
/// for every other script, and for a lone literal.
///
/// Such an expression gives another value on Turso than on the reference.
/// A larger statement that needs it fails too, often in another way: a
/// comparison of the value gives another row, an INSERT of it another
/// table. See [`contains`].
pub(crate) fn kernel(repro: &Repro) -> Option<Vec<Token>> {
    if !repro.setup.is_empty() {
        return None;
    }
    let tokens = tokenize(&repro.statement);
    let nesting = Nesting::of(&tokens);
    let (select, expression) = tokens.split_first()?;
    let is_one_expression = expression.iter().enumerate().all(|(at, token)| {
        nesting.depth(at + 1) > 0 || !(token.is_punct(",") || is_clause_keyword(token))
    });
    (select.is_keyword("SELECT") && expression.len() >= 2 && is_one_expression)
        .then(|| expression.to_vec())
}

/// Whether a statement of `repro` contains the expression `kernel`. A
/// literal of the kernel that is one of the smallest of its type stands for
/// every literal of that type. Another literal of the kernel, which the
/// failure needs as it is, stands for itself. A name never stands for a
/// literal: `a || b` is not `X'' || X''`, whatever the columns hold.
///
/// The shrinker puts a literal in place of every expression that the
/// failure does not need. So when the kernel of a known failure is still in
/// a shrunk script, the failure of the script needs an expression on which
/// the engines are known to differ. The script can still show a second bug
/// that needs the first one. It shows again as a new finding when the known
/// failure is fixed and its file is deleted.
pub(crate) fn contains(repro: &Repro, kernel: &[Token]) -> bool {
    let same = |token: &Token, kernel: &Token| match kernel.kind {
        TokenKind::Word => token.kind == TokenKind::Word && token.is_keyword(&kernel.text),
        TokenKind::Text | TokenKind::Blob | TokenKind::Number if literal_rank(kernel) <= 1 => {
            token.kind == kernel.kind
                && literal_type(token).trim_end_matches('*') == literal_type(kernel)
        }
        TokenKind::Text
        | TokenKind::Blob
        | TokenKind::Number
        | TokenKind::QuotedName
        | TokenKind::Punct => token == kernel,
    };
    repro
        .setup
        .iter()
        .chain(std::iter::once(&repro.statement))
        .any(|sql| {
            tokenize(sql).windows(kernel.len()).any(|window| {
                window
                    .iter()
                    .zip(kernel)
                    .all(|(token, kernel)| same(token, kernel))
            })
        })
}

/// The numbers of the names of a statement, in the order of their first
/// use: the first table is `t0`, the second `t1`.
#[derive(Default)]
struct Numbering {
    numbers: BTreeMap<String, String>,
    counts: BTreeMap<&'static str, usize>,
}

impl Numbering {
    fn name(&mut self, name: &str, prefix: &'static str) -> String {
        if let Some(number) = self.numbers.get(name) {
            return number.clone();
        }
        let count = self.counts.entry(prefix).or_default();
        let number = format!("{prefix}{count}");
        *count += 1;
        self.numbers.insert(name.to_string(), number.clone());
        number
    }
}

fn skeleton_token(
    token: &Token,
    names: &BTreeMap<String, &'static str>,
    aliases: &BTreeSet<String>,
    numbers: &mut Numbering,
) -> Token {
    match token.kind {
        TokenKind::Word | TokenKind::QuotedName => {
            let Some(name) = token.name() else {
                return token.clone();
            };
            let lower = name.to_ascii_lowercase();
            if let Some(prefix) = names.get(&lower) {
                Token::word(&numbers.name(&lower, prefix))
            } else if aliases.contains(&lower) {
                Token::word(&numbers.name(&lower, "a"))
            } else {
                Token::word(&name.to_ascii_uppercase())
            }
        }
        TokenKind::Text | TokenKind::Blob | TokenKind::Number => {
            Token::new(TokenKind::Word, literal_type(token))
        }
        TokenKind::Punct => token.clone(),
    }
}

/// The type of a literal, with `*` when the literal is not one of the two
/// smallest of its type: the shrinker left it, so the failure needs a
/// special value.
fn literal_type(token: &Token) -> String {
    let name = match token.kind {
        TokenKind::Text => "?text",
        TokenKind::Blob => "?blob",
        TokenKind::Number => {
            let text = token.text.to_ascii_lowercase();
            let is_real = !text.starts_with("0x") && text.contains(['.', 'e']);
            if is_real { "?real" } else { "?int" }
        }
        TokenKind::Word | TokenKind::QuotedName | TokenKind::Punct => {
            unreachable!("only a literal has a literal type")
        }
    };
    if literal_rank(token) > 1 {
        format!("{name}*")
    } else {
        name.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signature(script: &str) -> Signature {
        let repro = Repro::from_script(script).unwrap();
        Signature::of(&repro, &Divergence::ResultKind, "")
    }

    #[test]
    fn names_and_literal_values_do_not_change_the_signature() {
        let first = signature(
            "CREATE TABLE tbl_9 (col_a INT, col_b TEXT);\n\
             INSERT INTO tbl_9 VALUES (1, 'a');\n\
             CREATE INDEX idx_x ON tbl_9 (col_b);\n\
             SELECT col_b AS e1, abs(col_a) FROM tbl_9 WHERE col_b > '' ORDER BY e1;\n",
        );
        let second = signature(
            "CREATE TABLE users (id INT, name TEXT);\n\
             CREATE INDEX by_name ON users (name);\n\
             INSERT INTO users VALUES (0, '');\n\
             SELECT name AS n, abs(id) FROM users WHERE name > 'a' ORDER BY n;\n",
        );
        assert_eq!(first, second);
        assert_eq!(first.id(), second.id());
        assert_eq!(
            first.statement,
            "SELECT c0 AS a0, ABS(c1) FROM t0 WHERE c0 > ?text ORDER BY a0"
        );
        assert_eq!(
            first.setup,
            [
                "?int", "?text", "CREATE", "INDEX", "INSERT", "INT", "INTO", "ON", "TABLE", "TEXT",
                "VALUES"
            ]
        );
    }

    #[test]
    fn what_the_failure_needs_changes_the_signature() {
        let base = signature("CREATE TABLE t0 (c0);\nSELECT c0 + 1 FROM t0;\n");
        for other in [
            // Another function or operator.
            "CREATE TABLE t0 (c0);\nSELECT c0 - 1 FROM t0;\n",
            // Another type of literal.
            "CREATE TABLE t0 (c0);\nSELECT c0 + 1.0 FROM t0;\n",
            // A literal that is not one of the smallest.
            "CREATE TABLE t0 (c0);\nSELECT c0 + 9223372036854775807 FROM t0;\n",
            // Another setup.
            "CREATE TABLE t0 (c0 TEXT);\nSELECT c0 + 1 FROM t0;\n",
        ] {
            let other = signature(other);
            assert_ne!(base, other);
            assert_ne!(base.id(), other.id());
        }
        let repro = Repro::from_script("SELECT 1;\n").unwrap();
        assert_ne!(
            Signature::of(&repro, &Divergence::ResultKind, "").id(),
            Signature::of(&repro, &Divergence::TransactionState, "").id()
        );
        assert_ne!(
            Signature::of(&repro, &Divergence::ResultKind, "").id(),
            Signature::of(&repro, &Divergence::ResultKind, "mvcc").id()
        );
    }

    #[test]
    fn a_table_alias_without_as_is_a_name_of_the_run() {
        let first = signature(
            "CREATE TABLE t0 (c0);\nSELECT * FROM t0 t935 NATURAL JOIN t0 x WHERE t935.c0;\n",
        );
        let second =
            signature("CREATE TABLE t0 (c0);\nSELECT * FROM t0 a NATURAL JOIN t0 b WHERE a.c0;\n");
        assert_eq!(
            first.statement,
            "SELECT * FROM t0 a0 NATURAL JOIN t0 a1 WHERE a0.c0"
        );
        assert_eq!(first, second);
    }

    #[test]
    fn the_type_of_a_cast_and_the_action_of_alter_table_are_parts_of_the_signature() {
        let text = signature("SELECT hex(CAST(X'FF' AS TEXT)) AS e;\n");
        let varchar = signature("SELECT hex(CAST(X'FF' AS VARCHAR)) AS e;\n");
        assert_eq!(text.statement, "SELECT HEX(CAST(?blob* AS TEXT)) AS a0");
        assert_ne!(text.id(), varchar.id());

        let setup = "CREATE TABLE t (a);\n";
        let enable = signature(&format!("{setup}ALTER TABLE t ENABLE TRIGGER ALL;\n"));
        let disable = signature(&format!("{setup}ALTER TABLE t DISABLE TRIGGER ALL;\n"));
        assert_eq!(enable.statement, "ALTER TABLE t0 ENABLE TRIGGER ALL");
        assert_ne!(enable.id(), disable.id());
    }

    #[test]
    fn a_script_contains_the_expression_of_a_failure_without_tables() {
        let repro = |script: &str| Repro::from_script(script).unwrap();
        let concat = kernel(&repro("SELECT X'' || X'';\n")).unwrap();
        for derived in [
            "SELECT X'' || X'' <= '';\n",
            "SELECT 0 WHERE 'a' BETWEEN 0 AND X'0102' || x'';\n",
            "CREATE TABLE t0 (c0, c1 AS (X'' || X''));\nINSERT INTO t0 VALUES (0);\n",
        ] {
            assert!(contains(&repro(derived), &concat), "{derived}");
        }
        for other in [
            "SELECT X'' || '';\n",
            "SELECT 'X' || 'X';\n",
            "SELECT X'' + X'';\n",
        ] {
            assert!(!contains(&repro(other), &concat), "{other}");
        }
        // A literal that is not one of the smallest must be the same.
        let invalid = kernel(&repro("SELECT hex(X'FF' || 0);\n")).unwrap();
        assert!(contains(
            &repro("SELECT length(HEX(X'FF' || 0));\n"),
            &invalid
        ));
        assert!(!contains(
            &repro("SELECT length(hex(X'41' || 0));\n"),
            &invalid
        ));
        // A name does not stand for a literal, whatever the column holds.
        for names in [
            "CREATE TABLE t0 (c0);\nINSERT INTO t0 VALUES (X'FF');\n\
             SELECT group_concat(hex(c0 || 0)) FROM t0;\n",
            "CREATE TABLE t0 (c0, c1 AS (c0 || c0));\nINSERT INTO t0 VALUES (X'');\n",
        ] {
            assert!(!contains(&repro(names), &invalid), "{names}");
            assert!(!contains(&repro(names), &concat), "{names}");
        }

        // Only an expression without tables and clauses is a kernel.
        for script in [
            "SELECT 1;\n",
            "SELECT 1, 2 + 3;\n",
            "SELECT 1 + 2 FROM t0;\n",
            "CREATE TABLE t0 (c0);\nSELECT 1 + 2;\n",
            "INSERT INTO t0 VALUES (1 + 2);\n",
        ] {
            assert_eq!(kernel(&repro(script)), None, "{script}");
        }
        assert!(kernel(&repro("SELECT (SELECT 1, 2) IS NULL;\n")).is_some());
    }

    #[test]
    fn equal_numbers_have_one_id_when_the_query_takes_one_of_equal_values() {
        let id = |script: &str, difference: RowsDifference| {
            Signature::of(
                &Repro::from_script(script).unwrap(),
                &Divergence::Rows(difference),
                "",
            )
            .id()
        };
        // With the proof that the engines keep different rows of several
        // equal rows, the statement is not a part of the id.
        assert_eq!(
            id(
                "CREATE TABLE t (a);\nSELECT DISTINCT a FROM t ORDER BY 1 DESC;\n",
                RowsDifference::ChosenDuplicate
            ),
            id(
                "SELECT b FROM u WHERE c >= 0 GROUP BY 1;\n",
                RowsDifference::ChosenDuplicate
            )
        );
        // Without the proof the statement decides the id, also with
        // DISTINCT: Turso gives a number of another type.
        assert_ne!(
            id(
                "SELECT DISTINCT a * 1 FROM t;\n",
                RowsDifference::EqualNumbers
            ),
            id(
                "SELECT DISTINCT a + 0 FROM t;\n",
                RowsDifference::EqualNumbers
            )
        );
    }

    #[test]
    fn the_id_of_a_refusal_has_the_message_and_the_kinds_of_the_setup() {
        let id = |script: &str, divergence: Divergence| {
            Signature::of(&Repro::from_script(script).unwrap(), &divergence, "").id()
        };
        let ambiguous = || "ambiguous column name: ?".to_string();
        // Turso refuses the join with USING in each statement that has it.
        let select =
            "CREATE TABLE t (a);\nSELECT * FROM (t JOIN t AS u USING (a)) AS v JOIN t AS w;\n";
        let with = "CREATE TABLE t (a);\nCREATE TABLE s (b);\n\
                    WITH c AS (SELECT 0 FROM (t JOIN t AS u USING (a)) AS v JOIN s) SELECT 0 FROM c;\n";
        assert_eq!(
            id(select, Divergence::TursoRefusal(ambiguous())),
            id(with, Divergence::TursoRefusal(ambiguous()))
        );
        // Another message, the other engine, and an error of a statement
        // that the engine did prepare are other failures.
        let refusal = id(select, Divergence::TursoRefusal(ambiguous()));
        assert_ne!(
            refusal,
            id(
                select,
                Divergence::TursoRefusal("no such table: ?".to_string())
            )
        );
        assert_ne!(
            refusal,
            id(select, Divergence::ReferenceRefusal(ambiguous()))
        );
        assert_ne!(refusal, id(select, Divergence::TursoError(ambiguous())));

        // One message after two setups of other kinds is two failures. The
        // event and the body of the trigger, the names and the statement
        // are not a part of the id.
        let no_table = || Divergence::TursoRefusal("no such table: ?".to_string());
        let trigger = "ATTACH '' AS aux;\nCREATE TABLE t (a);\nCREATE TABLE aux.u (b);\n\
                       CREATE TEMP TRIGGER r DELETE ON u BEGIN INSERT INTO t VALUES (0); END;\n\
                       DELETE FROM u;\n";
        let other_trigger = "ATTACH '' AS other;\nCREATE TABLE x (a);\nCREATE TABLE other.y (b);\n\
                             CREATE TEMPORARY TRIGGER IF NOT EXISTS q AFTER UPDATE ON y \
                             BEGIN DELETE FROM x; END;\nUPDATE y SET b = 1;\n";
        let view = "CREATE TABLE t (a);\nCREATE VIEW v AS SELECT a FROM t;\nSELECT * FROM v;\n";
        assert_eq!(id(trigger, no_table()), id(other_trigger, no_table()));
        assert_ne!(id(trigger, no_table()), id(view, no_table()));
        let signature = Signature::of(&Repro::from_script(trigger).unwrap(), &no_table(), "");
        assert_eq!(
            signature.setup,
            ["ATTACH", "CREATE TABLE", "CREATE TEMP TRIGGER"]
        );
    }

    #[test]
    fn the_id_is_stable() {
        // The id is in file names and issue titles, so it must not change
        // with the platform or the compiler.
        let repro = Repro::from_script("SELECT typeof(X'' || X'');\n").unwrap();
        let signature = Signature::of(
            &repro,
            &Divergence::Rows(crate::divergence::RowsDifference::Values {
                turso: crate::divergence::ValueClass::Text,
                reference: crate::divergence::ValueClass::Text,
            }),
            "",
        );
        assert_eq!(
            signature.to_string(),
            "Rows(Values { turso: Text, reference: Text }) | SELECT TYPEOF(?blob || ?blob)"
        );
        assert_eq!(signature.id().len(), "dfz-".len() + 10);
    }
}
