use std::collections::BTreeMap;

use turso_pg_typing::Answer;

use super::ServerError;

pub enum Expected {
    Value(String),
    Error(ServerError),
    Skip(String),
}

/// The grammar of `pg_query` is not the grammar of the server: it accepts some parameters that
/// the server rejects, and it fails at another token for others. The analysis translates the
/// server, so a statement on which the two parsers differ says nothing about it and is skipped.
pub fn skip_where_the_parser_differs(statement: &str, expected: Expected) -> Expected {
    let cut = |message: &str| {
        message
            .strip_prefix("Invalid statement: ")
            .unwrap_or(message)
            .split(" at or near \"")
            .next()
            .unwrap_or_default()
            .to_string()
    };
    let near = |message: &str| {
        message
            .split_once(" at or near \"")
            .map(|(_, token)| token.split('"').next().unwrap_or_default().to_string())
    };
    match (
        pg_query::parse(statement, pg_query::ParserOptions::DEFAULT),
        &expected,
    ) {
        (Err(ours), Expected::Error(server))
            if cut(&ours.to_string()) == cut(&server.message)
                && near(&ours.to_string()) == near(&server.message) =>
        {
            expected
        }
        (Err(_), _) => Expected::Skip("pg_query fails where the server does not".to_string()),
        (Ok(parsed), _) if parsed.protobuf.stmts.len() != 1 => {
            Expected::Skip("the text is not one statement".to_string())
        }
        (Ok(_), Expected::Error(server))
            if server.sqlstate == "42601"
                && (server.message.starts_with("syntax error")
                    || server.message.starts_with("trailing junk after parameter")) =>
        {
            Expected::Skip("pg_query parses what the server rejects".to_string())
        }
        (Ok(_), _) => expected,
    }
}

pub struct Run {
    pub seed: u64,
    pub cases: usize,
    pub wrong_args: bool,
    agree: usize,
    values: usize,
    agreed_errors: BTreeMap<String, usize>,
    distinct: std::collections::BTreeSet<String>,
    unsupported: usize,
    skipped: BTreeMap<String, usize>,
    disagreements: Vec<String>,
    reasons: BTreeMap<String, usize>,
}

impl Run {
    pub fn from_env(test: &str) -> Run {
        let seed = std::env::var("SEED").map_or_else(
            |_| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64
            },
            |seed| seed.parse().expect("SEED is a number"),
        );
        let cases = std::env::var("GEN_CASES").map_or(512, |n| n.parse().expect("a number"));
        let wrong_args = std::env::var("WRONG_ARGS").map_or(true, |v| v != "0");
        println!("seed: {seed}");
        println!(
            "rerun: SEED={seed} GEN_CASES={cases} WRONG_ARGS={} PG_DSN=... \
             cargo test -p turso_pg_typing --test {test} -- --nocapture",
            u8::from(wrong_args)
        );
        Run {
            seed,
            cases,
            wrong_args,
            agree: 0,
            values: 0,
            agreed_errors: BTreeMap::new(),
            distinct: std::collections::BTreeSet::new(),
            unsupported: 0,
            skipped: BTreeMap::new(),
            disagreements: Vec::new(),
            reasons: BTreeMap::new(),
        }
    }

    pub fn compare(&mut self, input: &str, expected: Expected, actual: Answer<String>) {
        self.distinct.insert(input.to_string());
        let same = match (&expected, &actual) {
            (Expected::Skip(why), _) => {
                *self.skipped.entry(why.clone()).or_insert(0) += 1;
                return;
            }
            (_, Answer::Unsupported(reason)) => {
                self.unsupported += 1;
                let count = self.reasons.entry(format!("{reason:?}")).or_insert(0);
                *count += 1;
                let show: usize = std::env::var("SHOW_UNSUPPORTED")
                    .ok()
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(1);
                if *count <= show {
                    println!("unsupported ({reason:?}): {input}");
                }
                return;
            }
            (Expected::Value(expected), Answer::Value(actual)) => expected == actual,
            (Expected::Error(expected), Answer::Error(error)) => {
                expected.sqlstate == error.sqlstate()
                    && expected.message == error.message()
                    && expected.hint.as_deref() == error.hint()
                    && expected.detail.as_deref() == error.detail()
            }
            _ => false,
        };
        if same {
            self.agree += 1;
            match &actual {
                Answer::Error(error) => {
                    if std::env::var("SHOW_ERRORS").is_ok_and(|s| s == error.sqlstate()) {
                        println!(
                            "agreed error {}: {} <- {input}",
                            error.sqlstate(),
                            error.message()
                        );
                    }
                    *self
                        .agreed_errors
                        .entry(error.sqlstate().to_string())
                        .or_insert(0) += 1;
                }
                _ => self.values += 1,
            }
        } else {
            let expected = match expected {
                Expected::Value(value) => format!("{value:?}"),
                Expected::Error(error) => format!(
                    "error {}: {} (hint: {:?}, detail: {:?})",
                    error.sqlstate, error.message, error.hint, error.detail
                ),
                Expected::Skip(_) => unreachable!("a skipped case is not compared"),
            };
            self.disagreements.push(format!(
                "{input}\n  postgres: {expected}\n  analysis: {actual:?}"
            ));
        }
    }

    pub fn disagree(&mut self, input: &str, what: String) {
        self.disagreements.push(format!("{input}\n  {what}"));
    }

    pub fn finish(self, what_is_left_out: &str) {
        println!(
            "cases: {}, agree: {}, unsupported: {}, {what_is_left_out}: {}, disagree: {}",
            self.cases,
            self.agree,
            self.unsupported,
            self.skipped.values().sum::<usize>(),
            self.disagreements.len()
        );
        println!(
            "agreed on a value: {}, agreed on an error: {:?}, distinct inputs: {}",
            self.values,
            self.agreed_errors,
            self.distinct.len()
        );
        println!("unsupported by reason: {:?}", self.reasons);
        println!("left out by error: {:?}", self.skipped);
        for disagreement in self.disagreements.iter().take(20) {
            println!("{disagreement}");
        }
        assert!(
            self.disagreements.is_empty(),
            "{} disagreements",
            self.disagreements.len()
        );
    }
}
