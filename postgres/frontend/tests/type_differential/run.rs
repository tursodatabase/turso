use std::collections::BTreeMap;
use turso_pg_parser::pg_query;

use crate::live_pg::ServerError;

/// tursopg's answer for the result column of a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// The PostgreSQL type that tursopg gives the column.
    Type(String),
    /// tursopg gives the column no PostgreSQL type. Holds its type name.
    NoType(String),
    /// The error of the statement.
    Error(String),
    /// The PostgreSQL typer can't type the statement. Holds the reason.
    Refused(String),
}

pub enum Expected {
    Value(String),
    Error(ServerError),
    Skip(String),
}

/// pg_query's grammar differs from the server's: it accepts some parameters the
/// server rejects, and fails at a different token for others. Statements where
/// they differ are skipped.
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
    same_type: usize,
    both_fail: usize,
    distinct: std::collections::BTreeSet<String>,
    skipped: BTreeMap<String, usize>,
    wrong_types: Vec<String>,
    gaps: Vec<String>,
    kinds: BTreeMap<&'static str, usize>,
    refused: BTreeMap<String, usize>,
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
             cargo test -p turso_pg --test {test} -- --nocapture",
            u8::from(wrong_args)
        );
        Run {
            seed,
            cases,
            wrong_args,
            same_type: 0,
            both_fail: 0,
            distinct: std::collections::BTreeSet::new(),
            skipped: BTreeMap::new(),
            wrong_types: Vec::new(),
            gaps: Vec::new(),
            kinds: BTreeMap::new(),
            refused: BTreeMap::new(),
        }
    }

    /// Compares PostgreSQL's answer with tursopg's. Both failing counts as
    /// agreement; the SQLSTATEs are not compared. A refusal of the typer is
    /// counted by its reason, also where PostgreSQL fails, because the typer
    /// doesn't raise PostgreSQL's error. A PostgreSQL type that tursopg gives
    /// and PostgreSQL does not is a wrong type. Any other difference is a gap
    /// of tursopg.
    pub fn compare(&mut self, input: &str, expected: Expected, actual: Answer) {
        self.distinct.insert(input.to_string());
        let gap = match (&expected, &actual) {
            (Expected::Skip(why), _) => {
                *self.skipped.entry(why.clone()).or_insert(0) += 1;
                return;
            }
            (_, Answer::Refused(reason)) => {
                *self.refused.entry(reason.clone()).or_insert(0) += 1;
                return;
            }
            (Expected::Value(expected), Answer::Type(actual)) if expected == actual => {
                self.same_type += 1;
                return;
            }
            (Expected::Error(_), Answer::Error(_)) => {
                self.both_fail += 1;
                return;
            }
            (Expected::Value(_) | Expected::Error(_), Answer::Type(_)) => None,
            (Expected::Value(_), Answer::NoType(_)) => Some("tursopg has no PostgreSQL type"),
            (Expected::Value(_), Answer::Error(_)) => Some("only tursopg fails"),
            (Expected::Error(_), Answer::NoType(_)) => Some("only PostgreSQL fails"),
        };
        let expected = match expected {
            Expected::Value(value) => format!("{value:?}"),
            Expected::Error(error) => format!("error {}: {}", error.sqlstate, error.message),
            Expected::Skip(_) => unreachable!("a skipped case is not compared"),
        };
        let report = format!("{input}\n  postgres: {expected}\n  tursopg:  {actual:?}");
        match gap {
            Some(kind) => {
                *self.kinds.entry(kind).or_insert(0) += 1;
                self.gaps.push(report);
            }
            None => self.wrong_types.push(report),
        }
    }

    pub fn finish(self) {
        println!(
            "cases: {}, same type: {}, both fail: {}, refused: {}, left out: {}, gaps: {}, \
             wrong types: {}",
            self.cases,
            self.same_type,
            self.both_fail,
            self.refused.values().sum::<usize>(),
            self.skipped.values().sum::<usize>(),
            self.gaps.len(),
            self.wrong_types.len()
        );
        println!("distinct inputs: {}", self.distinct.len());
        println!("gaps by kind: {:?}", self.kinds);
        let mut by_kind: BTreeMap<&str, usize> = BTreeMap::new();
        for (reason, count) in &self.refused {
            let kind = reason.split([' ', '(', '{']).next().unwrap_or(reason);
            *by_kind.entry(kind).or_insert(0) += count;
        }
        println!("refused by kind: {by_kind:?}");
        let mut reasons: Vec<_> = self.refused.iter().collect();
        reasons.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
        for (reason, count) in reasons.iter().take(20) {
            println!("refused {count}: {reason}");
        }
        println!("left out by reason: {:?}", self.skipped);
        let show: usize = std::env::var("SHOW_GAPS")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(20);
        for gap in self.gaps.iter().take(show) {
            println!("{gap}");
        }
        for wrong in &self.wrong_types {
            println!("wrong type: {wrong}");
        }
        assert!(
            self.wrong_types.is_empty(),
            "{} wrong types",
            self.wrong_types.len()
        );
    }
}
