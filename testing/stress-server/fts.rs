//! The statements of the FTS workload, and the query that checks an FTS
//! index.

use rand::Rng;

use crate::protocol::Check;
use crate::rng::CommandRng;
use crate::sql::{CheckQuery, Profile, Statement};

pub(crate) const TOKENS: &[&str] = &["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];

/// The number of different row IDs that a workload with no bias uses.
const DEFAULT_KEY_SPACE: u32 = 400;

#[derive(Clone, Copy)]
enum Operation {
    Insert,
    Update,
    Delete,
    Optimize,
    Check,
}

pub(crate) fn schema(tables: usize) -> Vec<String> {
    assert!(tables > 0, "FTS workload requires at least one table");
    (0..tables)
        .flat_map(|table| {
            [
                format!("CREATE TABLE IF NOT EXISTS fts_docs_{table}(id INTEGER PRIMARY KEY, body TEXT)"),
                format!("CREATE INDEX IF NOT EXISTS fts_idx_{table} ON fts_docs_{table} USING fts(body)"),
            ]
        })
        .collect()
}

pub(crate) fn random_statement(
    rng: &mut CommandRng,
    tables: usize,
    profile: &Profile,
) -> Statement {
    let table = rng.random_range(0..tables);
    let id = rng.random_range(0..profile.key_space.unwrap_or(DEFAULT_KEY_SPACE));
    // The index changes, so this statement has the share of one type of
    // write statement.
    let optimize = (profile.insert + profile.update + profile.delete) / 3;
    let operation = *rng.choose_weighted(&[
        (Operation::Insert, profile.insert),
        (Operation::Update, profile.update),
        (Operation::Delete, profile.delete),
        (Operation::Optimize, optimize),
        (Operation::Check, profile.read),
    ]);
    Statement::Plain(match operation {
        Operation::Insert => {
            let body = body(rng, profile);
            format!("INSERT OR REPLACE INTO fts_docs_{table} VALUES ({id}, '{body}')")
        }
        Operation::Update => {
            let body = body(rng, profile);
            format!("UPDATE fts_docs_{table} SET body = '{body}' WHERE id = {id}")
        }
        Operation::Delete => format!("DELETE FROM fts_docs_{table} WHERE id = {id}"),
        Operation::Optimize => format!("OPTIMIZE INDEX fts_idx_{table}"),
        Operation::Check => return Statement::Check(check(table, rng.choose::<&str>(TOKENS))),
    })
}

fn body(rng: &mut CommandRng, profile: &Profile) -> String {
    let tokens = if profile.large_values {
        rng.random_range(200..=2000)
    } else {
        rng.random_range(1..=8)
    };
    (0..tokens)
        .map(|_| *rng.choose(TOKENS))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Give the query that compares the FTS index of a table with a scan of the
/// table, for the rows that have `token`. Its row has the number of rows
/// that only the index has, the number of rows that only the scan has, and
/// the number of FTS indexes of the table.
pub(crate) fn check(table: usize, token: &str) -> CheckQuery {
    CheckQuery {
        // The statement has no line break, so that it is one line of the SQL
        // log.
        sql: format!(
            "WITH indexed AS (SELECT id FROM fts_docs_{table} WHERE fts_match(body, '{token}')), \
             scanned AS (SELECT id FROM fts_docs_{table} WHERE (' ' || body || ' ') LIKE '% {token} %') \
             SELECT (SELECT count(*) FROM (SELECT id FROM indexed EXCEPT SELECT id FROM scanned)), \
             (SELECT count(*) FROM (SELECT id FROM scanned EXCEPT SELECT id FROM indexed)), \
             (SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND name = 'fts_idx_{table}')"
        ),
        check: Check::Fts {
            table,
            token: token.to_string(),
        },
    }
}
