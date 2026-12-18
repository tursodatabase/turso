//! Differential fuzzer for the text input and output of arrays. It writes arrays into columns in
//! several ways, damages the array text a little, and compares what PostgreSQL and embedded
//! tursopg answer: whether they accept the value, the SQLSTATE of a refusal, the text they print
//! for the stored array, and each element they read back. PostgreSQL is the judge, so no
//! expected value is written here. A divergence is fixed with a deterministic test in pg-sqltests.
//!
//! The test skips when PG_DSN is not set:
//!
//!   ./postgres/conformance/with-postgres.sh \
//!       cargo test -p turso_pg_server --test array_text_differential -- --nocapture
//!
//! SEED=<n> GEN_CASES=<n> reproduces a run. Each case writes one array of text, integer or
//! boolean elements in three ways: the constructor `ARRAY[...]`, a string literal that PostgreSQL
//! would print, and a string literal in a form PostgreSQL reads but does not print (random
//! quoting, backslash escapes, white space, any case of NULL). A fourth and fifth way are those
//! literals with one to three characters inserted, deleted, swapped or repeated.

mod common;

use common::{pick, pick_seed, Answer, Lcg, Postgres, Turso};
use std::collections::BTreeMap;
use turso_pg_client::ConnParams;

const ELEMENTS: &[&str] = &[
    "a", "b", "x y", " lead", "trail ", "", "NULL", "null", "Null", "\"", "\\", "{", "}", ",",
    "a,b", "{a}", "x\\y", "\"q\"", "é", "日本", "\n", "\t", "\r", "\u{b}", "\u{c}", "\\n", "\\\\",
    "'", "a\"b", "{{", "}}", "  ", "1", "1.0", "007", "1e2", "+5", ".5", "-0", "true", "$q$",
    "\\N", "\\x41", "\\日", "😀", "\u{a0}", "a\u{a0}", "\u{3000}",
];

const DAMAGE: &[&str] = &[
    " ", "\u{a0}", "\u{3000}", "\u{2003}", "\u{85}", "\u{b}", "\u{c}", "\t", "\n", "\r", "\"",
    "\\", "{", "}", ",", "a", "1", "N", "U", "L", "'", "é", "[", "]", "=", ":", "-", "+", ".",
];

/// `s` as a PostgreSQL string literal that reads back as `s`.
fn quoted(s: &str) -> String {
    let mut out = String::from("E'");
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            '\u{b}' | '\u{c}' => out.push_str(&format!("\\{:03o}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

fn dollar_quoted(s: &str) -> String {
    format!("$lit${s}$lit$")
}

type Element = Option<String>;

fn random_elements(r: &mut Lcg) -> Vec<Element> {
    let count = 1 + r.below(4);
    (0..count)
        .map(|_| {
            if r.one_in(8) {
                None
            } else if r.one_in(2) {
                Some(pick(r, ELEMENTS).to_string())
            } else {
                let parts = 1 + r.below(3);
                Some((0..parts).map(|_| pick(r, ELEMENTS)).collect())
            }
        })
        .collect()
}

fn constructor(elements: &[Element]) -> String {
    let items: Vec<String> = elements
        .iter()
        .map(|e| e.as_deref().map_or("NULL".to_string(), quoted))
        .collect();
    format!("ARRAY[{}]", items.join(","))
}

/// A literal in a form that PostgreSQL reads but does not print.
fn free_literal(r: &mut Lcg, elements: &[Element]) -> String {
    let pad = |r: &mut Lcg| pick(r, &["", "", " ", "  ", "\t"]);
    let mut parts = Vec::new();
    for element in elements {
        let Some(text) = element else {
            parts.push(pick(r, &["NULL", "null", "Null", "nUlL"]).to_string());
            continue;
        };
        let quote = text.is_empty() || text.eq_ignore_ascii_case("null") || r.one_in(2);
        let mut body = String::new();
        for c in text.chars() {
            let special = matches!(c, '"' | ',' | '\\' | '{' | '}') || c.is_ascii_whitespace();
            let escape = if quote {
                matches!(c, '"' | '\\') || r.one_in(10)
            } else {
                special || r.one_in(10)
            };
            if escape {
                body.push('\\');
            }
            body.push(c);
        }
        if quote {
            body = format!("\"{body}\"");
        }
        parts.push(format!("{}{body}{}", pad(r), pad(r)));
    }
    format!("{{{}}}", parts.join(","))
}

fn damaged(r: &mut Lcg, text: &str) -> String {
    let mut chars: Vec<char> = text.chars().collect();
    for _ in 0..[1, 1, 1, 2, 3][r.below(5)] {
        let at = r.below(chars.len() + 1);
        let last = chars.len().saturating_sub(1);
        match r.below(5) {
            0 | 1 => chars.insert(at, pick(r, DAMAGE).chars().next().unwrap()),
            2 if !chars.is_empty() => {
                chars.remove(at.min(last));
            }
            3 if chars.len() > 1 => {
                let other = r.below(chars.len());
                chars.swap(other, at.min(last));
            }
            4 if !chars.is_empty() => {
                let c = chars[at.min(last)];
                chars.insert(at.min(last), c);
            }
            _ => {}
        }
    }
    chars.into_iter().collect()
}

fn two_dimensional(r: &mut Lcg) -> String {
    let rows = 1 + r.below(3);
    let columns = 1 + r.below(3);
    let cell = |r: &mut Lcg| {
        pick(
            r,
            &[
                "1", "22", "a", "b c", "\"x,y\"", "NULL", "\"\"", "\u{a0}", "é",
            ],
        )
    };
    let rows: Vec<String> = (0..rows)
        .map(|_| {
            let cells: Vec<&str> = (0..columns).map(|_| cell(r)).collect();
            format!("{{{}}}", cells.join(","))
        })
        .collect();
    format!("{{{}}}", rows.join(","))
}

/// A literal of five to eight dimensions, with or without bounds in front: PostgreSQL stops at
/// six, with 54000, wherever the seventh brace or bound is.
fn deep(r: &mut Lcg) -> String {
    let levels = 5 + r.below(4);
    let leaf = pick(r, &["1", "a", "NULL", "\"b c\""]);
    let mut text = format!("{}{leaf}{}", "{".repeat(levels), "}".repeat(levels));
    if r.one_in(2) {
        let bounds = (levels + r.below(3)).saturating_sub(1).max(1);
        text = format!("{}={text}", "[1:1]".repeat(bounds));
    }
    text
}

struct Case {
    column_type: &'static str,
    insert_value: String,
    element_count: usize,
}

fn cases(r: &mut Lcg, count: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    for _ in 0..count {
        let elements = random_elements(r);
        let literal = free_literal(r, &elements);
        let element_count = elements.len();
        cases.push(Case {
            column_type: "text[]",
            insert_value: constructor(&elements),
            element_count,
        });
        cases.push(Case {
            column_type: "text[]",
            insert_value: dollar_quoted(&literal),
            element_count,
        });
        cases.push(Case {
            column_type: "text[]",
            insert_value: dollar_quoted(&damaged(r, &literal)),
            element_count,
        });
        if r.one_in(4) {
            cases.push(Case {
                column_type: "text[][]",
                insert_value: dollar_quoted(&two_dimensional(r)),
                element_count: 0,
            });
            let literal = two_dimensional(r);
            let two = damaged(r, &literal);
            cases.push(Case {
                column_type: "text[][]",
                insert_value: dollar_quoted(&two),
                element_count: 0,
            });
        }
        if r.one_in(4) {
            let literal = deep(r);
            cases.push(Case {
                column_type: "text[]",
                insert_value: dollar_quoted(&literal),
                element_count: 0,
            });
            cases.push(Case {
                column_type: "text[]",
                insert_value: dollar_quoted(&damaged(r, &literal)),
                element_count: 0,
            });
        }
        if r.one_in(4) {
            let numbers: Vec<String> = (0..1 + r.below(4))
                .map(|_| (r.below(5000) as i64 - 50).to_string())
                .collect();
            let numbers = format!("{{{}}}", numbers.join(","));
            cases.push(Case {
                column_type: "int[]",
                insert_value: dollar_quoted(&damaged(r, &numbers)),
                element_count: 0,
            });
        }
    }
    cases
}

/// The statements that write one case and read it back: the stored array as text, and each element.
fn script(case: &Case) -> Vec<String> {
    let mut statements = vec![
        "DELETE FROM m".to_string(),
        format!("INSERT INTO m VALUES ({})", case.insert_value),
        "SELECT a FROM m".to_string(),
    ];
    for index in 1..=case.element_count {
        statements.push(format!("SELECT a[{index}] FROM m"));
    }
    statements.push("SELECT array_length(a, 1) FROM m".to_string());
    statements
}

fn run_script(statements: &[String], mut run: impl FnMut(&str) -> Answer) -> Vec<Answer> {
    let mut answers = Vec::new();
    for statement in statements {
        let answer = run(statement);
        let failed = matches!(answer, Answer::Error { .. });
        answers.push(answer);
        if failed && statement.starts_with("INSERT") {
            break;
        }
    }
    answers
}

fn describe(answers: &[Answer]) -> String {
    answers
        .iter()
        .map(|answer| match answer {
            Answer::Rows(rows) => format!("{rows:?}"),
            Answer::Error { sqlstate, message } => format!("error {sqlstate} ({message})"),
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

fn same(pg: &[Answer], turso: &[Answer]) -> bool {
    pg.len() == turso.len()
        && pg.iter().zip(turso).all(|(p, t)| match (p, t) {
            (Answer::Error { sqlstate: a, .. }, Answer::Error { sqlstate: b, .. }) => a == b,
            _ => p == t,
        })
}

#[test]
fn array_text_differential_sweep() {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN not set; skipping differential array text sweep");
        return;
    };
    let seed = pick_seed();
    let count: usize = match std::env::var("GEN_CASES") {
        Ok(count) => count.parse().expect("GEN_CASES must be a number"),
        Err(_) => 64,
    };
    println!("seed: {seed}");
    println!(
        "rerun: SEED={seed} GEN_CASES={count} ./postgres/conformance/with-postgres.sh \
         cargo test -p turso_pg_server --test array_text_differential -- --nocapture"
    );

    let mut params = ConnParams::parse(&dsn).unwrap();
    let mut admin = Postgres::connect(&params);
    admin.run("DROP DATABASE IF EXISTS array_text_sweep");
    if let Answer::Error { message, .. } = admin.run("CREATE DATABASE array_text_sweep") {
        panic!("could not create sweep database: {message}");
    }
    params.database = "array_text_sweep".to_string();
    let mut pg = Postgres::connect(&params);
    let mut turso = Turso::open();

    let mut r = Lcg(seed);
    let mut agree = 0;
    let mut divergences: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut current_type = "";
    for case in cases(&mut r, count) {
        if case.column_type != current_type {
            for sql in [
                "DROP TABLE IF EXISTS m".to_string(),
                format!("CREATE TABLE m (a {})", case.column_type),
            ] {
                pg.run(&sql);
                turso.run(&sql);
            }
            current_type = case.column_type;
        }
        let statements = script(&case);
        let pg_answers = run_script(&statements, |sql| pg.run(sql));
        let turso_answers = run_script(&statements, |sql| turso.run(sql));
        if same(&pg_answers, &turso_answers) {
            agree += 1;
            continue;
        }
        let kind = match (pg_answers.get(1), turso_answers.get(1)) {
            (Some(p), Some(t)) if p.code() != t.code() => {
                format!(
                    "{} {} -> {} (postgres -> tursopg)",
                    case.column_type,
                    p.code(),
                    t.code()
                )
            }
            _ => format!("{} printed or read back differently", case.column_type),
        };
        divergences.entry(kind).or_default().push(format!(
            "INSERT {}\n        postgres: {}\n        tursopg:  {}",
            case.insert_value,
            describe(&pg_answers),
            describe(&turso_answers)
        ));
    }

    println!("\n{agree} cases agree");
    if divergences.is_empty() {
        return;
    }
    let mut groups: Vec<_> = divergences.iter().collect();
    groups.sort_by_key(|(_, examples)| std::cmp::Reverse(examples.len()));
    for (kind, examples) in &groups {
        println!("\n{} x {kind}", examples.len());
        for example in examples.iter().take(3) {
            println!("    {example}");
        }
    }
    panic!(
        "{} divergence(s) from PostgreSQL in {} group(s); rerun with SEED={seed} GEN_CASES={count}. \
         Fix the root cause and pin it with a test in pg-sqltests.",
        divergences.values().map(Vec::len).sum::<usize>(),
        groups.len()
    );
}
