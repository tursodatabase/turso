//! Checks the frontends of the engine against their spec files, and shows the
//! progress.

use anyhow::{Context, Result};
use spectest::Frontend;
use std::io::{IsTerminal, Write};
use std::path::Path;
use std::process::ExitCode;

const USAGE: &str = "\
Usage: spectest [postgres] [sqlite] [--cases <count>] [--seed <number>]

Checks postgres/postgres.spec on the PostgreSQL frontend and sqlite/sqlite.spec
on the SQLite frontend. With no frontend, it checks the two.

  --cases <count>   The count of generated cases for each property. Default: 200.
  --seed <number>   The seed of the cases. Default: 0.

The exit status is 1 if a property does not hold.";

/// The width of the column of property names.
const NAME_WIDTH: usize = 30;

fn main() -> ExitCode {
    let mut specs = Vec::new();
    let mut cases = 200;
    let mut seed = 0;
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        let number = match argument.as_str() {
            "postgres" => {
                specs.push(("postgres/postgres.spec", Frontend::Postgres));
                continue;
            }
            "sqlite" => {
                specs.push(("sqlite/sqlite.spec", Frontend::Sqlite));
                continue;
            }
            "--cases" | "--seed" => arguments.next().and_then(|value| value.parse::<u64>().ok()),
            _ => None,
        };
        let Some(number) = number else {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        };
        if argument == "--cases" {
            cases = number as usize;
        } else {
            seed = number;
        }
    }
    if specs.is_empty() {
        specs = vec![
            ("postgres/postgres.spec", Frontend::Postgres),
            ("sqlite/sqlite.spec", Frontend::Sqlite),
        ];
    }
    let mut holds = true;
    for (path, frontend) in specs {
        match check(path, frontend, cases, seed) {
            Ok(spec_holds) => holds &= spec_holds,
            Err(error) => {
                eprintln!("{path}: {error:#}");
                return ExitCode::from(2);
            }
        }
    }
    if holds {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Checks the spec file at `path`, which is relative to the root of the
/// workspace, and prints a line for each property and a report for each
/// property that does not hold. Returns whether all properties hold.
fn check(path: &str, frontend: Frontend, cases: usize, seed: u64) -> Result<bool> {
    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path);
    let spec = std::fs::read_to_string(&file)
        .with_context(|| format!("cannot read {}", file.display()))?;
    println!("{path}: {cases} cases for each property, seed {seed}\n");
    // A terminal shows the count of cases that ran and replaces it with the
    // result. Other outputs get only the result.
    let terminal = std::io::stdout().is_terminal();
    let outcomes = spectest::check(&spec, frontend, cases, seed, &mut |name, ran, failures| {
        let failed = if failures == 0 {
            String::new()
        } else {
            format!(", does not hold for {failures}")
        };
        if terminal {
            print!("\r\x1b[K  {name:NAME_WIDTH$}  {ran} of {cases} cases{failed}");
            std::io::stdout().flush().expect("stdout is open");
        }
        if ran == cases {
            let result = if failures == 0 {
                "holds".to_string()
            } else {
                format!("does not hold for {failures} of {cases} cases")
            };
            let start = if terminal { "\r\x1b[K" } else { "" };
            println!("{start}  {name:NAME_WIDTH$}  {result}");
        }
    })?;
    let reports: Vec<&String> = outcomes
        .iter()
        .filter_map(|outcome| outcome.smallest_failure.as_ref())
        .collect();
    for report in &reports {
        println!("\n{report}");
    }
    match reports.len() {
        0 => println!("\nAll {} properties hold.\n", outcomes.len()),
        1 => println!("1 of {} properties does not hold.\n", outcomes.len()),
        count => println!("{count} of {} properties do not hold.\n", outcomes.len()),
    }
    Ok(reports.is_empty())
}
