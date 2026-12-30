//! Checks SQL queries against their meaning in relational algebra.
//!
//! A spec file has properties. A property gives a query and an expression in
//! relational algebra that has the same rows:
//!
//! ```text
//! prop where(t: relation, p: predicate(t)) {
//!     SELECT * FROM t WHERE p
//!     ==
//!     t | where p
//! }
//! ```
//!
//! The parameters say what the property holds for. For each case, [`check`]
//! generates a value for each parameter:
//!
//! - `relation`: a table that has the name of the parameter, with rows. The
//!   table can have a primary key and indexes.
//! - `predicate(t, ...)`: an expression over the columns of the named
//!   relations. It can have an EXISTS subquery that reads a relation of the
//!   property. It replaces the name of the parameter in the query.
//!
//! [`check`] runs the query on a frontend of the engine and evaluates the
//! expression with the interpreter of this crate. The interpreter shares no
//! code with the engine. The two results must have the same rows. Their order
//! is not compared.
//!
//! An expression has these operators. The first binds the weakest:
//!
//! - `r | where p`: the rows of `r` for which the predicate `p` is true.
//! - `l | antijoin r on p`: the rows of `l` for which `p` is true with no row
//!   of `r`.
//! - `l + r`: the rows of `l` and the rows of `r`.
//! - `l * r`: each row of `l` with each row of `r`.
//! - `nulls(r)`: one row with NULL in each column of `r`.
//!
//! A line `let name = expression` before the expression gives a name to a
//! part of it.
//!
//! Each frontend has its spec file: `postgres/postgres.spec` and
//! `sqlite/sqlite.spec`.
//! The `spectest` program checks them:
//!
//! ```text
//! cargo run -p spectest                         # the two spec files
//! cargo run -p spectest -- postgres             # only postgres/postgres.spec
//! cargo run -p spectest -- sqlite --cases 2000 --seed 7
//! ```

mod algebra;
mod engine;
mod generate;
mod spec;

use anyhow::Result;
use query_result_oracle::{ResultSet, Value, diff_result_sets};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

/// The frontend of the engine that runs the queries of a spec.
#[derive(Clone, Copy)]
pub enum Frontend {
    Postgres,
    Sqlite,
}

/// What the check of one property found.
pub struct Outcome {
    /// The name of the property.
    pub name: String,
    /// The count of cases for which the property does not hold.
    pub failures: usize,
    /// The report of the smallest case for which the property does not hold.
    /// It shows the case as a test of a .sqltest file, and how the rows of
    /// the engine differ from the rows of the algebra.
    pub smallest_failure: Option<String>,
}

/// Checks each property of `spec` on `cases` generated cases, which run on
/// `frontend`, and returns what it found for each property. The same `seed`
/// gives the same cases.
///
/// After each case, the function calls `progress` with the name of the
/// property, the count of its cases that ran, and the count of them for which
/// the property does not hold.
pub fn check(
    spec: &str,
    frontend: Frontend,
    cases: usize,
    seed: u64,
    progress: &mut dyn FnMut(&str, usize, usize),
) -> Result<Vec<Outcome>> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    // One database for all cases: to open a database takes much longer than
    // to run a case.
    let engine = engine::Engine::open(frontend)?;
    let mut outcomes = Vec::new();
    for prop in spec::parse(spec)? {
        let mut failures = 0;
        let mut smallest_failure: Option<String> = None;
        for number in 0..cases {
            let case = generate::case(&prop, &mut rng);
            let setup = case.setup();
            let query = case.instantiate(&prop.sql);
            let expected = algebra::evaluate(&prop.algebra, &case);
            let difference = match engine.run(&setup, &query, &case.teardown())? {
                Ok(actual) => {
                    let diff = diff_result_sets(&expected, &actual);
                    (!diff.is_empty()).then(|| diff.describe("the algebra", "the engine", 20))
                }
                Err(error) => Some(format!("the engine returned an error: {error}")),
            };
            if let Some(difference) = difference {
                failures += 1;
                let report = format!(
                    "prop {} does not hold for case {number} of seed {seed}\n\n{}\n{difference}\n",
                    prop.name,
                    sqltest(&prop.name, &setup, &query, &expected),
                );
                if smallest_failure
                    .as_ref()
                    .is_none_or(|smallest| report.len() < smallest.len())
                {
                    smallest_failure = Some(report);
                }
            }
            progress(&prop.name, number + 1, failures);
        }
        outcomes.push(Outcome {
            name: prop.name,
            failures,
            smallest_failure,
        });
    }
    Ok(outcomes)
}

/// The case as a test of a .sqltest file. The test expects the rows of the
/// algebra expression.
fn sqltest(name: &str, setup: &[String], query: &str, expected: &ResultSet) -> String {
    let mut test = format!("test {name} {{\n");
    for statement in setup.iter().map(String::as_str).chain([query]) {
        test.push_str(&format!("    {statement};\n"));
    }
    test.push_str("}\nexpect unordered {\n");
    for row in expected.rows() {
        let values: Vec<String> = row
            .0
            .iter()
            .map(|value| match value {
                Value::Integer(integer) => integer.to_string(),
                _ => String::new(),
            })
            .collect();
        test.push_str(&format!("    {}\n", values.join("|")));
    }
    test.push_str("}\n");
    test
}
