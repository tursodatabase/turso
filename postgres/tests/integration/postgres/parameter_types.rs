//! Checks the type of a parameter that a statement uses in two clauses. The expected results are
//! from PostgreSQL 18: `parameter_types/generate.py` writes the statements and the results.

use std::num::NonZero;

use turso_core::Value;
use turso_pg::{client_type, Connection, TextType};

use crate::common::TempDatabase;

#[test]
fn a_parameter_gets_the_type_that_postgres_gives_it() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for statement in include_str!("parameter_types/schema.sql").lines() {
        conn.execute(statement).unwrap();
    }

    let mut differences = Vec::new();
    for line in include_str!("parameter_types/pg18.tsv").lines().skip(1) {
        let (statement, expected) = line.split_once('\t').expect("a line has three fields");
        let result = prepare_and_execute(&conn, statement);
        if result != expected {
            differences.push(format!(
                "{statement}\n  expected: {expected}\n  tursopg:  {result}"
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} statements differ:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

/// Returns the type of the parameter, a tab, and `ok` or the SQLSTATE. If prepare fails, returns the
/// SQLSTATE, the message and a tab. This is the format of `pg18.tsv`.
fn prepare_and_execute(conn: &Connection, sql: &str) -> String {
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(error) => return format!("{} {}\t", error.sqlstate, error.message),
    };
    let [parameter] = TextType::of_parameters(&statement)[..] else {
        panic!("the statement has one parameter: {sql}");
    };
    let type_name = client_type(parameter.id.0, conn.inner()).unwrap();
    conn.execute("BEGIN").unwrap();
    let executed = statement
        .bind_at(NonZero::<usize>::MIN, Value::from_text("3"))
        .and_then(|()| statement.run_ignore_rows());
    let result = match executed {
        Ok(()) => "ok".to_string(),
        Err(error) => error.sqlstate.to_string(),
    };
    conn.execute("ROLLBACK").unwrap();
    format!("{}\t{result}", type_name.name())
}
