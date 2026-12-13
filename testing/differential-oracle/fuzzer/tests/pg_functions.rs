//! Every function that the PostgreSQL dialect generates exists in tursopg.
//!
//! The PostgreSQL mode compares tursopg with PostgreSQL. A function that
//! tursopg does not have makes every statement that calls it fail with 42883
//! on tursopg only, so the run stops on a known missing feature instead of
//! finding bugs. Such functions are marked with a known gap, and are not
//! generated while the gap is avoided. This test runs every function that is
//! generated with all gaps avoided on tursopg in-process, and needs no
//! server.

use differential_fuzzer::pg::{Engine, Outcome, TursoEngine};
use sql_gen::functions::{PG_AGGREGATE_FUNCTIONS, PG_SCALAR_FUNCTIONS, PgParam};
use sql_gen::{DataType, Dialect, Policy};

#[test]
fn tursopg_has_every_generated_function() {
    let policy = Policy::default().with_dialect(Dialect::Postgres);
    let mut turso = TursoEngine::open().expect("open tursopg");
    let mut missing = Vec::new();
    for function in PG_SCALAR_FUNCTIONS
        .iter()
        .filter(|function| function.generated_by(&policy))
    {
        for result_type in function.returns {
            let args: Vec<String> = function
                .params
                .iter()
                .map(|param| match param {
                    PgParam::Result => sample(*result_type),
                    PgParam::Of(data_type) => sample(*data_type),
                    PgParam::IntegerIn { min, .. } => min.to_string(),
                })
                .collect();
            let sql = format!("SELECT {}({})", function.name, args.join(", "));
            check(&mut turso, &sql, &mut missing);
        }
    }
    for aggregate in PG_AGGREGATE_FUNCTIONS
        .iter()
        .filter(|aggregate| aggregate.generated_by(&policy))
    {
        for arg_type in aggregate.accepts {
            let extra = if aggregate.name == "string_agg" {
                ", ','"
            } else {
                ""
            };
            let sql = format!(
                "SELECT {}(x{extra}) FROM (VALUES ({1}), ({1})) AS v(x)",
                aggregate.name,
                sample(*arg_type)
            );
            check(&mut turso, &sql, &mut missing);
        }
    }
    assert!(
        missing.is_empty(),
        "tursopg rejects functions that the PostgreSQL dialect generates:\n{}",
        missing.join("\n")
    );
}

fn check(turso: &mut TursoEngine, sql: &str, missing: &mut Vec<String>) {
    let result = turso.run(sql).expect("tursopg runs the statement");
    if let Outcome::Error { sqlstate, message } = result.outcome {
        missing.push(format!("{sql}: {sqlstate} {message}"));
    }
}

/// A literal of `data_type`, written as the PostgreSQL dialect writes one.
fn sample(data_type: DataType) -> String {
    match data_type {
        DataType::Integer => "7".to_string(),
        DataType::Numeric => "2.5".to_string(),
        DataType::Real => "CAST(2.5 AS double precision)".to_string(),
        DataType::Text => "'abc'".to_string(),
        DataType::Boolean => "TRUE".to_string(),
        DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => {
            panic!("the PostgreSQL dialect does not generate {data_type:?}")
        }
    }
}
