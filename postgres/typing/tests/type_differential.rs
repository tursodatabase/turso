mod support;

use support::generator::Generator;
use support::run::{skip_where_the_parser_differs, Expected, Run};
use support::LivePg;
use turso_pg_typing::{type_of, Answer, BuiltinCatalog, Error, TranslatedTypeNames};

fn ask_postgres(pg: &LivePg, expression: &str, from: &str) -> (Expected, bool) {
    let (expected, from_a_view) = ask_server(pg, expression, from);
    let select = format!("SELECT pg_typeof({expression})::text{from} LIMIT 1");
    (
        skip_where_the_parser_differs(&select, expected),
        from_a_view,
    )
}

fn ask_server(pg: &LivePg, expression: &str, from: &str) -> (Expected, bool) {
    let prepare =
        format!("PREPARE type_probe AS SELECT pg_typeof({expression})::text{from} LIMIT 1");
    if let Err(error) = pg.query(&prepare) {
        return (Expected::Error(error), false);
    }
    let answer = pg.query("EXECUTE type_probe");
    pg.query("DEALLOCATE type_probe")
        .expect("the probe is prepared");
    match answer {
        Ok(rows) if !rows.is_empty() => (
            Expected::Value(rows[0][0].clone().unwrap_or_default()),
            false,
        ),
        Ok(_) | Err(_) => (type_from_a_prepared_statement(pg, expression, from), true),
    }
}

/// The type of an expression that cannot run, or has parameters: it was analyzed, so a statement
/// that selects it has a column of its type, and the server says which in `pg_prepared_statements`.
/// An expression of type unknown that is not a literal fails that statement, and counts as text.
fn type_from_a_prepared_statement(pg: &LivePg, expression: &str, from: &str) -> Expected {
    let prepare = format!("PREPARE type_columns AS SELECT {expression} AS c{from}");
    if let Err(error) = pg.query(&prepare) {
        if error.sqlstate == "XX000"
            && error.message == "failed to find conversion function from unknown to text"
        {
            return Expected::Value("text".to_string());
        }
        return Expected::Error(error);
    }
    let rows = pg
        .query(
            "SELECT format_type(result_types[1]::oid, NULL) FROM pg_prepared_statements \
             WHERE name = 'type_columns'",
        )
        .expect("the statement is prepared");
    pg.query("DEALLOCATE type_columns")
        .expect("the statement is prepared");
    Expected::Value(rows[0][0].clone().unwrap_or_default())
}

/// A syntax error quotes the text from the token to the end of the statement, and the statement
/// of the server has the cast and the `FROM` clause of the probe after the expression. The
/// comparison stops at the quote.
fn without_the_tail(answer: Answer<String>) -> Answer<String> {
    match answer {
        Answer::Error(Error::Failed {
            sqlstate: "42601",
            message,
            hint,
            detail,
        }) => Answer::Error(Error::Failed {
            sqlstate: "42601",
            message: cut_at_the_quote(&message),
            hint,
            detail,
        }),
        other => other,
    }
}

fn without_the_tail_expected(expected: Expected) -> Expected {
    match expected {
        Expected::Error(mut error) if error.sqlstate == "42601" => {
            error.message = cut_at_the_quote(&error.message);
            Expected::Error(error)
        }
        other => other,
    }
}

fn cut_at_the_quote(message: &str) -> String {
    match message.split_once(" at or near \"") {
        Some((head, _)) => head.to_string(),
        None => message.to_string(),
    }
}

#[test]
fn pg_typeof_agrees_with_postgres() {
    let Some(pg) = LivePg::connect_from_env() else {
        eprintln!("PG_DSN is not set; skipping");
        return;
    };
    pg.query("SET statement_timeout = '2s'")
        .expect("the timeout is set");
    let mut run = Run::from_env("type_differential");
    let mut generator = Generator::new(run.seed, run.wrong_args, true);
    pg.query(&generator.create_table_sql())
        .expect("the table is created");
    (generator.row_type, generator.row_array_type) = support::row_types_of_table(&pg);
    pg.query("INSERT INTO ty DEFAULT VALUES")
        .expect("the row is inserted");
    let catalog = BuiltinCatalog::get();
    for _ in 0..run.cases {
        generator.wrong_args = run.wrong_args && generator.r.one_in(3);
        let case = generator.begin_case(true);
        let expression = generator.expression();
        let (expected, from_a_view) = ask_postgres(&pg, &expression, &case.from);
        let mut actual = without_the_tail(type_of(
            &expression,
            case.relations,
            &[],
            catalog,
            &TranslatedTypeNames::new(catalog),
            &pg,
        ));
        let expected = without_the_tail_expected(expected);
        if from_a_view && actual == Answer::Value("unknown".to_string()) {
            actual = Answer::Value("text".to_string());
        }
        run.compare(&expression, expected, actual);
    }
    run.finish("left out");
}
