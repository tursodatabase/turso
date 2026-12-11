//! Compares the type of the result column of generated `SELECT <expression>`
//! statements in tursopg with the type in PostgreSQL. Runs when PG_DSN names
//! a PostgreSQL server.

mod generator;
mod live_pg;
mod run;

use generator::Generator;
use live_pg::LivePg;
use run::{skip_where_the_parser_differs, Answer, Expected, Run};
use turso_pg::{Connection, DatabaseOpts, OpenFlags, TypingMode};

#[test]
fn result_column_types_agree_with_postgres() {
    let Some(pg) = LivePg::connect_from_env() else {
        eprintln!("PG_DSN is not set; skipping");
        return;
    };
    pg.query("SET statement_timeout = '2s'")
        .expect("the timeout is set");
    let mut run = Run::from_env("type_differential");
    let mut generator = Generator::new(run.seed, run.wrong_args, true);
    // Strict typing refuses what the typer can't type, so every PostgreSQL
    // type that tursopg gives comes from the typer.
    let (_io, db) = turso_pg::open_database_with_typing(
        ":memory:",
        None,
        OpenFlags::default(),
        DatabaseOpts::new(),
        TypingMode::Strict,
    )
    .expect("the database opens");
    let tursopg = Connection::connect(&db).expect("the connection opens");
    // Both databases get the same table, so it has only the column types that
    // tursopg can create.
    let dropped = generator.retain_columns(|sql_type| {
        let created = tursopg.execute(format!("CREATE TABLE probe (x {sql_type})"));
        if created.is_ok() {
            tursopg
                .execute("DROP TABLE probe")
                .expect("the probe table is dropped");
        }
        created.is_ok()
    });
    println!("column types that tursopg can't create: {dropped:?}");
    pg.query(&generator.create_table_sql(true))
        .expect("the table is created");
    (generator.row_type, generator.row_array_type) = live_pg::row_types_of_table(&pg);
    tursopg
        .execute(generator.create_table_sql(false))
        .expect("tursopg creates the table");
    for _ in 0..run.cases {
        generator.wrong_args = run.wrong_args && generator.r.one_in(3);
        let case = generator.begin_case(true);
        let expression = generator.expression();
        let select = format!("SELECT {expression} AS c{} LIMIT 1", case.from);
        let expected = skip_where_the_parser_differs(&select, ask_postgres(&pg, &select));
        run.compare(&expression, expected, ask_tursopg(&tursopg, &pg, &select));
    }
    run.finish();
}

/// The type of the result column of `select` in PostgreSQL, as its oid and
/// name. The statement is prepared, not run, so the type is the one that a
/// client sees.
fn ask_postgres(pg: &LivePg, select: &str) -> Expected {
    if let Err(error) = pg.query(&format!("PREPARE type_columns AS {select}")) {
        return Expected::Error(error);
    }
    let rows = pg
        .query(
            "SELECT result_types[1]::oid, format_type(result_types[1]::oid, NULL) \
             FROM pg_prepared_statements WHERE name = 'type_columns'",
        )
        .expect("the statement is prepared");
    pg.query("DEALLOCATE type_columns")
        .expect("the statement is prepared");
    let field = |index: usize| rows[0][index].clone().unwrap_or_default();
    Expected::Value(format!("{} {}", field(0), field(1)))
}

/// The type of the result column of `select` in tursopg, as its oid and the
/// name that PostgreSQL gives that oid. A column without a dialect type has
/// no PostgreSQL type, whatever its type name is.
fn ask_tursopg(tursopg: &Connection, pg: &LivePg, select: &str) -> Answer {
    let statement = match tursopg.prepare(select) {
        Ok(statement) => statement,
        Err(error) => return answer_of_error(error.to_string()),
    };
    let info = match statement.get_column_type_info(0) {
        Ok(info) => info,
        Err(error) => return Answer::Error(error.to_string()),
    };
    let Some(ty) = info.as_ref().and_then(|info| info.dialect_type) else {
        let name = info.map_or_else(|| "none".to_string(), |info| info.declared_name);
        return Answer::NoType(name);
    };
    let oid = i64::from(ty.id.0);
    let name = pg
        .format_type(oid)
        .expect("PostgreSQL names every pg_type oid");
    Answer::Type(format!("{oid} {name}"))
}

/// The answer for a statement that fails with `message`: a refusal of the
/// typer, with its reason, or another error.
fn answer_of_error(message: String) -> Answer {
    let refusal = message
        .split_once("that the PostgreSQL typer can't type (")
        .and_then(|(_, rest)| rest.rsplit_once(") is not supported"));
    match refusal {
        Some((reason, _)) => Answer::Refused(reason.to_string()),
        None => Answer::Error(message),
    }
}
