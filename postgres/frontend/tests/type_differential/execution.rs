//! End-to-end checks that require execution. These run separately from the prepare oracle.
use crate::type_differential::{expressions, generator, live_pg::LivePg, settings};
use crate::{Connection, DatabaseOpts, OpenFlags};

#[test]
#[ignore = "requires PG_DSN"]
fn executed_argument_types() {
    let pg = LivePg::connect_from_env().expect("PG_DSN must name PostgreSQL 18");
    let (seed, count) = settings();
    let conn = create_fixture(&pg);
    pg.query(expressions::ROW).unwrap();
    conn.execute(expressions::ROW).unwrap();
    let mut rng = generator::Lcg(seed);
    let mut distinct = std::collections::BTreeSet::new();
    let mut failed = 0;
    let mut matched = 0;
    for index in 0..count {
        let case = expressions::generate(&mut rng, index);
        let sql = case.sql();
        let probe = case.probe();
        distinct.insert(sql.clone());
        let (out, arg) = case.reference(&pg);
        let check = || -> Result<(), String> {
            let stmt = conn
                .prepare(&sql)
                .map_err(|e| format!("prepare {} {e}", e.sqlstate))?;
            let ty = stmt.result_type(0).ok_or("missing result type")?;
            let info = stmt
                .get_column_type_info(0)
                .unwrap()
                .and_then(|c| c.dialect_type);
            if ty.id.0 != out || info != Some(ty) {
                return Err(format!("result {ty:?} metadata {info:?}"));
            }
            let mut stmt = conn
                .prepare(&probe)
                .map_err(|e| format!("probe {} {e}", e.sqlstate))?;
            if stmt.result_type(0).map(|ty| ty.id.0) != Some(2206) {
                return Err("pg_typeof must return regtype".into());
            }
            let rows = stmt
                .run_collect_rows()
                .map_err(|e| format!("execution {} {e}", e.sqlstate))?;
            if rows.len() != 1 || rows[0][0].as_int() != Some(i64::from(arg)) {
                return Err(format!("pg_typeof returned {rows:?}"));
            }
            Ok(())
        };
        match check() {
            Ok(()) => matched += 1,
            Err(error) => {
                failed += 1;
                println!("seed={seed} #{index} output={out} argument={arg} {error} | {sql}");
            }
        }
    }
    println!(
        "executed seed={} cases={} distinct={} matched={matched} failed={failed}",
        seed,
        count,
        distinct.len()
    );
    assert_eq!(failed, 0);
}

#[test]
#[ignore = "requires PG_DSN"]
fn create_table_as_keeps_the_result_types() {
    let pg = LivePg::connect_from_env().expect("PG_DSN must name PostgreSQL 18");
    let conn = create_fixture(&pg);
    // The output of the SELECT can be right while a later statement sees
    // a different type. Read the columns back after the schema is stored.
    for (i, query) in [
        "SELECT v, n, c, a FROM src",
        "SELECT v::varchar(8), n::numeric(6,-2), c::text, a::varchar(9)[] FROM src",
        "SELECT * FROM src UNION ALL SELECT * FROM src",
        "SELECT * FROM src UNION ALL SELECT v::varchar(8), n::numeric(8,3), c::char(7), a::varchar(9)[] FROM src",
    ]
    .iter()
    .enumerate()
    {
        let ddl = format!(
            "TABLE copy{i} AS WITH src AS (SELECT 'x'::varchar(3) AS v, 1::numeric(5,2) AS n, \
             'y'::char(2) AS c, ARRAY['a']::varchar(4)[] AS a) {query}"
        );
        pg.query(&format!("CREATE TEMP {ddl}")).unwrap();
        conn.execute(format!("CREATE {ddl}")).unwrap();
        let rows = pg
            .query(&format!(
                "SELECT atttypid, atttypmod FROM pg_attribute \
                 WHERE attrelid='pg_temp.copy{i}'::regclass AND attnum > 0 ORDER BY attnum"
            ))
            .unwrap();
        let stmt = conn.prepare(format!("SELECT * FROM copy{i}")).unwrap();
        assert_eq!(stmt.num_columns(), rows.len(), "{ddl}");
        for (index, row) in rows.iter().enumerate() {
            let ty = stmt.result_type(index).unwrap();
            assert_eq!(
                row.as_slice(),
                [Some(ty.id.0.to_string()), Some(ty.modifier.0.to_string())],
                "{ddl}, column {index}"
            );
        }
    }
}

fn create_fixture(pg: &LivePg) -> Connection {
    let (_io, db) =
        crate::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new()).unwrap();
    let conn = Connection::connect(&db).unwrap();
    pg.query(&format!("CREATE TEMP {}", expressions::TABLE))
        .unwrap();
    conn.execute(format!("CREATE {}", expressions::TABLE))
        .unwrap();
    conn
}
