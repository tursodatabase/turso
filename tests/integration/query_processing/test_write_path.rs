use crate::assertions::{AssertProgram, AssertQueryPlan, NULL};
use crate::common::{
    self, compute_dbhash, limbo_exec_rows, maybe_setup_tracing, rusqlite_integrity_check, ExecRows,
};
use crate::common::{compare_string, do_flush, TempDatabase};
use asserting::prelude::*;
use log::debug;
use rusqlite::types::Value as RValue;
use std::io::{Read, Seek, Write};
use std::sync::Arc;
use turso_core::vdbe::insn::ClearBtreeCount;
use turso_core::vdbe::insn::Insn;
use turso_core::{vdbe::StepResult, SessionRole};
use turso_core::{
    CheckpointMode, ConnectOpts, Connection, LimboError, Numeric, Row, Statement, Value,
};
use turso_core::{Database, MemoryIO};
use turso_sqlite::SqliteDialect;

const WAL_HEADER_SIZE: usize = 32;
const WAL_FRAME_HEADER_SIZE: usize = 24;

#[macro_export]
macro_rules! change_state {
    ($current:expr, $pattern:pat => $selector:expr) => {
        let state = match std::mem::replace($current, unsafe { std::mem::zeroed() }) {
            $pattern => $selector,
            _ => panic!("unexpected state"),
        };
        #[allow(clippy::forget_non_drop)]
        std::mem::forget(std::mem::replace($current, state));
    };
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x INTEGER PRIMARY KEY, t TEXT);")]
#[ignore]
fn test_simple_overflow_page(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let mut huge_text = String::new();
    for i in 0..8192 {
        huge_text.push((b'A' + (i % 24) as u8) as char);
    }

    let list_query = "SELECT * FROM test LIMIT 1";
    let insert_query = format!("INSERT INTO test VALUES (1, '{}')", huge_text.as_str());
    conn.execute(&insert_query).unwrap();

    // this flush helped to review hex of test.db
    do_flush(&conn, &tmp_db)?;

    match conn.query(list_query) {
        Ok(Some(ref mut rows)) => {
            rows.run_with_row_callback(|row| {
                let id = row.get::<i64>(0).unwrap();
                let text = row.get::<&str>(0).unwrap();
                assert_eq!(1, id);
                compare_string(&huge_text, text);
                Ok(())
            })?;
        }
        Ok(None) => {}
        Err(err) => return Err(anyhow::anyhow!(err)),
    }
    do_flush(&conn, &tmp_db)?;
    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE test (x INTEGER PRIMARY KEY, t TEXT);")]
fn test_sequential_overflow_page(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();
    let iterations = 10_usize;

    let mut huge_texts = Vec::new();
    for i in 0..iterations {
        let mut huge_text = String::new();
        for _j in 0..8192 {
            huge_text.push((b'A' + i as u8) as char);
        }
        huge_texts.push(huge_text);
    }

    for (i, huge_text) in huge_texts.iter().enumerate().take(iterations) {
        let insert_query = format!("INSERT INTO test VALUES ({}, '{}')", i, huge_text.as_str());
        conn.execute(&insert_query)?;
    }

    let list_query = "SELECT * FROM test LIMIT 1";
    let mut current_index = 0;
    match conn.query(list_query) {
        Ok(Some(ref mut rows)) => {
            rows.run_with_row_callback(|row| {
                let id = row.get::<i64>(0).unwrap();
                let text = row.get::<String>(1).unwrap();
                let huge_text = &huge_texts[current_index];
                compare_string(huge_text, text);
                assert_eq!(current_index, id as usize);
                current_index += 1;
                Ok(())
            })?;
        }
        Ok(None) => {}
        Err(err) => {
            return Err(anyhow::anyhow!(err));
        }
    }
    do_flush(&conn, &tmp_db)?;
    Ok(())
}

#[turso_macros::test]
fn test_insert_without_rowid_table(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE config (value TEXT NOT NULL, key TEXT PRIMARY KEY, scope TEXT) WITHOUT ROWID",
    )?;
    conn.execute("INSERT INTO config (scope, key, value) VALUES ('user', 'theme', 'dark')")?;
    conn.execute("INSERT INTO config (key, value, scope) VALUES ('language', 'en', 'global')")?;

    let rows: Vec<(String, String, String)> =
        conn.exec_rows("SELECT key, value, scope FROM config ORDER BY key");
    assert_eq!(
        rows,
        vec![
            (
                "language".to_string(),
                "en".to_string(),
                "global".to_string()
            ),
            ("theme".to_string(), "dark".to_string(), "user".to_string()),
        ]
    );

    do_flush(&conn, &tmp_db)?;
    rusqlite_integrity_check(tmp_db.path.as_path())?;
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x INTEGER PRIMARY KEY);")]
#[ignore = "this takes too long :)"]
fn test_sequential_write(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    maybe_setup_tracing();

    let conn = tmp_db.connect_limbo();

    let list_query = "SELECT * FROM test";
    let max_iterations = 10000;
    for i in 0..max_iterations {
        println!("inserting {i} ");
        if (i % 100) == 0 {
            let progress = (i as f64 / max_iterations as f64) * 100.0;
            println!("progress {progress:.1}%");
        }
        let insert_query = format!("INSERT INTO test VALUES ({i})");
        common::run_query(&tmp_db, &conn, &insert_query)?;

        let mut current_read_index = 0;
        common::run_query_on_row(&tmp_db, &conn, list_query, |row: &Row| {
            let first_value = row.get::<&Value>(0).expect("missing id");
            let id = match first_value {
                turso_core::Value::Numeric(Numeric::Integer(i)) => *i as i32,
                turso_core::Value::Numeric(Numeric::Float(f)) => f64::from(*f) as i32,
                _ => unreachable!(),
            };
            assert_eq!(current_read_index, id);
            current_read_index += 1;
        })?;
        common::do_flush(&conn, &tmp_db)?;
    }
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x REAL);")]
/// There was a regression with inserting multiple rows with a column containing an unary operator :)
/// https://github.com/tursodatabase/turso/pull/679
fn test_regression_multi_row_insert(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let insert_query = "INSERT INTO test VALUES (-2), (-3), (-1)";
    let list_query = "SELECT * FROM test";

    common::run_query(&tmp_db, &conn, insert_query)?;

    common::do_flush(&conn, &tmp_db)?;

    let mut current_read_index = 1;
    let expected_ids = vec![-3, -2, -1];
    let mut actual_ids = Vec::new();
    common::run_query_on_row(&tmp_db, &conn, list_query, |row: &Row| {
        let first_value = row.get::<&Value>(0).expect("missing id");
        let id = match first_value {
            Value::Numeric(Numeric::Float(f)) => f64::from(*f) as i32,
            _ => panic!("expected float"),
        };
        actual_ids.push(id);
        current_read_index += 1;
    })?;

    assert_eq!(current_read_index, 4); // Verify we read all rows
                                       // sort ids
    actual_ids.sort();
    assert_eq!(actual_ids, expected_ids);
    Ok(())
}

#[turso_macros::test(init_sql = "create table test (i integer);")]
fn test_statement_reset(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("insert into test values (1)")?;
    conn.execute("insert into test values (2)")?;

    let mut stmt = conn.prepare("select * from test")?;
    loop {
        match stmt.step()? {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                assert_eq!(
                    *row.get::<&Value>(0).unwrap(),
                    turso_core::Value::from_i64(1)
                );
                break;
            }
            StepResult::IO => stmt._io().step()?,
            _ => break,
        }
    }

    stmt.reset()?;

    loop {
        match stmt.step()? {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                assert_eq!(
                    *row.get::<&Value>(0).unwrap(),
                    turso_core::Value::from_i64(1)
                );
                break;
            }
            StepResult::IO => stmt._io().step()?,
            _ => break,
        }
    }

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x INTEGER PRIMARY KEY);")]
fn test_wal_checkpoint(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    // threshold is 1000 by default
    let iterations = 1001_usize;
    let conn = tmp_db.connect_limbo();

    for i in 0..iterations {
        log::info!("iteration #{i}");
        let insert_query = format!("INSERT INTO test VALUES ({i})");
        do_flush(&conn, &tmp_db)?;
        let hash_before = compute_dbhash(&tmp_db);
        conn.checkpoint(CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })?;
        let hash_after = compute_dbhash(&tmp_db);
        assert_eq!(
            hash_before.hash, hash_after.hash,
            "checkpoint changed database content!!!!!!"
        );
        common::run_query(&tmp_db, &conn, &insert_query)?;
    }

    let list_query = "SELECT * FROM test LIMIT 1";
    let mut current_index = 0;
    common::run_query_on_row(&tmp_db, &conn, list_query, |row: &Row| {
        let id = row.get::<i64>(0).unwrap();
        assert_eq!(current_index, id as usize);
        current_index += 1;
    })?;
    do_flush(&conn, &tmp_db)?;
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x INTEGER PRIMARY KEY);")]
fn test_wal_restart(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    // threshold is 1000 by default

    fn insert(i: usize, conn: &Arc<Connection>, tmp_db: &TempDatabase) -> anyhow::Result<()> {
        debug!("inserting {i}");
        let insert_query = format!("INSERT INTO test VALUES ({i})");
        common::run_query(tmp_db, conn, &insert_query)?;
        debug!("inserted {i}");
        tmp_db.io.step()?;
        Ok(())
    }

    fn count(conn: &Arc<Connection>, tmp_db: &TempDatabase) -> anyhow::Result<usize> {
        debug!("counting");
        let list_query = "SELECT count(x) FROM test";
        let mut count = None;
        common::run_query_on_row(tmp_db, conn, list_query, |row: &Row| {
            assert!(count.is_none());
            count = Some(row.get::<i64>(0).unwrap() as usize);
            debug!("counted {count:?}");
        })?;
        Ok(count.unwrap())
    }

    {
        let conn = tmp_db.connect_limbo();
        insert(1, &conn, &tmp_db)?;
        assert_eq!(count(&conn, &tmp_db)?, 1);
        conn.close()?;
    }
    {
        let conn = tmp_db.connect_limbo();
        assert_eq!(
            count(&conn, &tmp_db)?,
            1,
            "failed to read from wal from another connection"
        );
        conn.close()?;
    }
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE temp (t1 BLOB, t2 INTEGER)")]
fn test_insert_after_big_blob(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("insert into temp(t1) values (zeroblob (262144))")?;
    conn.execute("insert into temp(t2) values (1)")?;

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x PRIMARY KEY);")]
#[ignore = "this takes too long :)"]
fn test_write_delete_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    maybe_setup_tracing();

    let conn = tmp_db.connect_limbo();

    let list_query = "SELECT * FROM test";
    let max_iterations = 1000;
    for i in 0..max_iterations {
        println!("inserting {i} ");
        let insert_query = format!("INSERT INTO test VALUES ({i})");
        common::run_query(&tmp_db, &conn, &insert_query)?;
    }
    for i in 0..max_iterations {
        println!("deleting {i} ");
        let delete_query = format!("delete from test where x={i}");
        common::run_query(&tmp_db, &conn, &delete_query)?;
        println!("listing after deleting {i} ");
        let mut current_read_index = i + 1;
        common::run_query_on_row(&tmp_db, &conn, list_query, |row: &Row| {
            let first_value = row.get::<&Value>(0).expect("missing id");
            let id = match first_value {
                turso_core::Value::Numeric(Numeric::Integer(i)) => *i as i32,
                turso_core::Value::Numeric(Numeric::Float(f)) => f64::from(*f) as i32,
                _ => unreachable!(),
            };
            assert_eq!(current_read_index, id);
            current_read_index += 1;
        })?;
        for i in i + 1..max_iterations {
            // now test with seek
            common::run_query_on_row(
                &tmp_db,
                &conn,
                &format!("select * from test where x = {i}"),
                |row| {
                    let first_value = row.get::<&Value>(0).expect("missing id");
                    let id = match first_value {
                        turso_core::Value::Numeric(Numeric::Integer(i)) => *i as i32,
                        turso_core::Value::Numeric(Numeric::Float(f)) => f64::from(*f) as i32,
                        _ => unreachable!(),
                    };
                    assert_eq!(i, id);
                },
            )?;
        }
    }

    Ok(())
}

/// The UPDATE reads each row of the table, so it does not scan an index that has
/// the columns of the SET clause.
#[test]
fn update_without_where_scans_the_table() {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();
    limbo_exec_rows(
        &conn,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
    );
    limbo_exec_rows(&conn, "CREATE INDEX t_a ON t(a)");
    for update in [
        "UPDATE t SET a = a + 1",
        "UPDATE t SET b = a",
        "UPDATE t SET b = 1 WHERE 1",
        "UPDATE t SET b = 1 WHERE 1 = 1",
    ] {
        assert_that!(limbo_exec_rows(
            &conn,
            &format!("EXPLAIN QUERY PLAN {update}")
        ))
        .described_as(update)
        .scans_table("t")
        .uses_no_index();
    }
    for update in [
        "UPDATE t INDEXED BY t_a SET b = a",
        "UPDATE t SET b = 1 WHERE a = 5",
    ] {
        assert_that!(limbo_exec_rows(
            &conn,
            &format!("EXPLAIN QUERY PLAN {update}")
        ))
        .described_as(update)
        .uses_index("t_a");
    }
}

/// FAIL keeps the changes of the rows before the row that fails. SQLite updates the rows in rowid
/// order here, also when the WHERE clause can read an index.
#[turso_macros::test(mvcc)]
fn update_or_fail_keeps_the_rows_before_the_failing_row_in_rowid_order(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for (table, constraint, update) in [
        ("t", "CHECK (c >= 0)", "UPDATE OR FAIL t SET c = 25 - a"),
        (
            "u",
            "NOT NULL ON CONFLICT FAIL",
            "UPDATE u SET c = nullif(25 - a, -5)",
        ),
        (
            "g",
            ", d AS (nullif(c, -5)) NOT NULL ON CONFLICT FAIL",
            "UPDATE g SET c = 25 - a",
        ),
    ] {
        for sql in [
            format!(
                "CREATE TABLE {table}(id INTEGER PRIMARY KEY, a INTEGER, c INTEGER {constraint})"
            ),
            format!("CREATE INDEX {table}_a ON {table}(a)"),
            format!("INSERT INTO {table} VALUES (1, 20, 1), (2, 30, 2), (3, 10, 3)"),
        ] {
            conn.execute(sql).unwrap();
        }

        let result = conn.execute(format!("{update} WHERE a % 5 = 0"));

        assert!(
            matches!(result, Err(LimboError::Constraint(_))),
            "{update}: {result:?}"
        );
        let rows: Vec<(i64, i64)> =
            conn.exec_rows(&format!("SELECT id, c FROM {table} ORDER BY id"));
        assert_eq!(rows, [(1, 5), (2, 2), (3, 3)], "{update}");
    }
}

#[turso_macros::test(init_sql = "CREATE TABLE test (x REAL PRIMARY KEY, y TEXT);")]
fn test_update_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    maybe_setup_tracing();

    let conn = tmp_db.connect_limbo();

    common::run_query(&tmp_db, &conn, "INSERT INTO test VALUES (1.0, 'foo')")?;
    common::run_query(&tmp_db, &conn, "INSERT INTO test VALUES (2.0, 'bar')")?;

    common::run_query_on_row(&tmp_db, &conn, "SELECT * from test WHERE x=10.0", |row| {
        assert_eq!(row.get::<f64>(0).unwrap(), 1.0);
    })?;
    common::run_query(&tmp_db, &conn, "UPDATE test SET x=10.0 WHERE x=1.0")?;
    common::run_query_on_row(&tmp_db, &conn, "SELECT * from test WHERE x=10.0", |row| {
        assert_eq!(row.get::<f64>(0).unwrap(), 10.0);
    })?;

    let mut count_1 = 0;
    let mut count_10 = 0;
    common::run_query_on_row(&tmp_db, &conn, "SELECT * from test", |row| {
        let v = row.get::<f64>(0).unwrap();
        if v == 1.0 {
            count_1 += 1;
        } else if v == 10.0 {
            count_10 += 1;
        }
    })?;
    assert_eq!(count_1, 0, "1.0 shouldn't be inside table");
    assert_eq!(count_10, 1, "10.0 should have existed");

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (x UNIQUE)")]
fn test_delete_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    maybe_setup_tracing();

    let conn = tmp_db.connect_limbo();

    common::run_query(&tmp_db, &conn, "INSERT INTO t VALUES (1), (2)")?;
    common::run_query(&tmp_db, &conn, "DELETE FROM t WHERE x >= 1")?;

    common::run_query_on_row(&tmp_db, &conn, "SELECT * FROM t", |_| {
        panic!("Delete should've deleted every row!");
    })?;

    Ok(())
}

#[turso_macros::test(
    init_sql = "CREATE TABLE imaginative_baroja (blithesome_hall BLOB,remarkable_lester INTEGER,generous_balagun TEXT,ample_earth INTEGER,marvelous_khadzhiev BLOB,glowing_parissi TEXT,insightful_ryner BLOB)"
)]
fn test_update_regression(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("INSERT INTO imaginative_baroja VALUES (X'617070726F61636861626C655F6F6D6164', 5581285929211692372, 'approachable_podur', -4145754929970306534, X'666F72747569746F75735F7368617270', 'sensible_amesly', X'636F6D70657469746976655F6669746368'), (X'6D6972746866756C5F686F6673746565', -8554670009677647372, 'shimmering_modkraftdk', 4993627046425025026, X'636F6E73696465726174655F63616765', 'breathtaking_boggs', X'616D617A696E675F73696D6F6E65'), (X'7669766163696F75735F7363687761727A', 5860599187854155616, 'sparkling_aurora', 3757552048117668067, X'756E697175655F6769617A', 'lovely_leroy', X'68617264776F726B696E675F6D696C6C6572'), (X'677265676172696F75735F7061657065', -488992130149088413, 'focused_brinker', 4503849242092922100, X'66756E6E795F6A616B736963', 'competitive_communications', X'657863656C6C656E745F7873696C656E74'), (X'7374756E6E696E675F74616E6E656E6261756D', -5634782647279946253, 'fabulous_crute', -3978009805517476564, X'72656C617865645F63617272796F7574', 'spellbinding_erkan', X'66756E6E795F646F626273'), (X'696D6167696E61746976655F746F6C6F6B6F6E6E696B6F7661', 4236471363502323025, 'excellent_wolke', 7606168469334609395, X'736C65656B5F6D6361666565', 'magnificent_riley', X'616D6961626C655F706173736164616B6973'), (X'77696C6C696E675F736872657665', 5048296470820985219, 'ambitious_jeppesen', 6961857167361512834, X'70617469656E745F6272696E6B6572', 'giving_kramm', X'726573706F6E7369626C655F7363686D696474'), (X'73656E7369626C655F6D757865726573', -5519194136843846790, 'frank_ruggero', 4354855935194921345, X'76697669645F63617365', 'focused_lovecruft', X'6D61676E69666963656E745F736B79')")?;
    conn.execute("DELETE FROM imaginative_baroja WHERE + 4993627046425025026 AND imaginative_baroja.ample_earth < 7479543205763713093")?;
    conn.execute("DELETE FROM imaginative_baroja WHERE imaginative_baroja.glowing_parissi < 'focused_lovebvtww' OR imaginative_baroja.remarkable_lester > 4151587545396021981")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'7175616C69666965645F6672616E6B73', -8502354892194147735, 'devoted_radioazioneitaly', -3157395452089373042, X'6C757374726F75735F7A6170617461', 'alluring_correa', X'616772656561626C655F616465616E65'), (X'6F75747374616E64696E675F67757373656C7370726F757473', 620235519350935371, 'mirthful_feeney', 1889409447941811348, X'746563686E6F6C6F676963616C5F696E636F6E74726F6C61646F73', 'stellar_maddock', X'68696C6172696F75735F72696F74657273')")?;
    conn.execute("DELETE FROM imaginative_baroja WHERE 1")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'7175616C69666965645F616E617263686F', 3711431168910703367, 'nice_steenwyk', -5575264720768661804, X'6272696768745F647265616D73', 'elegant_wong', X'6D6972746866756C5F617672696368'), (X'66756E6E795F6D61726B7573736F6E', 7214748853132812681, 'relaxed_onken', 3496713790694683093, X'73696E636572655F706572726F6E', 'engrossing_urdanibia', X'63726561746976655F6D6361666565'), (X'72656C617865645F6E6163686965', 7272714609462898177, 'organized_submedia', -6429535555778013200, X'7175616C69666965645F67757275', 'flexible_anarchosyndicalists', X'61646570745F726162696E')")?;
    conn.execute("DELETE FROM imaginative_baroja WHERE imaginative_baroja.generous_balagun != 'relaxed_onken' OR imaginative_baroja.glowing_parissi != 'engrossing_urdanibia' OR + x'73696e636572655f706572726f6e'")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'68617264776F726B696E675F6F6E6B656E', 1522407664853556224, 'unique_leier', -6677767486983706611, X'656666696369656E745F676F6465736B79', 'inquisitive_kid', X'726F6D616E7469635F6E65636861796576'), (X'70657273697374656E745F776F6C6D616E', -1829188030856108483, 'adaptable_buelinckx', 8146398066550207891, X'63726561746976655F726F62626965', 'creative_pappenheim', X'68656C7066756C5F6C6974746C65'), (X'676C65616D696E675F6D65616E73', -8661249255762850356, 'devoted_aktimon', -3038215166199543107, X'61646570745F636C617373', 'glimmering_lester', X'6C696B61626C655F6861747A696D696368656C616B6973'), (X'696E7175697369746976655F737079726F', -7773009311699661291, 'efficient_abc', -8324641888573037031, X'6F7074696D69737469635F7368616E6E6F6E', 'captivating_collaboration', X'7368696D6D6572696E675F6F6E66726179'), (X'706572666563745F63616C6C6573', 7360121425124953605, 'warmhearted_misein', 4695817530110433811, X'6F75747374616E64696E675F6B68616E', 'unique_winn', X'73706563746163756C61725F726F6E616E'), (X'657863656C6C656E745F686170676F6F64', 7259914082435634276, 'humorous_karabulut', 3999775492175586928, X'706F6C6974655F6D616E', 'considerate_sk', X'7477696E6B6C696E675F726562656C617A65'), (X'696E646570656E64656E745F7368696675', 8271095316761542146, 'charming_kemsky', -767005917540244139, X'73696E636572655F636F6C736F6E', 'fearless_preti', X'626F756E746966756C5F6D6F6F6E')")?;
    conn.execute("UPDATE imaginative_baroja SET blithesome_hall = X'676C6F77696E675F66656465726174696F6E', remarkable_lester = 78166371321618711 WHERE imaginative_baroja.marvelous_khadzhiev != x'63726561746976655f726f62626965'")?;
    conn.execute("UPDATE imaginative_baroja SET marvelous_khadzhiev = X'67656E65726F75735F67757275', insightful_ryner = X'726F6D616E7469635F67726179', generous_balagun = 'confident_vaillant', remarkable_lester = 4586287216842233067, ample_earth = -9099714189111535232, blithesome_hall = X'666162756C6F75735F6E6573656C6265726773' WHERE + 'unique_leier'")?;
    conn.execute("UPDATE imaginative_baroja SET blithesome_hall = X'73696E636572655F616E74696B616C79707365', marvelous_khadzhiev = X'68617264776F726B696E675F676172736F6E' WHERE imaginative_baroja.ample_earth = 3999775492175586928")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'666F72747569746F75735F73696E6768', -7302726019836481969, 'plucky_pino', -6045217642689709782, X'70726F706974696F75735F6469736F62656469656E6365', 'adept_fiala', X'73706C656E6469645F6D6178696D696C69656E6E65'), (X'726F6D616E7469635F626C616E717569', -2567040995111530104, 'splendid_feyerabend', -5479596969655918138, X'746563686E6F6C6F676963616C5F616C6F6E61', 'warmhearted_coombs', X'64657465726D696E65645F636F6174696D756E6469'), (X'617765736F6D655F6C7574616C6F', 1563154887922664909, 'sensible_biehl', -1320904457282326747, X'636F6E73696465726174655F6469736F7264696E65', 'vibrant_bachmann', X'7761726D686561727465645F706F7374696C6C6F6E'), (X'7570626561745F6B68616E', 6806968793733132762, 'vibrant_katie', 5821721925410414073, X'6469706C6F6D617469635F7374616D61746F76', 'vivid_davidneel', X'68617264776F726B696E675F696C6C6567616C')")?;
    conn.execute("UPDATE imaginative_baroja SET ample_earth = -8563593492347847545, blithesome_hall = X'6D6F76696E675F6672616E6B', remarkable_lester = -8596517228606625242 WHERE - x'666f72747569746f75735f73696e6768'")?;
    conn.execute("UPDATE imaginative_baroja SET generous_balagun = 'relaxed_annwen' WHERE imaginative_baroja.insightful_ryner != x'73706c656e6469645f6d6178696d696c69656e6e65' OR ~ x'70726f706974696f75735f6469736f62656469656e6365' OR NOT -7302726019836481969")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'64696C6967656E745F62756665', -8644677780795594594, 'relaxed_yassour', 2154981713465610316, X'656C6567616E745F6261676E696E69', 'focused_stephens', X'696E7175697369746976655F6672616E6B')")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'657863656C6C656E745F6B61666B61', -5060975004149748093, 'elegant_lester', -5166536099657289280, X'6D61676E69666963656E745F67616C6172696173', 'determined_rayne', X'68656C7066756C5F676174746F'), (X'696E646570656E64656E745F776F6C6C73746F6E656372616674', -8116489392609341652, 'glittering_again', 679309322715420034, X'6672616E6B5F6F66666C6579', 'marvelous_libcomorg', X'68656C7066756C5F68616D6D6572'), (X'706572666563745F6D6167', -4559256564578676261, 'loyal_wallis', -708675214896422276, X'667269656E646C795F65676F756D656E69646573', 'proficient_seattle', X'6661766F7261626C655F6D696B6861696C61'), (X'666F72747569746F75735F776172', -7959338984493715124, 'passionate_moore', 5463161019106938682, X'617765736F6D655F7370726F6E73656E', 'independent_hapgood', X'6F7267616E697A65645F6372757465'), (X'706572666563745F636F6C6C696E73', 7472118541178423654, 'plucky_sansom', -5121277435048512005, X'6C6F79616C5F736172616D6269', 'plucky_conspiracy', X'656E6368616E74696E675F6A72'), (X'616D706C655F63617374726F', -966625795137736376, 'twinkling_argenti', 6935584934702807686, X'7A65737466756C5F7A6162616C617A61', 'technological_emmanuel', X'76697669645F77617272656E')")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'656E657267657469635F7369646577696E646572', -3370178418234314400, 'splendid_energy', -4675020833755082958, X'7175616C69666965645F6368726973', 'approachable_thoreau', X'6C6F79616C5F6361727269636F'), (X'626F756E746966756C5F73756D6D6572737065616B6572', 6251465204820819258, 'amazing_foote', -5380234567579397830, X'6D6F76696E675F6C6A75626C6A616E61', 'likable_forum', X'6F7267616E697A65645F68656E647269636B73'), (X'6B696E645F64757075697364657269', -1040761958618564185, 'confident_schwitzguebel', 1869566572012257848, X'676C697374656E696E675F6B6F6C6C656B74697661', 'wondrous_drinnon', X'656E657267657469635F6D617272696F7474'), (X'696E7175697369746976655F6B6861647A68696576', -5094521018405096184, 'rousing_sanna', 6255059584605476746, X'6D61676E69666963656E745F686576616C', 'elegant_porcu', X'76696272616E745F636F6E7363696F75736E657373'), (X'6C6F79616C5F6D616E', 8475959159308381944, 'mirthful_qruz', 444512543603270133, X'726F7573696E675F6D6F7265', 'rousing_doesburg', X'6C6F79616C5F6B726F6C69636B'), (X'6C6F76656C795F6172746E6F6F7365', -1434910520873907411, 'vivid_bezboznik', 8543492166239130812, X'676C6F77696E675F63756E6E696E6768616D', 'honest_aversion', X'706C75636B795F626C61636B'), (X'6272696768745F636C65797265', -5413751288832062094, 'fearless_bertolo', 288736393203961657, X'6C757374726F75735F626F6F6B73', 'capable_reducto', X'616666656374696F6E6174655F626579657261726E6573656E')")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F505152535455565758595A4142434445464748494A4B4C4D4E4F', -6538633566212356965, 'sensible_dzhermanova', -5013305982875876373, X'726F7573696E675F6D6F72616E', 'gorgeous_mahe', X'616461707461626C655F6D63626172726F6E'), (X'696E646570656E64656E745F77616C7368', 2373576288486988936, 'remarkable_xander', 9043020823585813796, X'65647563617465645F646566656E7365', 'wondrous_york', X'617765736F6D655F757A63617465677569'), (X'616666656374696F6E6174655F6D6178696D6F76', -8102170227516331126, 'efficient_rovescio', 4962011438281918227, X'73656E7369626C655F646F6E676861696C65', 'agreeable_enough', X'73757065725F6D656E75636B'), (X'7374656C6C61725F6D61726C6F77', 6978218807511546063, 'shimmering_porcu', 8540751178074621417, X'62726176655F626165636B6572', 'persistent_anarcocomunista', X'616461707461626C655F76696E61677265'), (X'676C65616D696E675F706865627573', 6873699886132450704, 'passionate_prudhommeaux', -1170262624251312696, X'706F77657266756C5F61706174726973', 'dynamic_frank', X'636F75726167656F75735F6261676E696E69'), (X'616D617A696E675F6D65616E73', 8231150278054386766, 'approachable_cospito', 573571915150962594, X'62726176655F6D6F746865726675636B657273', 'propitious_whittenbergjames', X'656E676167696E675F7368616E747A')")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'62726176655F636173746F726961646973', 9085720273291510174, 'technological_proll', -1139663847356190693, X'72656D61726B61626C655F6C6C', 'imaginative_podshivalov', X'706572736F6E61626C655F616A697468'), (X'76696272616E745F73796E646963617465', 8935351016196288445, 'gleaming_moon', 6958293133342356700, X'616D626974696F75735F736368617069726F', 'relaxed_filippi', X'73656E7369626C655F6C6F69646C'), (X'66756E6E795F626572746F6C6F', -5017184992763589138, 'diplomatic_krivokapic', 1667759670464135761, X'676C6F77696E675F6275726B6F7769637A', 'honest_stetner', X'6C6F79616C5F6D726163686E696B'), (X'696E736967687466756C5F647261676F6E6F776C', 1488426002938705435, 'spellbinding_garon', 5191104452852206805, X'68696C6172696F75735F6D6174746973', 'hardworking_sindikalis', X'6F7267616E697A65645F6261747469737475747461'), (X'6772697070696E675F7375687579696E69', -8376653359418493563, 'nice_mompo', 3514360837619983832, X'76696272616E745F676C6176696E', 'friendly_kanavalchyk', X'6E6963655F6F767368696E736B79'), (X'6C6F76696E675F626576696E67746F6E', -7422834762102813077, 'romantic_petrossiants', -8491442514406092983, X'656666696369656E745F6576616E73', 'generous_osterweil', X'636F6E666964656E745F6B6C65697374'), (X'70726F647563746976655F7661696C6C616E74', 896408500793061951, 'generous_ackermann', 130835466244995464, X'706F6C6974655F6368617264726F6E6E6574', 'stellar_schwarz', X'696E646570656E64656E745F61646F6E696465'), (X'706F6C6974655F7975', 4360997161952352650, 'energetic_tolhildan', -682828720232496740, X'676C697374656E696E675F76656E657A75656C61', 'sparkling_weyde', X'676C697374656E696E675F64616E746F6E')")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'666561726C6573735F7065746974', -3373019397059388839, 'glowing_orourke', 7332167962870327833, X'726F7573696E675F73687569656E', 'relaxed_vargas', X'7368696D6D6572696E675F6A656666726579'), (X'667269656E646C795F666F6C6C6D616E6E', -6204768702459621155, 'persistent_matthews', 6978093617476526230, X'736C65656B5F6E657A756D69', 'marvelous_cells', X'706F6C6974655F657272616E646F6E6561'), (X'6465766F7465645F666162627269', 4074143365978872958, 'spectacular_gang', 4467197932821142344, X'616666656374696F6E6174655F766172696F7573', 'awesome_ridge', X'756E697175655F77696C736F6E'), (X'7374756E6E696E675F626568656D6F7468', -5834234981048794280, 'kind_calvert', -5094948883894460956, X'64696C6967656E745F72616E7375', 'glistening_crone', X'6C6F76656C795F7A757A656E6B6F'), (X'7374656C6C61725F636F6F7065726174697665', 3860853067725331313, 'gregarious_man', 4029075166239237009, X'70657273697374656E745F6669637469636961', 'imaginative_pesotta', X'70726F66696369656E745F646973636F72646961'), (X'73757065725F636C6F766572', -3206050709826278770, 'brilliant_moai', -3400202004314548573, X'6F7074696D69737469635F70696E6F', 'stupendous_fitch', X'7368696D6D6572696E675F6D75727461756768'), (X'73747570656E646F75735F6172656E646172656E6B6F', -1865659981961892550, 'faithful_hiatt', -1498572117664460662, X'70726F647563746976655F736B7262696E61', 'affectionate_lefrancais', X'7068696C6F736F70686963616C5F62756C6761726961')")?;
    conn.execute("INSERT INTO imaginative_baroja VALUES (X'68617264776F726B696E675F736B726F7A6974736B79', 3573795234674258645, 'romantic_read', -8077515003292265992, X'70726F647563746976655F6F6666656E686172747A', 'nice_coull', X'62726176655F6D63616F696468'), (X'666561726C6573735F646573747275637461626C6573', -3380052750674515649, 'relaxed_witkoprocker', 634237228496795928, X'73757065725F6D656E', 'brave_walt', X'66616E7461737469635F736E79646572'), (X'616D617A696E675F7363687769747A67756562656C', -5978347381755596696, 'breathtaking_hostis', 4835657367129258513, X'70726F706974696F75735F636F686E62656E646974', 'ample_tempetes', X'656E67726F7373696E675F6C6176696E'), (X'6F7267616E697A65645F796F757468', -8604111030632737021, 'thoughtful_goodman', -2275866164080461133, X'656E6368616E74696E675F6B756D706572', 'helpful_chomsky', X'656E676167696E675F61626973736F6E696368696C69737461')")?;
    conn.execute("UPDATE imaginative_baroja SET ample_earth = -7099009285992304294, remarkable_lester = 7860481406646607706, blithesome_hall = X'636F6D70657469746976655F736F6369657479', glowing_parissi = 'captivating_dreams', insightful_ryner = X'61646570745F6B6F7A6172656B' WHERE 1")?;

    check_integrity_is_ok(tmp_db, conn)?;

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t(x UNIQUE)")]
/// Test that a large insert statement containing a UNIQUE constraint violation
/// is properly rolled back so that the database size is also shrunk to the size
/// before that statement is executed.
fn test_rollback_on_unique_constraint_violation(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (10000)")?;

    // This should fail due to unique constraint violation
    let result = conn.execute("INSERT INTO t SELECT value FROM generate_series(1,10000)");
    assert!(result.is_err(), "Expected unique constraint violation");

    conn.execute("COMMIT")?;

    // Should have exactly 1 row (the first insert)
    common::run_query_on_row(&tmp_db, &conn, "SELECT count(*) FROM t", |row| {
        let count = row.get::<i64>(0).unwrap();
        assert_eq!(count, 1, "Expected 1 row after rollback");
    })?;

    // Check page count
    common::run_query_on_row(&tmp_db, &conn, "PRAGMA page_count", |row| {
        let page_count = row.get::<i64>(0).unwrap();
        assert_eq!(page_count, 3, "Expected 3 pages");
    })?;

    // Checkpoint the WAL
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    // Integrity check with rusqlite
    rusqlite_integrity_check(tmp_db.path.as_path())?;

    // Size on disk should be 3 * 4096
    let db_size = std::fs::metadata(&tmp_db.path).unwrap().len();
    assert_eq!(db_size, 3 * 4096);

    Ok(())
}

#[turso_macros::test]
/// Test that a large delete statement containing a foreign key constraint violation
/// is properly rolled back.
fn test_rollback_on_foreign_key_constraint_violation(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Enable foreign keys
    conn.execute("PRAGMA foreign_keys = ON")?;

    // Create parent and child tables
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
    )?;

    // Insert 10000 parent rows
    conn.execute("INSERT INTO parent SELECT value FROM generate_series(1,10000)")?;

    // Insert a child row that references the 10000th parent row
    conn.execute("INSERT INTO child VALUES (1, 10000)")?;

    conn.execute("BEGIN")?;

    // Delete first parent row (should succeed)
    conn.execute("DELETE FROM parent WHERE id = 1")?;

    // This should fail due to foreign key constraint violation (trying to delete parent row 10000 which has a child)
    let result = conn.execute("DELETE FROM parent WHERE id >= 2");
    assert!(result.is_err(), "Expected foreign key constraint violation");

    conn.execute("COMMIT")?;

    // Should have 9999 parent rows (10000 - 1 that was successfully deleted)
    common::run_query_on_row(&tmp_db, &conn, "SELECT count(*) FROM parent", |row| {
        let count = row.get::<i64>(0).unwrap();
        assert_eq!(count, 9999, "Expected 9999 parent rows after rollback");
    })?;

    // Verify rows 2-10000 are intact
    common::run_query_on_row(
        &tmp_db,
        &conn,
        "SELECT min(id), max(id) FROM parent",
        |row| {
            let min_id = row.get::<i64>(0).unwrap();
            let max_id = row.get::<i64>(1).unwrap();
            assert_eq!(min_id, 2, "Expected min id to be 2");
            assert_eq!(max_id, 10000, "Expected max id to be 10000");
        },
    )?;

    // Child row should still exist
    common::run_query_on_row(&tmp_db, &conn, "SELECT count(*) FROM child", |row| {
        let count = row.get::<i64>(0).unwrap();
        assert_eq!(count, 1, "Expected 1 child row");
    })?;

    // Checkpoint the WAL
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    // Integrity check with rusqlite
    rusqlite_integrity_check(tmp_db.path.as_path())?;

    // Size on disk should be 21 * 4096
    let db_size = std::fs::metadata(&tmp_db.path).unwrap().len();
    assert_eq!(db_size, 21 * 4096);

    Ok(())
}

#[turso_macros::test]
fn test_delete_collects_rowids_first_only_when_foreign_keys_are_on(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, u INTEGER UNIQUE)")?;
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) ON DELETE CASCADE)",
    )?;
    conn.execute("CREATE TABLE plain_parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE plain_child(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, \
         a INTEGER REFERENCES plain_parent(id) ON DELETE NO ACTION, \
         b INTEGER REFERENCES plain_parent(id) ON DELETE RESTRICT)",
    )?;
    conn.execute("CREATE TABLE no_fks(id INTEGER PRIMARY KEY)")?;
    // Look only at the main program, because an FK action program can have its
    // own RowSetAdd. EXPLAIN lists the main program first, and its addresses are
    // the row numbers. The FK action programs that follow start again at
    // address 0.
    let delete_uses_rowset = |conn: &Arc<Connection>, table: &str, where_clause: &str| {
        limbo_exec_rows(
            conn,
            &format!("EXPLAIN DELETE FROM {table} WHERE {where_clause}"),
        )
        .iter()
        .enumerate()
        .take_while(|(addr, row)| row[0] == RValue::Integer(*addr as i64))
        .any(|(_, row)| row[1] == RValue::Text("RowSetAdd".to_string()))
    };

    assert!(!delete_uses_rowset(&conn, "parent", "id > 5"));
    conn.execute("PRAGMA foreign_keys = ON")?;
    assert!(delete_uses_rowset(&conn, "parent", "id > 5"));
    assert!(delete_uses_rowset(&conn, "parent", "id IN (1, 2)"));
    assert!(delete_uses_rowset(&conn, "parent", "u = 5"));
    assert!(!delete_uses_rowset(&conn, "parent", "id = 1"));
    assert!(!delete_uses_rowset(&conn, "parent", "id = ?"));
    assert!(!delete_uses_rowset(&conn, "parent", "id = random()"));
    assert!(!delete_uses_rowset(
        &conn,
        "parent",
        "id = 1 + (random() & 1)"
    ));
    // Like SQLite, a DELETE from any parent or child table collects the rowids
    // first, also for NO ACTION and RESTRICT keys, unless the WHERE clause
    // finds at most one row.
    assert!(delete_uses_rowset(&conn, "plain_parent", "id > 5"));
    assert!(delete_uses_rowset(&conn, "plain_child", "id > 5"));
    assert!(!delete_uses_rowset(&conn, "plain_child", "u = 5"));
    assert!(!delete_uses_rowset(&conn, "no_fks", "id > 5"));

    conn.execute("INSERT INTO parent(id) VALUES (1), (2)")?;
    conn.execute("INSERT INTO child(id, pid) VALUES (1, 1), (2, 2)")?;
    conn.execute("DELETE FROM parent WHERE id = 1 + (random() & 1)")?;
    let remaining = limbo_exec_rows(&conn, "SELECT id FROM parent");
    assert_eq!(remaining.len(), 1);
    assert_eq!(limbo_exec_rows(&conn, "SELECT pid FROM child"), remaining);

    conn.execute("CREATE TRIGGER parent_delete AFTER DELETE ON parent BEGIN SELECT 1; END")?;
    assert!(delete_uses_rowset(&conn, "parent", "id = 1"));
    Ok(())
}

/// The foreign keys that reference a table apply in the reverse of the order
/// of the child tables in `sqlite_schema`, as in SQLite. The order must be the
/// same after the schema is read from the file again. Here `c1` was created
/// again, so it is the newest table, and the renamed `c9` keeps its place as
/// the oldest one.
#[turso_macros::test(mvcc)]
fn test_fk_actions_keep_their_order_after_reopen(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    for sql in [
        "CREATE TABLE log(x)",
        "CREATE TABLE p(id INTEGER PRIMARY KEY)",
        "CREATE TABLE c0(a REFERENCES p(id) ON DELETE CASCADE)",
        "CREATE TABLE c1(a REFERENCES p(id) ON DELETE CASCADE)",
        "CREATE TABLE c2(a REFERENCES p(id) ON DELETE CASCADE)",
        "DROP TABLE c1",
        "CREATE TABLE c1(a REFERENCES p(id) ON DELETE CASCADE)",
        "ALTER TABLE c0 RENAME TO c9",
        "CREATE TRIGGER t9 AFTER DELETE ON c9 BEGIN INSERT INTO log VALUES ('c9'); END",
        "CREATE TRIGGER t1 AFTER DELETE ON c1 BEGIN INSERT INTO log VALUES ('c1'); END",
        "CREATE TRIGGER t2 AFTER DELETE ON c2 BEGIN INSERT INTO log VALUES ('c2'); END",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c9 VALUES (1), (2)",
        "INSERT INTO c1 VALUES (1), (2)",
        "INSERT INTO c2 VALUES (1), (2)",
    ] {
        conn.execute(sql)?;
    }
    let order_of_actions = |conn: &Arc<Connection>, parent_id: i64| -> Vec<(String,)> {
        conn.execute("DELETE FROM log").unwrap();
        conn.execute(format!("DELETE FROM p WHERE id = {parent_id}"))
            .unwrap();
        conn.exec_rows("SELECT x FROM log ORDER BY rowid")
    };
    let sqlite_order = vec![
        ("c1".to_string(),),
        ("c2".to_string(),),
        ("c9".to_string(),),
    ];

    assert_eq!(order_of_actions(&conn, 1), sqlite_order);
    drop(conn);

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, tmp_db.db_opts);
    let conn = reopened.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    assert_eq!(order_of_actions(&conn, 2), sqlite_order);
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (x)")]
fn test_multiple_statements(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("INSERT INTO t values(1); insert into t values(2);")?;

    common::run_query_on_row(&tmp_db, &conn, "SELECT count(1) from t;", |row| {
        let count = row.get::<i64>(0).unwrap();
        assert_eq!(count, 2);
    })
    .unwrap();

    Ok(())
}

fn check_integrity_is_ok(tmp_db: TempDatabase, conn: Arc<Connection>) -> Result<(), anyhow::Error> {
    common::run_query_on_row(&tmp_db, &conn, "pragma integrity_check", |row: &Row| {
        let res = row.get::<String>(0).unwrap();
        assert!(res.contains("ok"));
    })?;
    Ok(())
}

enum ConnectionState {
    PrepareQuery {
        query_idx: usize,
    },
    ExecuteQuery {
        query_idx: usize,
        stmt: Box<Statement>,
    },
    Done,
}

struct ConnectionPlan {
    queries: Vec<String>,
    conn: Arc<Connection>,
    state: ConnectionState,
}

impl ConnectionPlan {
    pub fn step(&mut self) -> anyhow::Result<bool> {
        loop {
            match &mut self.state {
                ConnectionState::PrepareQuery { query_idx } => {
                    if *query_idx >= self.queries.len() {
                        self.state = ConnectionState::Done;
                        return Ok(true);
                    }
                    let query = &self.queries[*query_idx];
                    tracing::info!("preparing {}", query);
                    let stmt = Box::new(self.conn.query(query)?.unwrap());
                    self.state = ConnectionState::ExecuteQuery {
                        query_idx: *query_idx,
                        stmt,
                    };
                }
                ConnectionState::ExecuteQuery { stmt, query_idx } => loop {
                    let query = &self.queries[*query_idx];
                    tracing::info!("stepping {}", query);
                    let current_query_idx = *query_idx;
                    let step_result = stmt.step()?;
                    match step_result {
                        StepResult::IO => {
                            return Ok(false);
                        }
                        StepResult::Done => {
                            change_state!(&mut self.state, ConnectionState::ExecuteQuery { .. } => ConnectionState::PrepareQuery { query_idx: current_query_idx + 1 });
                            return Ok(false);
                        }
                        StepResult::Row => {}
                        StepResult::Busy => {
                            return Ok(false);
                        }
                        _ => unreachable!(),
                    }
                },
                ConnectionState::Done => {
                    return Ok(true);
                }
            }
        }
    }

    fn is_finished(&self) -> bool {
        matches!(self.state, ConnectionState::Done)
    }
}

#[turso_macros::test(init_sql = "CREATE TABLE t (x)")]
fn test_write_concurrent_connections(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    maybe_setup_tracing();

    let num_connections = 4;
    let num_inserts_per_connection = 100;
    let mut connections = vec![];
    for connection_idx in 0..num_connections {
        let conn = tmp_db.connect_limbo();
        let mut queries = Vec::with_capacity(num_inserts_per_connection);
        for query_idx in 0..num_inserts_per_connection {
            queries.push(format!(
                "INSERT INTO t VALUES({})",
                (connection_idx * num_inserts_per_connection) + query_idx
            ));
        }
        connections.push(ConnectionPlan {
            queries,
            conn,
            state: ConnectionState::PrepareQuery { query_idx: 0 },
        });
    }

    let mut connections_finished = 0;
    while connections_finished != num_connections {
        for conn in &mut connections {
            if conn.is_finished() {
                continue;
            }
            let finished = conn.step()?;
            if finished {
                connections_finished += 1;
            }
        }
    }

    let conn = tmp_db.connect_limbo();
    common::run_query_on_row(&tmp_db, &conn, "SELECT count(1) from t", |row: &Row| {
        let count = row.get::<i64>(0).unwrap();
        assert_eq!(
            count,
            (num_connections * num_inserts_per_connection) as i64,
            "received wrong number of rows"
        );
    })?;

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t1 (x)")]
fn test_wal_bad_frame(tmp_db: TempDatabase) -> anyhow::Result<()> {
    maybe_setup_tracing();
    let _ = env_logger::try_init();
    let db_opts = tmp_db.db_opts;
    let db_path = {
        let tmp_db = tmp_db;
        let db_path = tmp_db.path.clone();
        let conn = tmp_db.connect_limbo();
        conn.execute("BEGIN")?;
        conn.execute("CREATE TABLE t2 (x)")?;
        conn.execute("CREATE TABLE t3 (x)")?;
        conn.execute("INSERT INTO t2(x) VALUES (1)")?;
        conn.execute("INSERT INTO t3(x) VALUES (1)")?;
        conn.execute("COMMIT")?;
        common::run_query_on_row(&tmp_db, &conn, "SELECT count(1) from t2", |row| {
            let x = row.get::<i64>(0).unwrap();
            assert_eq!(x, 1);
        })
        .unwrap();
        common::run_query_on_row(&tmp_db, &conn, "SELECT count(1) from t3", |row| {
            let x = row.get::<i64>(0).unwrap();
            assert_eq!(x, 1);
        })
        .unwrap();
        // Now let's modify last frame record
        let path = tmp_db.path.clone();
        let path = path.with_extension("db-wal");
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let offset = WAL_HEADER_SIZE + (WAL_FRAME_HEADER_SIZE + 4096) * 2;
        let mut buf = [0u8; WAL_FRAME_HEADER_SIZE];
        file.seek(std::io::SeekFrom::Start(offset as u64)).unwrap();
        file.read_exact(&mut buf).unwrap();
        dbg!(&buf);
        let db_size = u32::from_be_bytes(buf[4..8].try_into().unwrap());
        dbg!(offset);
        assert_eq!(db_size, 4);
        // let's overwrite size_after to be 0 so that we think transaction never finished
        buf[4..8].copy_from_slice(&[0, 0, 0, 0]);
        file.seek(std::io::SeekFrom::Start(offset as u64)).unwrap();
        file.write_all(&buf).unwrap();
        file.flush().unwrap();

        db_path
    };
    {
        let result = {
            let tmp_db = TempDatabase::builder()
                .with_db_path(db_path)
                .with_opts(db_opts)
                .build();
            let conn = tmp_db.connect_limbo();
            common::run_query_on_row(&tmp_db, &conn, "SELECT count(1) from t2", |row| {
                let x = row.get::<i64>(0).unwrap();
                assert_eq!(x, 0);
            })
        };

        match result {
            Err(error) => {
                dbg!(&error);
                let panic_msg = error.downcast_ref::<LimboError>().unwrap();
                let msg = match panic_msg {
                    LimboError::UndefinedTable(message) => message,
                    _ => panic!("Unexpected panic message: {panic_msg}"),
                };

                assert!(
                    msg.contains("no such table: t2"),
                    "Expected panic message not found. Got: {msg}"
                );
            }
            Ok(_) => panic!("Expected query to panic, but it succeeded"),
        }
    }

    Ok(())
}

#[turso_macros::test]
fn test_read_wal_dumb_no_frames(tmp_db: TempDatabase) -> anyhow::Result<()> {
    maybe_setup_tracing();
    let _ = env_logger::try_init();
    let opts = tmp_db.db_opts;
    let db_path = {
        let tmp_db = tmp_db;
        let conn = tmp_db.connect_limbo();
        conn.close()?;
        tmp_db.path.clone()
    };
    // Second connection must recover from the WAL file. Last checksum should be filled correctly.
    {
        let tmp_db = TempDatabase::new_with_existent_with_opts(&db_path, opts);
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE t0 (x)")?;
        conn.close()?;
    }
    {
        let tmp_db = TempDatabase::new_with_existent_with_opts(&db_path, opts);
        let conn = tmp_db.connect_limbo();
        conn.execute("INSERT INTO t0(x) VALUES (1)")?;
        conn.close()?;
    }

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE a(z)")]
fn test_insert_with_column_names(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let result = conn.execute("INSERT INTO a VALUES (b.x)");

    match result {
        Ok(_) => panic!("Expected error but query succeeded."),
        Err(error) => {
            let error_msg = match error {
                LimboError::UndefinedColumn(msg) => msg,
                _ => panic!("Unexpected {error}"),
            };

            assert_eq!(error_msg, "no such column: b.x")
        }
    }

    Ok(())
}

#[turso_macros::test()]
fn delete_search_op_ignore_nulls(limbo: TempDatabase) {
    let conn = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, c INT);",
        "CREATE UNIQUE INDEX t_idx ON t(c);",
        "INSERT INTO t VALUES (NULL, NULL)",
        "DELETE FROM t WHERE c < -1;",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_that!(limbo_exec_rows(&conn, "SELECT * FROM t ORDER BY id"))
        .is_equal_to(vec![row![1, NULL]]);
}

#[turso_macros::test]
fn delete_eq_correct(limbo: TempDatabase) {
    let conn = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, c INT);",
        "CREATE UNIQUE INDEX t_idx ON t(c);",
        "INSERT INTO t VALUES (null, -1);",
        "INSERT INTO t VALUES (null, -2);",
        "UPDATE t SET c = NULL WHERE c = -1;",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_that!(limbo_exec_rows(&conn, "SELECT * FROM t ORDER BY id"))
        .is_equal_to(vec![row![1, NULL], row![2, -2]]);
}

#[turso_macros::test]
fn upsert_conflict(limbo: TempDatabase) {
    let conn = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, c INT UNIQUE, value INT);",
        "INSERT INTO t VALUES (1, 2, 100);",
        "INSERT INTO t VALUES (1, 2, 0) ON CONFLICT (c) DO UPDATE SET value = 42;",
    ] {
        conn.execute(sql).unwrap();
    }
    let rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT * FROM t");
    assert_eq!(rows, vec![(1, 2, 42)]);
}

#[test]
fn insert_continues_sqlite_created_mixed_case_autoincrement_sequence() -> anyhow::Result<()> {
    let tmp_dir = tempfile::TempDir::new()?;
    let db_path = tmp_dir.path().join("test.db");
    rusqlite::Connection::open(&db_path)?.execute_batch(
        "CREATE TABLE T1(a INTEGER PRIMARY KEY AUTOINCREMENT, b); \
         INSERT INTO T1(a, b) VALUES(40, 0); DELETE FROM T1",
    )?;

    let db = TempDatabase::new_with_existent(&db_path);
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO T1(b) VALUES(1)")?;
    conn.execute("INSERT INTO T1(b) VALUES(2), (3)")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM T1 ORDER BY a");
    assert_eq!(rows, vec![(41,), (42,), (43,)]);
    drop(conn);
    drop(db);

    let sqlite = rusqlite::Connection::open(&db_path)?;
    let sequences: Vec<(String, i64)> = sqlite
        .prepare("SELECT name, seq FROM sqlite_sequence")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    assert_eq!(sequences, vec![("T1".to_string(), 43)]);
    sqlite.execute("INSERT INTO T1(b) VALUES(4)", [])?;
    let last: i64 = sqlite.query_row("SELECT max(a) FROM T1", [], |row| row.get(0))?;
    assert_eq!(last, 44);
    Ok(())
}

#[turso_macros::test]
fn insert_returning_qualified_quoted_table(limbo: TempDatabase) {
    // Regression: qualified column refs in RETURNING (e.g. "users"."id")
    // failed with `no such table: users` when the table was created with
    // quoted identifiers, because INSERT stored the joined-table identifier
    // via `Name::to_string` (which preserves quotes) instead of normalizing
    // it like DELETE/UPDATE do.
    let conn = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(r#"CREATE TABLE "users" ("id" INTEGER PRIMARY KEY AUTOINCREMENT, "name" TEXT);"#)
        .unwrap();
    assert_that!(limbo_exec_rows(
        &conn,
        r#"INSERT INTO "users" ("name") VALUES ('ret') RETURNING "users"."id", "users"."name""#,
    ))
    .is_equal_to(vec![row![1, "ret"]]);
}

#[turso_macros::test(
    init_sql = "CREATE TABLE t(a INT, b INT, v INT GENERATED ALWAYS AS (a*2+b) VIRTUAL, c TEXT, d INT);"
)]
fn insert_select_temp_table_names_the_rowid_column(limbo: TempDatabase) {
    // A value for the rowid has no column in the table. Its column of the
    // ephemeral table gets the name that the column list gives it.
    let conn = limbo.connect_limbo();
    assert_that!(limbo_exec_rows(
        &conn,
        "EXPLAIN INSERT INTO t(rowid, d) SELECT rowid + 10, a FROM t",
    ))
    .has_comment_containing("=ephemeral(t).rowid");
}

#[turso_macros::test]
fn concurrent_writes_over_single_connection(limbo: TempDatabase) {
    const COUNT: usize = 16;
    let conn = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (x);").unwrap();
    let mut stmts = Vec::new();
    for _ in 0..COUNT {
        stmts.push(Some(
            conn.prepare("INSERT INTO t VALUES (1), (2) RETURNING x")
                .unwrap(),
        ));
    }
    let (mut errors, mut oks) = (0, 0);
    let mut iteration = 0;
    while stmts.iter().any(|x| x.is_some()) {
        for (stmt_idx, stmt_opt) in stmts.iter_mut().enumerate() {
            log::info!("it: {iteration}, stmt: {stmt_idx}");
            let Some(stmt) = stmt_opt else {
                continue;
            };
            match stmt.step() {
                Ok(StepResult::Done) => {
                    *stmt_opt = None;
                    oks += 1;
                }
                Err(LimboError::StatementsInProgress(_)) => {
                    // Only one write statement may run at a time on a
                    // connection; the rejection aborts this statement, so
                    // reset it and retry on a later round once the active
                    // writer has finished.
                    stmt.reset().unwrap();
                }
                Err(err) => {
                    println!("err: {err:?}");
                    *stmt_opt = None;
                    errors += 1;
                }
                _ => {}
            }
        }
        iteration += 1;
    }
    println!("errors: {errors}, oks: {oks}");

    // Every statement completes: blocked writers are rejected with
    // StatementsInProgress and succeed when retried after the active
    // writer finishes.
    assert_eq!((oks, errors), (COUNT, 0));
}

#[turso_macros::test]
fn concurrent_ddl_over_single_connection(limbo: TempDatabase) {
    const COUNT: usize = 16;
    let conn = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t (x);").unwrap();
    let mut stmts = Vec::new();
    for i in 0..COUNT {
        stmts.push(Some(
            conn.prepare(format!("CREATE TABLE t{i} (x)")).unwrap(),
        ));
    }
    let (mut errors, mut oks) = (0, 0);
    let mut iteration = 0;
    while stmts.iter().any(|x| x.is_some()) {
        for (stmt_idx, stmt_opt) in stmts.iter_mut().enumerate() {
            log::info!("it: {iteration}, stmt: {stmt_idx}");
            let Some(stmt) = stmt_opt else {
                continue;
            };
            match stmt.step() {
                Ok(StepResult::Done) => {
                    *stmt_opt = None;
                    oks += 1;
                }
                Err(err) => {
                    println!("err: {err:?}");
                    *stmt_opt = None;
                    errors += 1;
                }
                _ => {}
            }
        }
        iteration += 1;
    }
    println!("errors: {errors}, oks: {oks}");

    // all statement will be executed successfully - because turso return Busy error for all except one running statement
    // and later retry operation for the failed statements
    assert_eq!((oks, errors), (COUNT, 0));
}

#[turso_macros::test]
fn concurrent_reads_over_single_connection(limbo: TempDatabase) {
    let _ = env_logger::try_init();
    let conn1 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn1.execute("CREATE TABLE t (x);").unwrap();
    conn1.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();

    let mut stmt1 = conn1.prepare("SELECT * FROM t").unwrap();
    loop {
        match stmt1.step().unwrap() {
            StepResult::Row => {
                let mut stmt2 = conn1.prepare("SELECT * FROM t").unwrap();
                let mut rows = 0;
                loop {
                    match stmt2.step().unwrap() {
                        StepResult::Row => rows += 1,
                        StepResult::Done => break,
                        StepResult::IO => stmt2._io().step().unwrap(),
                        r => panic!("unexpected step result: {r:?}"),
                    }
                }
                assert_eq!(rows, 3);
            }
            StepResult::Done => break,
            StepResult::IO => stmt1._io().step().unwrap(),
            r => panic!("unexpected step result: {r:?}"),
        }
    }
}

#[turso_macros::test]
fn concurrent_commit_and_insert_over_single_connection(limbo: TempDatabase) {
    let _ = env_logger::try_init();
    let conn1 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn1.execute("CREATE TABLE t (x);").unwrap();

    conn1.execute("BEGIN").unwrap();
    let mut stmt1 = conn1
        .prepare("INSERT INTO t VALUES (1), (2), (3) RETURNING x")
        .unwrap();
    loop {
        match stmt1.step().unwrap() {
            StepResult::Row => {
                // COMMIT while a write statement is in progress is an
                // error-class BUSY rejection, mirroring SQLite's "cannot
                // commit transaction - SQL statements in progress". The
                // transaction stays open and unharmed.
                let mut stmt2 = conn1.prepare("COMMIT").unwrap();
                let err = loop {
                    match stmt2.step() {
                        Ok(StepResult::IO) => stmt2._io().step().unwrap(),
                        Err(err) => break err,
                        r => panic!("unexpected step result: {r:?}"),
                    }
                };
                assert!(
                    matches!(err, LimboError::StatementsInProgress(_)),
                    "expected StatementsInProgress, got {err:?}"
                );
            }
            StepResult::Done => break,
            StepResult::IO => stmt1._io().step().unwrap(),
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    let rows: Vec<(i64,)> = conn1.exec_rows("SELECT * FROM t");
    assert_eq!(rows, vec![(1,), (2,), (3,)]);
    conn1.execute("ROLLBACK").unwrap();
    let rows: Vec<(i64,)> = conn1.exec_rows("SELECT * FROM t");
    assert!(rows.is_empty());
}

#[turso_macros::test]
fn concurrent_rollback_and_insert_over_single_connection(limbo: TempDatabase) {
    let _ = env_logger::try_init();
    let conn1 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn1.execute("CREATE TABLE t (x);").unwrap();

    conn1.execute("BEGIN").unwrap();
    let mut stmt1 = conn1
        .prepare("INSERT INTO t VALUES (1), (2), (3) RETURNING x")
        .unwrap();
    loop {
        match stmt1.step().unwrap() {
            StepResult::Row => {
                // ROLLBACK while a write statement is in progress is an
                // error-class BUSY rejection: Turso cannot abort the
                // suspended writer the way SQLite does, so the rollback is
                // refused and the transaction stays open.
                let mut stmt2 = conn1.prepare("ROLLBACK").unwrap();
                let err = loop {
                    match stmt2.step() {
                        Ok(StepResult::IO) => stmt2._io().step().unwrap(),
                        Err(err) => break err,
                        r => panic!("unexpected step result: {r:?}"),
                    }
                };
                assert!(
                    matches!(err, LimboError::StatementsInProgress(_)),
                    "expected StatementsInProgress, got {err:?}"
                );
            }
            StepResult::Done => break,
            StepResult::IO => stmt1._io().step().unwrap(),
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    let rows: Vec<(i64,)> = conn1.exec_rows("SELECT * FROM t");
    assert_eq!(rows, vec![(1,), (2,), (3,)]);
    conn1.execute("COMMIT").unwrap();
    let rows: Vec<(i64,)> = conn1.exec_rows("SELECT * FROM t");
    assert_eq!(rows, vec![(1,), (2,), (3,)]);
}

#[test]
fn test_unique_complex_key() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    {
        let connection = rusqlite::Connection::open(&db_path).unwrap();
        connection
            .execute("CREATE TABLE t(a, b, c, UNIQUE (b, a));", ())
            .unwrap();
        connection
            .execute("INSERT INTO t VALUES ('1', '2', 'a'), ('3', '4', 'b');", ())
            .unwrap();
    }

    let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn = tmp_db.connect_limbo();

    let rows: Vec<(String, String, String)> = conn.exec_rows("SELECT * FROM t");
    assert_eq!(
        rows,
        vec![
            ("1".to_string(), "2".to_string(), "a".to_string()),
            ("3".to_string(), "4".to_string(), "b".to_string()),
        ]
    );
    let rows: Vec<(String, String)> = conn.exec_rows("SELECT a, b FROM t");
    assert_eq!(
        rows,
        vec![
            ("1".to_string(), "2".to_string()),
            ("3".to_string(), "4".to_string()),
        ]
    );

    let rows: Vec<(String,)> = conn.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![("1".to_string(),), ("3".to_string(),)]);

    let rows: Vec<(String,)> = conn.exec_rows("SELECT b FROM t");
    assert_eq!(rows, vec![("2".to_string(),), ("4".to_string(),)]);
}

#[turso_macros::test]
fn test_conflict_autocommit(limbo: TempDatabase) {
    let _ = env_logger::try_init();
    let conn1 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn2 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn1
        .execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y);")
        .unwrap();
    conn1.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    assert!(matches!(
        conn1.execute("INSERT INTO t VALUES (1, 0)").unwrap_err(),
        LimboError::Constraint(_)
    ));
    conn2.execute("INSERT INTO t VALUES (2, 20)").unwrap();
    assert_that!(limbo_exec_rows(&conn1, "SELECT * FROM t"))
        .is_equal_to(vec![row![1, 10], row![2, 20]]);
    assert_that!(limbo_exec_rows(&conn2, "SELECT * FROM t"))
        .is_equal_to(vec![row![1, 10], row![2, 20]]);
}

#[turso_macros::test]
fn test_conflict_multi_insert_autocommit(limbo: TempDatabase) {
    let _ = env_logger::try_init();
    let conn1 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn2 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn1
        .execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y);")
        .unwrap();
    conn1.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    assert!(matches!(
        conn1
            .execute("INSERT INTO t VALUES (2, 20), (1, 0), (3, 30)")
            .unwrap_err(),
        LimboError::Constraint(_)
    ));
    conn2.execute("INSERT INTO t VALUES (4, 40)").unwrap();
    assert_that!(limbo_exec_rows(&conn1, "SELECT * FROM t"))
        .is_equal_to(vec![row![1, 10], row![4, 40]]);
    assert_that!(limbo_exec_rows(&conn2, "SELECT * FROM t"))
        .is_equal_to(vec![row![1, 10], row![4, 40]]);
}

#[turso_macros::test]
fn test_conflict_inside_txn(limbo: TempDatabase) {
    let _ = env_logger::try_init();
    let conn1 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn2 = limbo
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn1
        .execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y);")
        .unwrap();
    conn1.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    conn1.execute("BEGIN").unwrap();
    conn1.execute("INSERT INTO t VALUES (2, 20)").unwrap();
    assert!(matches!(
        conn1.execute("INSERT INTO t VALUES (1, 0)").unwrap_err(),
        LimboError::Constraint(_)
    ));
    conn1.execute("INSERT INTO t VALUES (3, 30)").unwrap();
    conn1.execute("COMMIT").unwrap();
    conn2.execute("INSERT INTO t VALUES (4, 40)").unwrap();
    assert_that!(limbo_exec_rows(&conn1, "SELECT * FROM t")).is_equal_to(vec![
        row![1, 10],
        row![2, 20],
        row![3, 30],
        row![4, 40],
    ]);
    assert_that!(limbo_exec_rows(&conn2, "SELECT * FROM t")).is_equal_to(vec![
        row![1, 10],
        row![2, 20],
        row![3, 30],
        row![4, 40],
    ]);
}

#[turso_macros::test]
fn test_savepoint_rollback_uses_current_wal_snapshot(limbo: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn1 = limbo.db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let conn2 = limbo.db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    conn1.execute("CREATE TABLE t (u1 TEXT UNIQUE, u2 INTEGER UNIQUE, payload TEXT)")?;
    for i in 1..=8 {
        conn1.execute(format!("INSERT INTO t VALUES ('u{i}', {i}, 'base')"))?;
    }

    // Leave conn1's local WAL snapshot behind the committed frames added by conn2.
    for i in 9..=20 {
        conn2.execute(format!("INSERT INTO t VALUES ('u{i}', {i}, 'from_conn2')"))?;
    }

    conn1.execute("SAVEPOINT sp")?;
    let payload = "X".repeat(4000);
    assert!(matches!(
        conn1.execute(format!(
            "UPDATE t SET payload = '{payload}', u2 = CASE WHEN u2 = 20 THEN 1 ELSE u2 END WHERE TRUE"
        )),
        Err(LimboError::Constraint(_))
    ));
    conn1.execute("ROLLBACK TO sp")?;
    conn1.execute("RELEASE sp")?;

    let count: Vec<(i64,)> = conn1.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(count, vec![(20,)]);
    let integrity: Vec<(String,)> = conn1.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

#[test]
fn test_reopen_database_wal_restart() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    tracing::info!("path: {:?}", db_path);
    {
        let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
        let conn1 = tmp_db.connect_limbo();
        conn1.execute("CREATE TABLE t (x);").unwrap();
        conn1
            .execute("INSERT INTO t VALUES (randomblob(1000000))")
            .unwrap();
        conn1
            .execute("INSERT INTO t VALUES (randomblob(1000000))")
            .unwrap();
        conn1
            .execute("INSERT INTO t VALUES (randomblob(1000000))")
            .unwrap();
        conn1
            .execute("INSERT INTO t VALUES (randomblob(2000000))")
            .unwrap();

        conn1.execute("PRAGMA wal_checkpoint(RESTART)").unwrap();

        conn1.execute("CREATE TABLE q(x)").unwrap();
        println!(
            "create table err: {:?}",
            conn1.execute("CREATE TABLE q(x)").unwrap_err()
        );
    }
    // reopen database
    {
        let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
        let conn2 = tmp_db.connect_limbo();
        println!("rows: {:?}", limbo_exec_rows(&conn2, "SELECT * FROM q"));
    }
}

#[cfg(target_os = "linux")]
#[test]
/// Test for a bug found by whopper
/// It is slightly fragile and can be removed if it will be unclear how to maintain it
///
/// Here, we simulate BusySnapshot condition when during IO in between of begin_read_tx and begin_write_tx, another connection commited some change
fn test_busy_snapshot_immediate() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    tracing::info!("path: {:?}", db_path);
    let tmp_db = TempDatabase::builder()
        .with_db_path(&db_path)
        .with_io_uring(true)
        .build();
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();
    let mut stmt1 = conn1.prepare("CREATE TABLE t1(x)").unwrap();
    let mut stmt2 = conn2.prepare("CREATE TABLE t2(x)").unwrap();

    // stmt1 will yield with IO as it needs to allocate first page
    let result = stmt1.step();
    assert!(matches!(result, Ok(StepResult::IO)));

    // run stmt2 to completion and commit changes
    loop {
        tmp_db.io.step().unwrap();
        let result = stmt2.step();
        match result {
            Ok(StepResult::IO) => continue,
            Ok(StepResult::Done) => break,
            result => panic!("unexpected result: {result:?}"),
        }
    }
    drop(stmt2);

    // stmt1 WAL view is stale - so it is return Busy error
    // (as we didn't have any transaction started before - turso return Busy result so top-level executor will retry statement implicitly)
    let result = stmt1.step();
    assert!(matches!(result, Ok(StepResult::Busy)));
    drop(stmt1);

    conn1.execute("CREATE TABLE t1(x)").unwrap();

    let rows = limbo_exec_rows(&conn1, "SELECT name FROM sqlite_master");
    assert_that!(rows).is_equal_to(vec![row!["t2"], row!["t1"]]);
}

#[test]
/// Test for a bug found by whopper
/// It is slightly fragile and can be removed if it will be unclear how to maintain it
///
/// Here, we simulate BusySnapshot condition when transaction upgraded in the middle, but since its started another connection commited changes
fn test_busy_snapshot_txn_upgrade() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    tracing::info!("path: {:?}", db_path);
    let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();
    conn1.execute("CREATE TABLE t(x)").unwrap();
    conn1.execute("BEGIN").unwrap();
    conn1.execute("SELECT * FROM t").unwrap();
    let mut stmt1 = conn1.prepare("INSERT INTO t VALUES (1)").unwrap();
    let mut stmt2 = conn2.prepare("INSERT INTO t VALUES (2)").unwrap();

    loop {
        let result = stmt2.step();
        match result {
            Ok(StepResult::IO) => continue,
            Ok(StepResult::Done) => break,
            result => panic!("unexpected result: {result:?}"),
        }
    }
    drop(stmt2);

    // stmt1 WAL view is stale - so it is return Busy error
    let result = stmt1.step();
    println!("result: {result:?}");
    assert!(matches!(result, Err(LimboError::BusySnapshot)));
    drop(stmt1);
}

#[test]
/// Test for a bug found by whopper
/// It is slightly fragile and can be removed if it will be unclear how to maintain it
///
/// Here, we check that page cache will not be reused for last checkpoint because it is stale (insert happened since last statement over connection)
/// The tricky part is that auto-checkpoint happens in between which can result in reuse of a page if checkpoint epoch do not properly incremented during auto-checkpoint
fn test_auto_checkpoint_restart() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    tracing::info!("path: {:?}", db_path);
    let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();

    tracing::info!("conn: 1: create_new_table_1");
    conn1.execute("CREATE TABLE t1(x)").unwrap();

    tracing::info!("conn: 1: insert");
    conn1.execute("INSERT INTO t1 VALUES (1)").unwrap();

    tracing::info!("conn: 2: select_sqlite_master");
    let mut stmt = conn2.prepare("SELECT * FROM sqlite_master").unwrap();
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => break,
            _ => continue,
        }
    }

    tracing::info!("conn: 1: checkpoint");
    conn1.execute("PRAGMA wal_checkpoint(RESTART)").unwrap();

    loop {
        match stmt.step() {
            Ok(StepResult::Done) => break,
            _ => continue,
        }
    }

    tracing::info!("conn: 1: insert");
    conn1.execute("CREATE TABLE t2(x)").unwrap();

    tracing::info!("conn: 2: checkpoint");
    conn2.execute("PRAGMA wal_checkpoint(RESTART)").unwrap();
}

#[test]
fn test_wal_truncate_checkpoint() {
    let mut stop = false;
    for interrupt_at in 1.. {
        tracing::info!("interrupt_at: {}", interrupt_at);
        if stop {
            break;
        }
        let _ = env_logger::try_init();
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        tracing::info!("path: {:?}", db_path);
        let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
        let conn1 = tmp_db.connect_limbo();
        let conn2 = tmp_db.connect_limbo();

        tracing::info!("conn: 1: create_new_table_1");
        conn1.execute("CREATE TABLE t1(x)").unwrap();

        tracing::info!("conn: 1: insert");
        conn1.execute("INSERT INTO t1 VALUES (1)").unwrap();
        conn1.execute("INSERT INTO t1 VALUES (2)").unwrap();
        conn1.execute("INSERT INTO t1 VALUES (3)").unwrap();

        tracing::info!("conn: 1: wal truncate: start");
        let mut stmt = conn1.prepare("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        for _ in 0..interrupt_at {
            let result = stmt.step().unwrap();
            if matches!(result, StepResult::Done) {
                stop = true;
                break;
            }
        }

        tracing::info!("conn: 2: insert");
        let _ = conn2.execute("INSERT INTO t1 VALUES (4)");
        let _ = conn2.execute("INSERT INTO t1 VALUES (5)");
        let _ = conn2.execute("INSERT INTO t1 VALUES (6)");

        tracing::info!("conn: 1: wal truncate: finish");
        loop {
            match stmt.step() {
                Ok(StepResult::Done) | Err(_) => break,
                _ => continue,
            }
        }

        tracing::info!("conn: 1: integrity check");
        conn1.execute("PRAGMA integrity_check").unwrap();
    }
}

#[test]
fn test_empty_wal_truncate_checkpoint() {
    let mut stop = false;
    for interrupt_at in 1.. {
        tracing::info!("interrupt_at: {}", interrupt_at);
        if stop {
            break;
        }
        let _ = env_logger::try_init();
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        tracing::info!("path: {:?}", db_path);
        let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
        let conn1 = tmp_db.connect_limbo();
        let conn2 = tmp_db.connect_limbo();

        tracing::info!("conn: 1: create_new_table_1");
        conn1.execute("CREATE TABLE t1(x)").unwrap();

        tracing::info!("conn: 1: make sure wal is empty");
        conn1.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        tracing::info!("conn: 1: wal truncate: start");
        let mut stmt = conn1.prepare("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        for _ in 0..interrupt_at {
            let result = stmt.step().unwrap();
            if matches!(result, StepResult::Done) {
                stop = true;
                break;
            }
        }

        tracing::info!("conn: 2: insert");
        let _ = conn2.execute("INSERT INTO t1 VALUES (4)");
        let _ = conn2.execute("INSERT INTO t1 VALUES (5)");
        let _ = conn2.execute("INSERT INTO t1 VALUES (6)");

        tracing::info!("conn: 1: wal truncate: finish");
        loop {
            match stmt.step() {
                Ok(StepResult::Done) | Err(_) => break,
                _ => continue,
            }
        }

        tracing::info!("conn: 1: integrity check");
        conn1.execute("PRAGMA integrity_check").unwrap();
    }
}

#[test]
fn test_mvcc_reader_stale_snapshot_after_schema_updated_returns_ok() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    tracing::info!("path: {:?}", db_path);
    let tmp_db = TempDatabase::builder()
        .with_db_path(&db_path)
        .with_mvcc(true)
        .build();
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();
    // Setup: create initial table
    conn1
        .execute("CREATE TABLE t (key TEXT PRIMARY KEY, value TEXT)")
        .unwrap();
    // conn1: Start a CONCURRENT transaction
    conn1.execute("BEGIN CONCURRENT").unwrap();
    // Do something to establish the MVCC snapshot, we do not write anything so that tx
    // is read only which would not trigger SchemaUpdated
    conn1.execute("SELECT * FROM t").unwrap();
    // conn2: Modify schema while conn1's CONCURRENT transaction is active
    conn2.execute("CREATE TABLE t2 (x)").unwrap();
    // conn1: A read-only transaction can commit even though the schema changed.
    let commit_result = conn1.execute("COMMIT");
    assert!(matches!(commit_result, Ok(())));

    // conn2: Insert a row and commit (this happens AFTER conn1's original snapshot)
    conn2
        .execute("INSERT INTO t VALUES ('test_key', 'test_value')")
        .unwrap();

    // conn1: Start a new CONCURRENT transaction. It must get a fresh
    // snapshot after the earlier transaction committed.
    conn1.execute("BEGIN CONCURRENT").unwrap();

    // conn1: SELECT should see the row inserted by conn2.
    let rows: Vec<(String, String)> = conn1.exec_rows("SELECT * FROM t WHERE key = 'test_key'");

    assert_eq!(
        rows,
        vec![("test_key".to_string(), "test_value".to_string())]
    );

    conn1.execute("COMMIT").unwrap();
}

#[test]
fn test_mvcc_writer_stale_snapshot_after_schema_updated() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    tracing::info!("path: {:?}", db_path);
    let tmp_db = TempDatabase::builder()
        .with_db_path(&db_path)
        .with_mvcc(true)
        .build();
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();
    // Setup: create initial table
    conn1
        .execute("CREATE TABLE t (key TEXT PRIMARY KEY, value TEXT)")
        .unwrap();
    // conn1: Start a CONCURRENT transaction
    conn1.execute("BEGIN CONCURRENT").unwrap();
    // Insert something so that we trigger schema updated
    conn1
        .execute("INSERT INTO t VALUES ('foo', 'var')")
        .unwrap();
    // conn2: Modify schema while conn1's CONCURRENT transaction is active.
    conn2.execute("CREATE TABLE t2 (x)").unwrap();
    // conn1: COMMIT should fail because its writer snapshot predates the schema change.
    let commit_result = conn1.execute("COMMIT");
    assert!(matches!(commit_result, Err(LimboError::SchemaConflict)));

    // conn2: Insert a row and commit (this happens AFTER conn1's original snapshot)
    conn2
        .execute("INSERT INTO t VALUES ('test_key', 'test_value')")
        .unwrap();

    // conn1: Start a new CONCURRENT transaction. It must get a fresh
    // snapshot after the earlier transaction committed.
    conn1.execute("BEGIN CONCURRENT").unwrap();

    // conn1: SELECT should see the row inserted by conn2.
    let rows: Vec<(String, String)> = conn1.exec_rows("SELECT * FROM t WHERE key = 'test_key'");

    assert_eq!(
        rows,
        vec![("test_key".to_string(), "test_value".to_string())]
    );

    conn1.execute("COMMIT").unwrap();
}

/// Test materialized view population with enough rows to trigger btree page splits.
///
/// This test exposes a bug where the matview code doesn't properly handle
/// btree operations during page splits, causing rows to be silently lost.
/// The bug triggers around row 193 with 500-byte content - the matview stops
/// accepting new rows and freezes at 192.
///
/// Key conditions:
/// - TEXT PRIMARY KEY (not INTEGER)
/// - 500+ byte content column
/// - Each INSERT in a separate connection (simulating CLI usage)
#[turso_macros::test(views)]
fn test_matview_row_loss_during_btree_split(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // Create table with TEXT PRIMARY KEY and content column
    common::run_query(
        &tmp_db,
        &conn,
        "CREATE TABLE t (id TEXT PRIMARY KEY, title TEXT, content TEXT)",
    )?;
    common::run_query(
        &tmp_db,
        &conn,
        "CREATE MATERIALIZED VIEW v AS SELECT id, title FROM t",
    )?;

    // Insert 250 rows with 500-byte content
    // Each insert uses a fresh connection to simulate CLI behavior
    let content = "x".repeat(500);
    for i in 1..=250 {
        let insert_conn = tmp_db.connect_limbo();
        let insert_sql = format!("INSERT INTO t VALUES ('id{i}', 'title {i}', '{content}')");
        common::run_query(&tmp_db, &insert_conn, &insert_sql)?;
    }

    // Check counts with fresh connection
    let check_conn = tmp_db.connect_limbo();

    let mut table_count = 0i64;
    match check_conn.query("SELECT COUNT(*) FROM t") {
        Ok(Some(ref mut rows)) => loop {
            match rows.step()? {
                StepResult::Row => {
                    table_count = rows.row().unwrap().get::<i64>(0).unwrap();
                }
                StepResult::IO => rows._io().step()?,
                StepResult::Done => break,
                _ => {}
            }
        },
        Ok(None) => {}
        Err(e) => return Err(e.into()),
    }

    let mut view_count = 0i64;
    match check_conn.query("SELECT COUNT(*) FROM v") {
        Ok(Some(ref mut rows)) => loop {
            match rows.step()? {
                StepResult::Row => {
                    view_count = rows.row().unwrap().get::<i64>(0).unwrap();
                }
                StepResult::IO => rows._io().step()?,
                StepResult::Done => break,
                _ => {}
            }
        },
        Ok(None) => {}
        Err(e) => return Err(e.into()),
    }

    assert_eq!(
        table_count, view_count,
        "Materialized view row count ({view_count}) doesn't match table row count ({table_count}). \
         Rows were lost during btree page splits.",
    );

    Ok(())
}

/// Node-owned hidden state and its automatic indexes must be rediscovered
/// from sqlite_schema after opening a new Database object.
#[turso_macros::test(views)]
fn test_matview_node_state_survives_reopen(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE node_a(k INTEGER)")?;
    conn.execute("CREATE TABLE node_b(k INTEGER)")?;
    conn.execute("INSERT INTO node_a VALUES (1)")?;
    conn.execute("INSERT INTO node_b VALUES (1)")?;
    conn.execute(
        "CREATE MATERIALIZED VIEW node_catalog AS
         SELECT COUNT(*) FROM node_a
         UNION ALL
         SELECT node_a.k FROM node_a JOIN node_b ON node_a.k = node_b.k",
    )?;
    drop(conn);

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, tmp_db.db_opts);
    let conn = reopened.connect_limbo();
    conn.execute("INSERT INTO node_a VALUES (2)")?;
    conn.execute("INSERT INTO node_b VALUES (2)")?;

    let rows = limbo_exec_rows(&conn, "SELECT * FROM node_catalog ORDER BY 1");
    assert_eq!(
        rows,
        vec![
            vec![RValue::Integer(1)],
            vec![RValue::Integer(2)],
            vec![RValue::Integer(2)],
        ]
    );
    let integrity = limbo_exec_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(integrity, vec![vec![RValue::Text("ok".into())]]);
    Ok(())
}

/// Base-table subscriptions for a derived relational plan must be rebuilt
/// recursively from sqlite_schema after reopen. Otherwise the DAG still
/// compiles, but mutations to the UNION ALL leaves never trigger it.
#[turso_macros::test(views)]
fn test_matview_derived_union_aggregate_survives_reopen(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    {
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE derived_a(id INTEGER PRIMARY KEY, value INTEGER)")?;
        conn.execute("CREATE TABLE derived_b(id INTEGER PRIMARY KEY, value INTEGER)")?;
        conn.execute("INSERT INTO derived_a VALUES (1, 10), (2, 20)")?;
        conn.execute("INSERT INTO derived_b VALUES (1, 10)")?;
        conn.execute(
            "CREATE MATERIALIZED VIEW derived_grouped AS
             SELECT value, COUNT(*) AS count
             FROM (
               SELECT value FROM derived_a
               UNION ALL
               SELECT value FROM derived_b
             )
             GROUP BY value",
        )?;
        conn.close()?;
    }

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, tmp_db.db_opts);
    let conn = reopened.connect_limbo();
    conn.execute("INSERT INTO derived_b VALUES (2, 20)")?;
    conn.execute("UPDATE derived_a SET value = 30 WHERE id = 1")?;
    conn.execute("DELETE FROM derived_b WHERE id = 1")?;

    let rows = limbo_exec_rows(
        &conn,
        "SELECT value, count FROM derived_grouped ORDER BY value",
    );
    assert_eq!(
        rows,
        vec![
            vec![RValue::Integer(20), RValue::Integer(2)],
            vec![RValue::Integer(30), RValue::Integer(1)],
        ]
    );
    let integrity = limbo_exec_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(integrity, vec![vec![RValue::Text("ok".into())]]);
    Ok(())
}

/// Schema reload must reconstruct materialized views in dependency order, and
/// commit maintenance must preserve that order after reopening the database.
#[turso_macros::test(views)]
fn test_matview_dependency_chain_survives_reopen(tmp_db: TempDatabase) -> anyhow::Result<()> {
    {
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE chain_base(id INTEGER PRIMARY KEY, value INTEGER)")?;
        conn.execute("INSERT INTO chain_base VALUES (1, 10), (2, 10), (3, 20)")?;
        conn.execute(
            "CREATE MATERIALIZED VIEW chain_rows AS
             SELECT value FROM chain_base WHERE value > 0",
        )?;
        conn.execute(
            "CREATE MATERIALIZED VIEW chain_counts AS
             SELECT value, COUNT(*) AS count FROM chain_rows GROUP BY value",
        )?;
        conn.execute(
            "CREATE MATERIALIZED VIEW chain_scores AS
             SELECT value, count * 10 AS score FROM chain_counts",
        )?;
        conn.close()?;
    }

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, tmp_db.db_opts);
    let conn = reopened.connect_limbo();
    conn.execute("INSERT INTO chain_base VALUES (4, 10), (5, 30)")?;
    conn.execute("UPDATE chain_base SET value = 30 WHERE id = 3")?;
    conn.execute("DELETE FROM chain_base WHERE id = 1")?;

    let rows = limbo_exec_rows(
        &conn,
        "SELECT value, score FROM chain_scores ORDER BY value",
    );
    assert_eq!(
        rows,
        vec![
            vec![RValue::Integer(10), RValue::Integer(20)],
            vec![RValue::Integer(30), RValue::Integer(20)],
        ]
    );
    let integrity = limbo_exec_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(integrity, vec![vec![RValue::Text("ok".into())]]);
    Ok(())
}

/// View deltas are captured in op_insert/op_delete as rows are written, so an
/// aborted statement must rewind its captures: the statement's btree writes
/// roll back, and any delta left behind would be applied to the view at the
/// next successful commit as a phantom change.
#[turso_macros::test(views)]
fn test_matview_aborted_statement_deltas_are_rewound(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1,'x')")?;
    conn.execute("CREATE MATERIALIZED VIEW v AS SELECT a, b FROM t")?;

    // Multi-row INSERT that aborts on the second row's UNIQUE violation:
    // the first row's captured insert must not survive.
    assert!(conn
        .execute("INSERT INTO t VALUES (2,'ok'), (1,'conflict')")
        .is_err());
    let rows = limbo_exec_rows(&conn, "SELECT a FROM v ORDER BY a");
    assert_eq!(rows, vec![vec![RValue::Integer(1)]]);

    // Rowid-alias UPDATE that aborts after already relocating the first row:
    // the captured delete+insert pair must not survive.
    conn.execute("INSERT INTO t VALUES (3,'y')")?;
    assert!(conn.execute("UPDATE t SET a = 100 WHERE 1").is_err());
    let rows = limbo_exec_rows(&conn, "SELECT a FROM v ORDER BY a");
    assert_eq!(
        rows,
        vec![vec![RValue::Integer(1)], vec![RValue::Integer(3)]]
    );

    Ok(())
}

/// A CREATE MATERIALIZED VIEW whose definition is rejected must fail at
/// translate time, before the CREATE program allocates btree pages. Failing
/// later (inside ParseSchema) aborts the statement after pages were allocated
/// and leaves stale in-memory schema entries behind; when those pages are
/// reused by the next view, integrity_check reports pages referenced multiple
/// times.
#[turso_macros::test(views)]
fn test_matview_rejected_create_leaves_database_intact(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1,'x')")?;

    // Rejected by the VDBE maintenance gate.
    assert!(conn
        .execute("CREATE MATERIALIZED VIEW bad1 AS SELECT group_concat(a) FROM t GROUP BY b")
        .is_err());

    conn.execute("CREATE MATERIALIZED VIEW v AS SELECT a, b FROM t")?;
    conn.execute("INSERT INTO t VALUES (2,'y')")?;

    let rows = limbo_exec_rows(&conn, "SELECT a FROM v ORDER BY a");
    assert_eq!(
        rows,
        vec![vec![RValue::Integer(1)], vec![RValue::Integer(2)]]
    );

    // Negative literals in WHERE were rejected by the retired circuit
    // compiler; the VDBE codegen supports them.
    conn.execute("CREATE MATERIALIZED VIEW v_neg AS SELECT a, b FROM t WHERE a < -2")?;
    conn.execute("INSERT INTO t VALUES (-5,'neg'), (3,'pos')")?;
    let rows = limbo_exec_rows(&conn, "SELECT a FROM v_neg");
    assert_eq!(rows, vec![vec![RValue::Integer(-5)]]);

    let rows = limbo_exec_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows, vec![vec![RValue::Text("ok".into())]]);

    Ok(())
}

/// Same-transaction reads of a materialized view must see the transaction's
/// own uncommitted changes: the view's maintenance program runs in emit mode
/// over the captured deltas and overlays the committed btree contents.
#[turso_macros::test(views)]
fn test_matview_read_your_own_writes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER)")?;
    conn.execute("INSERT INTO t VALUES (1, 10), (2, 20)")?;
    conn.execute("CREATE MATERIALIZED VIEW v AS SELECT a, b + 1 AS b1 FROM t WHERE b >= 20")?;

    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (3, 30)")?;
    conn.execute("UPDATE t SET b = 25 WHERE a = 1")?;
    conn.execute("DELETE FROM t WHERE a = 2")?;

    // Uncommitted state: rows (1,25) and (3,30) match the filter.
    let rows = limbo_exec_rows(&conn, "SELECT a, b1 FROM v ORDER BY a");
    assert_eq!(
        rows,
        vec![
            vec![RValue::Integer(1), RValue::Integer(26)],
            vec![RValue::Integer(3), RValue::Integer(31)],
        ]
    );

    conn.execute("ROLLBACK")?;
    let rows = limbo_exec_rows(&conn, "SELECT a, b1 FROM v ORDER BY a");
    assert_eq!(rows, vec![vec![RValue::Integer(2), RValue::Integer(21)]]);

    Ok(())
}

/// A join pair introduced by both sides of the join changing in the same
/// transaction is counted once: the dL x dR overlap term cancels the
/// double-count from joining each side's delta against the other side's
/// post-change btree.
#[turso_macros::test(views)]
fn test_matview_join_both_sides_one_txn(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE jl (id INTEGER PRIMARY KEY, k INTEGER, a TEXT)")?;
    conn.execute("CREATE TABLE jr (id INTEGER PRIMARY KEY, k INTEGER, b TEXT)")?;
    conn.execute(
        "CREATE MATERIALIZED VIEW vj AS SELECT jl.a, jr.b FROM jl JOIN jr ON jl.k = jr.k",
    )?;

    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO jl VALUES (1, 5, 'l')")?;
    conn.execute("INSERT INTO jr VALUES (1, 5, 'r')")?;
    conn.execute("COMMIT")?;
    let rows = limbo_exec_rows(&conn, "SELECT * FROM vj");
    assert_eq!(
        rows,
        vec![vec![RValue::Text("l".into()), RValue::Text("r".into())]]
    );

    conn.execute("BEGIN")?;
    conn.execute("UPDATE jl SET a = 'lx'")?;
    conn.execute("UPDATE jr SET b = 'rx'")?;
    conn.execute("COMMIT")?;
    let rows = limbo_exec_rows(&conn, "SELECT * FROM vj");
    assert_eq!(
        rows,
        vec![vec![RValue::Text("lx".into()), RValue::Text("rx".into())]]
    );

    conn.execute("BEGIN")?;
    conn.execute("DELETE FROM jl")?;
    conn.execute("DELETE FROM jr")?;
    conn.execute("COMMIT")?;
    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM vj");
    assert_eq!(rows, vec![vec![RValue::Integer(0)]]);

    let rows = limbo_exec_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows, vec![vec![RValue::Text("ok".into())]]);

    Ok(())
}

/// Aggregate payloads and independently collated value multisets must survive
/// closing and reopening the database.
#[turso_macros::test(views)]
fn test_matview_aggregate_state_survives_reopen(tmp_db: TempDatabase) -> anyhow::Result<()> {
    {
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE t (g TEXT, x INTEGER, y TEXT COLLATE NOCASE)")?;
        conn.execute("INSERT INTO t VALUES ('a', 1, 'A'), ('a', 2, 'a'), ('b', 10, 'B')")?;
        conn.execute(
            "CREATE MATERIALIZED VIEW v AS
             SELECT g, COUNT(*) AS cnt, SUM(x) AS sx, MIN(x) AS mn,
                    COUNT(DISTINCT y) AS distinct_y
             FROM t GROUP BY g",
        )?;
        conn.close()?;
    }

    let db2 = turso_core::Database::open_file_with_flags(
        tmp_db.io.clone(),
        tmp_db.path.to_str().unwrap(),
        tmp_db.db_flags,
        tmp_db.db_opts,
        None,
        std::sync::Arc::new(SqliteDialect),
    )?;
    let conn = db2.connect(ConnectOpts::new(SessionRole::Superuser))?;

    // Deleting x=1 retracts the current minimum. Its NOCASE value is a
    // duplicate of the surviving "a", so the distinct count stays at two.
    conn.execute("INSERT INTO t VALUES ('a', 100, 'C')")?;
    conn.execute("DELETE FROM t WHERE x = 10")?;
    conn.execute("DELETE FROM t WHERE x = 1")?;

    let rows = limbo_exec_rows(&conn, "SELECT g, cnt, sx, mn, distinct_y FROM v ORDER BY g");
    assert_eq!(
        rows,
        vec![vec![
            RValue::Text("a".into()),
            RValue::Integer(2),
            RValue::Integer(102),
            RValue::Integer(2),
            RValue::Integer(2),
        ]]
    );

    let rows = limbo_exec_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows, vec![vec![RValue::Text("ok".into())]]);

    Ok(())
}

#[turso_macros::test(views)]
fn test_delete_all_updates_dependent_materialized_view(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    common::run_query(
        &tmp_db,
        &conn,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, title TEXT)",
    )?;
    common::run_query(
        &tmp_db,
        &conn,
        "CREATE MATERIALIZED VIEW v AS SELECT id, title FROM t",
    )?;
    common::run_query(
        &tmp_db,
        &conn,
        "WITH RECURSIVE c(x) AS (
            VALUES(1) UNION ALL SELECT x + 1 FROM c WHERE x < 300
         ) INSERT INTO t SELECT x, printf('title-%d', x) FROM c",
    )?;

    common::run_query(&tmp_db, &conn, "DELETE FROM t")?;
    assert_that!(limbo_exec_rows(&conn, "SELECT * FROM t")).is_empty();
    assert_that!(limbo_exec_rows(&conn, "SELECT * FROM v")).is_empty();

    common::run_query(&tmp_db, &conn, "INSERT INTO t VALUES(301, 'after-clear')")?;
    assert_that!(limbo_exec_rows(&conn, "SELECT id, title FROM v"))
        .is_equal_to(vec![row![301, "after-clear"]]);
    Ok(())
}

/// Regression test for simulator seed 867: UPDATE on an attached database table
/// that changes the primary key (rowid) while a UNIQUE index exists would use
/// the wrong database_id (0 instead of the attached db) for OpenWrite cursors,
/// causing "short read on page" or "IdxDelete: no matching index entry found".
#[turso_macros::test]
fn test_update_pk_on_attached_table_with_unique_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    let aux_path = tmp_db
        .path
        .parent()
        .unwrap()
        .join("aux_update.db")
        .to_string_lossy()
        .to_string();
    conn.execute(format!("ATTACH '{aux_path}' AS aux1"))?;
    conn.execute("CREATE TABLE aux1.t1 (pk INTEGER PRIMARY KEY, extra TEXT UNIQUE)")?;
    conn.execute("INSERT INTO aux1.t1 VALUES (1, 'a'), (2, 'b')")?;
    conn.execute("UPDATE aux1.t1 SET pk = 100 WHERE pk = 2")?;

    assert_that!(limbo_exec_rows(
        &conn,
        "SELECT pk, extra FROM aux1.t1 ORDER BY pk"
    ))
    .is_equal_to(vec![row![1, "a"], row![100, "b"]]);

    Ok(())
}

/// Regression test: UPDATE t SET v=v in MVCC mode should not delete rows.
/// When UPDATE sets a column to its own value (a no-op update), the row count
/// should remain unchanged. Previously this caused count(*) to return 0.
/// The bug reproduces when MVCC is enabled *after* table creation and inserts.
#[test]
fn test_mvcc_update_set_self_does_not_delete_rows() {
    let _ = env_logger::try_init();
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let tmp_db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn = tmp_db.connect_limbo();

    // Create table and insert data BEFORE enabling MVCC
    conn.execute("CREATE TABLE t(v)").unwrap();
    conn.execute("INSERT INTO t VALUES('hello')").unwrap();

    // Switch to MVCC journal mode after data exists
    conn.pragma_update("journal_mode", "'mvcc'")
        .expect("enable mvcc");

    // Self-update: SET v=v should be a no-op
    conn.execute("UPDATE t SET v=v").unwrap();

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1, "UPDATE t SET v=v should not delete the row");

    // Also verify the actual data is intact
    let rows: Vec<(String,)> = conn.exec_rows("SELECT v FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "hello");
}

/// Regression test: when a statement writes to the main DB and reads from an
/// attached DB, the attached pager's read lock must be released after commit.
/// Without the fix, the stale read lock would cause subsequent statements on
/// the attached DB to use a stale WAL snapshot, missing data committed by
/// other connections.
#[turso_macros::test]
fn test_attached_read_lock_released_after_main_write(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let aux_path = tmp_db
        .path
        .parent()
        .unwrap()
        .join("aux_readlock.db")
        .to_string_lossy()
        .to_string();

    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();

    // Set up: conn1 creates a main table and an attached table with initial data.
    conn1.execute("CREATE TABLE main_t (id INTEGER PRIMARY KEY, val TEXT)")?;
    conn1.execute(format!("ATTACH '{aux_path}' AS aux1"))?;
    conn1.execute("CREATE TABLE aux1.t1 (x INTEGER)")?;
    conn1.execute("INSERT INTO aux1.t1 VALUES (1)")?;

    // conn2 attaches the same DB file.
    conn2.execute(format!("ATTACH '{aux_path}' AS aux1"))?;

    // conn2 writes to main DB and reads from attached DB in the same statement.
    // This gives main pager a Write lock and attached pager a Read lock.
    // After auto-commit, the attached Read lock must be released.
    conn2.execute(
        "INSERT INTO main_t (id, val) VALUES (1, (SELECT CAST(x AS TEXT) FROM aux1.t1 LIMIT 1))",
    )?;

    // conn1 inserts more data into the attached table.
    conn1.execute("INSERT INTO aux1.t1 VALUES (2)")?;

    // conn2 reads from the attached table. With the bug, it would use a stale
    // snapshot and only see 1 row instead of 2.
    // conn2 sees both rows after conn1 commits.
    assert_that!(limbo_exec_rows(&conn2, "SELECT x FROM aux1.t1 ORDER BY x"))
        .is_equal_to(vec![row![1], row![2]]);

    Ok(())
}

fn run_integrity_check(conn: &Arc<turso_core::Connection>) -> String {
    let rows = conn
        .pragma_query("integrity_check")
        .expect("integrity_check should succeed");

    rows.into_iter()
        .filter_map(|row| {
            row.into_iter().next().and_then(|v| {
                if let turso_core::Value::Text(text) = v {
                    Some(text.as_str().to_string())
                } else {
                    None
                }
            })
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[turso_macros::test]
fn test_upsert_do_update_failure_preserves_indexes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, b INT, c INT UNIQUE)")?;
    conn.execute("CREATE INDEX idx_b ON t(b)")?;
    conn.execute("INSERT INTO t VALUES(1,1,10,10)")?;
    conn.execute("INSERT INTO t VALUES(2,2,20,20)")?;

    conn.execute("BEGIN")?;

    // The INSERT conflicts on u=1 (row 1), so DO UPDATE fires; the update sets
    // c=20 which conflicts with row 2 -> UNIQUE constraint failure.
    let res = conn
        .execute("INSERT OR FAIL INTO t VALUES(3,1,30,30) ON CONFLICT(u) DO UPDATE SET b=99,c=20");
    assert!(
        res.is_err(),
        "UPSERT DO UPDATE should fail with UNIQUE constraint violation, got {res:?}"
    );

    // The failed statement must not have removed row 1's secondary index entries.
    let ic = run_integrity_check(&conn);
    assert_eq!(ic, "ok", "integrity_check inside transaction: {ic}");

    let rows = limbo_exec_rows(&conn, "SELECT id,u,b,c FROM t ORDER BY id");
    assert_that!(rows).is_equal_to(vec![row![1, 1, 10, 10], row![2, 2, 20, 20]]);

    // Row 1 must still be reachable through every index.
    let via_idx_b = limbo_exec_rows(&conn, "SELECT id FROM t INDEXED BY idx_b WHERE b=10");
    assert_that!(via_idx_b).is_equal_to(vec![row![1]]);
    let via_u = limbo_exec_rows(&conn, "SELECT id FROM t WHERE u=1");
    assert_that!(via_u).is_equal_to(vec![row![1]]);
    let via_c = limbo_exec_rows(&conn, "SELECT id FROM t WHERE c=10");
    assert_that!(via_c).is_equal_to(vec![row![1]]);

    conn.execute("COMMIT")?;

    let ic = run_integrity_check(&conn);
    assert_eq!(ic, "ok", "integrity_check after commit: {ic}");

    Ok(())
}

#[turso_macros::test]
fn test_backward_index_scan_does_not_repeat_rows_after_insert_between_steps(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b INTEGER)")?;
    conn.execute("CREATE INDEX tb ON t(b)")?;
    conn.execute(
        "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 2000) \
         INSERT INTO t(id, b) SELECT x, x FROM s",
    )?;
    let mut stmt = conn.prepare("SELECT b FROM t ORDER BY b DESC")?;
    let mut seen = Vec::new();
    while seen.len() <= 4000 {
        match stmt.step()? {
            StepResult::Row => {
                let b = stmt.row().unwrap().get::<i64>(0)?;
                seen.push(b);
                if b % 97 == 0 {
                    conn.execute(format!("INSERT INTO t(b) VALUES ({})", 1_000_000 + b))?;
                }
            }
            StepResult::IO => stmt._io().step()?,
            StepResult::Done => break,
            other => anyhow::bail!("unexpected step result {other:?}"),
        }
    }
    assert_eq!(seen, (1..=2000).rev().collect::<Vec<i64>>());
    Ok(())
}

#[test]
fn delete_without_where_clears_table_and_index_btrees() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, score INTEGER)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX items_name ON items(name)")
        .unwrap();
    conn.execute("CREATE INDEX items_score ON items(score) WHERE score > 0")
        .unwrap();
    conn.execute("INSERT INTO items VALUES(1, 'one', -1), (2, 'two', 0), (3, 'three', 1)")
        .unwrap();

    let mut statement = conn.prepare("DELETE FROM items").unwrap();
    let instructions = &statement.get_program().insns;
    let clears = instructions
        .iter()
        .filter_map(|instruction| match instruction {
            Insn::ClearBtree { count, .. } => Some(*count),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(
        clears,
        vec![
            ClearBtreeCount::RowsWritten,
            ClearBtreeCount::RowsWritten,
            ClearBtreeCount::ChangesAndRowsWritten,
        ],
        "both indexes and then the table must be cleared, and only the table counts changes"
    );
    assert!(
        instructions
            .iter()
            .all(|instruction| !matches!(instruction, Insn::Delete { .. })),
        "a whole-table delete must not emit the row-at-a-time Delete opcode"
    );

    statement.run_ignore_rows().unwrap();
    assert_eq!(statement.n_change(), 3);
    assert_eq!(
        statement.metrics().rows_written,
        7,
        "metrics must count table, full-index, and partial-index entries"
    );

    statement.reset().unwrap();
    statement.reset_metrics();
    statement.run_ignore_rows().unwrap();
    assert_eq!(statement.n_change(), 0);
    assert_eq!(statement.metrics().rows_written, 0);

    statement.reset().unwrap();
    statement.reset_metrics();
    conn.execute("INSERT INTO items VALUES(4, 'four', -1), (5, 'five', 1)")
        .unwrap();
    statement.run_ignore_rows().unwrap();
    assert_eq!(statement.n_change(), 2);
    assert_eq!(
        statement.metrics().rows_written,
        5,
        "reused statements must recount table and index entries"
    );

    statement.reset().unwrap();
    statement.reset_metrics();
    conn.execute(
        "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM c WHERE x < 3000) \
         INSERT INTO items SELECT x, printf('name-%0200d', x), x % 2 FROM c",
    )
    .unwrap();
    statement.run_ignore_rows().unwrap();
    assert_eq!(statement.n_change(), 3000);
    assert_eq!(
        statement.metrics().rows_written,
        3000 + 3000 + 1500,
        "interior cells of the index B-trees are entries, interior cells of the table are not"
    );
}

#[test]
fn delete_keeps_row_loop_when_rows_need_individual_processing() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();

    for sql in [
        "DELETE FROM items WHERE 1",
        "DELETE FROM items RETURNING id",
    ] {
        let statement = conn.prepare(sql).unwrap();
        assert!(
            statement
                .get_program()
                .insns
                .iter()
                .all(|instruction| !matches!(instruction, Insn::ClearBtree { .. })),
            "{sql} must process rows individually"
        );
    }

    conn.execute("CREATE TABLE deleted_items(id)").unwrap();
    conn.execute(
        "CREATE TRIGGER log_item_delete AFTER DELETE ON items \
         BEGIN INSERT INTO deleted_items VALUES(old.id); END",
    )
    .unwrap();
    let statement = conn.prepare("DELETE FROM items").unwrap();
    assert!(
        statement
            .get_program()
            .insns
            .iter()
            .all(|instruction| !matches!(instruction, Insn::ClearBtree { .. })),
        "DELETE triggers require the row loop"
    );

    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute("CREATE TABLE parents(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE children(parent_id REFERENCES parents(id))")
        .unwrap();
    let statement = conn.prepare("DELETE FROM parents").unwrap();
    assert!(
        statement
            .get_program()
            .insns
            .iter()
            .all(|instruction| !matches!(instruction, Insn::ClearBtree { .. })),
        "foreign-key actions require the row loop"
    );
}
