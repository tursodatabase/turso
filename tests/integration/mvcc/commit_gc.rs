//! Tests that a commit removes the dead versions of the rows that it wrote.

use super::checkpoint::{assert_integrity_ok, get_rows};
use super::test_db::MvccTestDbNoConn;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::sync::Arc;
use turso_core::alloc::DynAllocator;
use turso_core::mvcc::database::MvStore;
use turso_core::mvcc::MvccClock;
use turso_core::{Connection, Statement, StepResult, Value};

fn table_version_count(mv: &MvStore<MvccClock, DynAllocator>) -> usize {
    mv.rows
        .iter()
        .filter(|entry| entry.key().table_id != (-1).into())
        .map(|entry| entry.value().read().len())
        .sum()
}

fn database_with_one_row() -> (MvccTestDbNoConn, Arc<Connection>) {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 0)").unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    (db, conn)
}

fn update_row(conn: &Arc<Connection>, values: std::ops::RangeInclusive<i64>) {
    for v in values {
        conn.execute(format!("UPDATE t SET v = {v} WHERE id = 1"))
            .unwrap();
    }
}

#[test]
fn updates_of_one_row_keep_its_chain_short() {
    let (db, conn) = database_with_one_row();
    update_row(&conn, 1..=100);
    assert!(table_version_count(&db.get_mvcc_store()) < 4);
    assert_eq!(
        get_rows(&conn, "SELECT v FROM t"),
        vec![vec![Value::from_i64(100)]]
    );
}

#[test]
fn updates_of_one_index_key_keep_its_chain_short() {
    let (db, conn) = database_with_one_row();
    for _ in 0..50 {
        update_row(&conn, 1..=2);
    }
    let snapshot = db.get_mvcc_store().debug_gc_snapshot();
    assert_eq!(snapshot.index_slots, 3);
    assert!(snapshot.index_versions < 12, "{snapshot:?}");
    assert_eq!(
        get_rows(&conn, "SELECT id FROM t INDEXED BY t_v WHERE v = 2"),
        vec![vec![Value::from_i64(1)]]
    );
    assert!(get_rows(&conn, "SELECT id FROM t INDEXED BY t_v WHERE v = 1").is_empty());
}

#[test]
fn many_open_readers_keep_the_versions_that_they_can_see() {
    let (db, conn) = database_with_one_row();
    let readers: Vec<_> = (0..40)
        .map(|v| {
            update_row(&conn, v..=v);
            let reader = db.connect();
            reader.execute("BEGIN CONCURRENT").unwrap();
            assert_eq!(
                get_rows(&reader, "SELECT v FROM t"),
                vec![vec![Value::from_i64(v)]]
            );
            reader
        })
        .collect();

    update_row(&conn, 40..=60);
    for (v, reader) in readers.iter().enumerate() {
        assert_eq!(
            get_rows(reader, "SELECT v FROM t"),
            vec![vec![Value::from_i64(v as i64)]]
        );
        reader.execute("COMMIT").unwrap();
        update_row(&conn, 60..=60);
    }
    update_row(&conn, 61..=130);
    assert!(table_version_count(&db.get_mvcc_store()) < 4);
}

#[test]
fn open_reader_keeps_the_versions_that_it_can_see() {
    let (db, conn) = database_with_one_row();
    update_row(&conn, 1..=10);
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT v FROM t"),
        vec![vec![Value::from_i64(10)]]
    );

    update_row(&conn, 11..=30);
    assert_eq!(
        get_rows(&reader, "SELECT v FROM t"),
        vec![vec![Value::from_i64(10)]]
    );

    reader.execute("COMMIT").unwrap();
    update_row(&conn, 31..=70);
    assert!(table_version_count(&db.get_mvcc_store()) < 4);
}

/// The old reader keeps every version, so the commits find nothing to remove for a while.
#[test]
fn old_reader_keeps_its_version_while_many_commits_update_the_row() {
    let (db, conn) = database_with_one_row();
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT v FROM t"),
        vec![vec![Value::from_i64(0)]]
    );

    for v in 1..=300 {
        update_row(&conn, v..=v);
        if v % 50 == 0 {
            assert_eq!(
                get_rows(&reader, "SELECT v FROM t"),
                vec![vec![Value::from_i64(0)]]
            );
        }
    }
    assert_eq!(table_version_count(&db.get_mvcc_store()), 301);

    reader.execute("COMMIT").unwrap();
    // The chain has 301 versions, so the next try is when it reaches 512.
    update_row(&conn, 301..=520);
    assert!(table_version_count(&db.get_mvcc_store()) < 4);
    assert_eq!(
        get_rows(&conn, "SELECT v FROM t"),
        vec![vec![Value::from_i64(520)]]
    );
}

/// A `SELECT` continues to read after the `COMMIT` or `ROLLBACK` of its own connection.
#[test]
fn select_open_across_end_of_transaction_keeps_its_rows() {
    for end in ["COMMIT", "ROLLBACK"] {
        let (db, conn) = database_with_one_row();
        conn.execute("INSERT INTO t VALUES (0, 0), (2, 0)").unwrap();
        let reader = db.connect();
        reader.execute("BEGIN CONCURRENT").unwrap();
        let mut select = reader.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
        let mut rows = Vec::new();
        select
            .run_with_row_callback(|row| {
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
                if rows.len() == 1 {
                    reader.execute(end).unwrap();
                    update_row(&conn, 1..=10);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, [(0, 0), (1, 0), (2, 0)], "{end}");
    }
}

/// The statement is not reset, so it still exists when its transaction ends.
#[test]
fn finished_select_does_not_stop_gc() {
    for end in ["COMMIT", "ROLLBACK"] {
        let (db, conn) = database_with_one_row();
        let reader = db.connect();
        reader.execute("BEGIN CONCURRENT").unwrap();
        let mut select = reader.prepare("SELECT v FROM t").unwrap();
        step_until_done(&db, &mut select);
        reader.execute(end).unwrap();

        update_row(&conn, 1..=100);
        assert!(table_version_count(&db.get_mvcc_store()) < 4, "{end}");
    }
}

fn step_until_done(db: &MvccTestDbNoConn, stmt: &mut Statement) {
    loop {
        match stmt.step().unwrap() {
            StepResult::Done => break,
            StepResult::Row => {}
            StepResult::IO => db.get_db().io.step().unwrap(),
            result => panic!("{result:?}"),
        }
    }
}

#[test]
fn disabled_gc_keeps_dead_versions_at_commit() {
    let (db, conn) = database_with_one_row();
    conn.execute("PRAGMA mvcc_gc_threshold = -1").unwrap();
    update_row(&conn, 1..=10);
    assert_eq!(table_version_count(&db.get_mvcc_store()), 11);
}

/// Runs the same random transactions with and without GC, and compares the result of each
/// statement.
#[test]
fn gc_at_commit_does_not_change_results() {
    for seed in 0..5 {
        assert_eq!(
            run_random_statements(seed, true),
            run_random_statements(seed, false),
            "seed {seed}"
        );
    }
}

fn run_random_statements(seed: u64, gc: bool) -> Vec<String> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let mut results = Vec::new();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    }
    for _ in 0..3 {
        {
            let connections: Vec<_> = (0..4).map(|_| db.connect()).collect();
            if !gc {
                connections[0]
                    .execute("PRAGMA mvcc_gc_threshold = -1")
                    .unwrap();
            }
            for _ in 0..150 {
                let conn = &connections[rng.random_range(0..connections.len())];
                let (id, v) = (rng.random_range(0..3), rng.random_range(0..3));
                let sql = match rng.random_range(0..18) {
                    0..=1 => "BEGIN CONCURRENT".to_string(),
                    2..=3 => "COMMIT".to_string(),
                    4 => "ROLLBACK".to_string(),
                    5 => "SAVEPOINT s".to_string(),
                    6 => "ROLLBACK TO s".to_string(),
                    7 => "PRAGMA wal_checkpoint(TRUNCATE)".to_string(),
                    8..=9 => format!("DELETE FROM t WHERE id = {id}"),
                    _ => format!("INSERT OR REPLACE INTO t VALUES ({id}, {v})"),
                };
                let result = conn.execute(&sql);
                results.push(format!("{sql}: {result:?}"));
                for conn in &connections {
                    results.push(format!("{:?}", get_rows(conn, "SELECT id, v FROM t")));
                    results.push(format!(
                        "{:?}",
                        get_rows(conn, "SELECT id, v FROM t INDEXED BY t_v WHERE v >= 0")
                    ));
                }
            }
            for conn in connections {
                let _ = conn.execute("ROLLBACK");
                conn.close().unwrap();
            }
        }
        db.restart();
    }
    assert_integrity_ok(&db.connect());
    results
}
