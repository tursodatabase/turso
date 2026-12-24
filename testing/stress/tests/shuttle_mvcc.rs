#![cfg(shuttle)]

use shuttle::scheduler::{PctScheduler, RandomScheduler, Schedule, Scheduler, Task, TaskId};
use shuttle::sync::Barrier;
use turso::Builder;
use turso_stress::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use turso_stress::sync::Arc;

fn shuttle_config() -> shuttle::Config {
    turso_stress::shuttle_config()
}

async fn setup_mvcc_db(schema: &str) -> (turso::Database, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let db = Builder::new_local(db_path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("PRAGMA journal_mode = 'experimental_mvcc'", ())
        .await
        .unwrap();
    while let Ok(Some(_)) = rows.next().await {}
    drop(rows);
    if !schema.is_empty() {
        conn.execute_batch(schema).await.unwrap();
    }
    (db, dir)
}

async fn query_i64(conn: &turso::Connection, sql: &str) -> i64 {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get::<i64>(0).unwrap()
}

async fn query_string(conn: &turso::Connection, sql: &str) -> String {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get::<String>(0).unwrap()
}

#[test]
fn shuttle_test_concurrent_delete_btree_only_row() {
    let scheduler = RandomScheduler::new_from_seed(7255923676707559574, 1);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(concurrent_delete_btree_only_row_scenario(false)));
}

#[test]
fn shuttle_test_concurrent_delete_btree_only_index_entry() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(concurrent_delete_btree_only_row_scenario(true)));
}

async fn concurrent_delete_btree_only_row_scenario(indexed: bool) {
    let (db, dir) = setup_mvcc_db(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, value INTEGER);
         INSERT INTO docs VALUES(7, 42), (19, 42);",
    )
    .await;
    {
        let conn = db.connect().unwrap();
        if indexed {
            conn.execute("CREATE INDEX docs_value ON docs(value)", ())
                .await
                .unwrap();
        }
        let mut rows = conn
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 0);
        assert!(rows.next().await.unwrap().is_none());
    }
    drop(db);

    let db = Builder::new_local(dir.path().join("test.db").to_str().unwrap())
        .build()
        .await
        .unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let successful_deletes = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let conn = db.connect().unwrap();
        let barrier = barrier.clone();
        let successful_deletes = successful_deletes.clone();
        handles.push(turso_stress::future::spawn(async move {
            conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
            assert_eq!(
                query_i64(&conn, "SELECT value FROM docs WHERE id = 7").await,
                42
            );
            barrier.wait();
            let deleted = match conn.execute("DELETE FROM docs WHERE id = 7", ()).await {
                Ok(count) => {
                    assert_eq!(count, 1);
                    successful_deletes.fetch_add(1, Ordering::SeqCst);
                    true
                }
                Err(turso::Error::Error(message)) if message == "Write-write conflict" => false,
                Err(error) => panic!("unexpected DELETE error: {error:?}"),
            };
            barrier.wait();
            assert_eq!(
                successful_deletes.load(Ordering::SeqCst),
                1,
                "both DELETE statements acquired the same B-tree-only row before either committed"
            );
            if deleted {
                conn.execute("COMMIT", ()).await.unwrap();
            }
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let conn = db.connect().unwrap();
    assert_eq!(
        query_string(&conn, "SELECT group_concat(id) FROM docs WHERE value = 42").await,
        "19"
    );
    if indexed {
        assert_eq!(
            query_string(
                &conn,
                "SELECT group_concat(id) FROM docs INDEXED BY docs_value WHERE value = 42"
            )
            .await,
            "19"
        );
    }
    assert_eq!(query_string(&conn, "PRAGMA integrity_check").await, "ok");
}

async fn lost_updates_scenario(num_workers: usize, rounds: usize) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE counter(id INTEGER PRIMARY KEY, val INTEGER);
         INSERT INTO counter VALUES(1, 0);",
    )
    .await;

    let total_committed = Arc::new(AtomicI64::new(0));

    for _round in 0..rounds {
        let barrier = Arc::new(Barrier::new(num_workers));
        let mut handles = Vec::new();

        for _ in 0..num_workers {
            let conn = db.connect().unwrap();
            let barrier = barrier.clone();
            let total_committed = total_committed.clone();
            handles.push(turso_stress::future::spawn(async move {
                barrier.wait();
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                if conn
                    .execute("UPDATE counter SET val = val + 1 WHERE id = 1", ())
                    .await
                    .is_err()
                {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    return;
                }
                match conn.execute("COMMIT", ()).await {
                    Ok(_) => {
                        total_committed.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(_) => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                    }
                }
            }));
        }

        for handle in handles {
            handle.await.unwrap();
        }
    }

    let conn = db.connect().unwrap();
    let val = query_i64(&conn, "SELECT val FROM counter WHERE id = 1").await;
    let committed = total_committed.load(Ordering::SeqCst);
    assert_eq!(
        val, committed,
        "Lost updates! counter={val} but {committed} transactions committed successfully"
    );
}

#[test]
fn shuttle_test_lost_updates() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(lost_updates_scenario(4, 6)));
}

#[test]
fn shuttle_test_lost_updates_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(lost_updates_scenario(12, 60)));
}

/// Workers insert child rows, delete parent rows and change parent keys in
/// concurrent transactions. The COMMIT of one of two transactions that
/// conflict fails, so no child row is left without its parent row (#5955).
/// With `child_indexes`, the checks of a parent row probe an index on each
/// foreign key of the child table. Without, they scan the child table.
async fn foreign_key_orphans_scenario(num_workers: usize, rounds: usize, child_indexes: bool) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE);
         CREATE TABLE child(
             id INTEGER PRIMARY KEY,
             parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE,
             parent_code TEXT REFERENCES parent(code) ON DELETE CASCADE);
         INSERT INTO parent VALUES (1, 'a'), (2, 'b');",
    )
    .await;

    if child_indexes {
        let conn = db.connect().unwrap();

        for sql in [
            "CREATE INDEX child_parent_id ON child(parent_id)",
            "CREATE INDEX child_parent_code ON child(parent_code)",
        ] {
            conn.execute(sql, ()).await.unwrap();
        }
    }

    for round in 0..rounds {
        let barrier = Arc::new(Barrier::new(num_workers));
        let mut handles = Vec::new();

        for worker in 0..num_workers {
            let conn = db.connect().unwrap();
            conn.execute("PRAGMA foreign_keys = ON", ()).await.unwrap();
            let barrier = barrier.clone();
            let parent = 1 + (round + worker / 2) % 2;
            let code = if parent == 1 { "a" } else { "b" };
            let statements = if worker % 2 == 0 {
                let id = 100 + round * num_workers + worker;

                vec![format!(
                    "INSERT INTO child VALUES ({id}, {parent}, NULL), ({}, NULL, '{code}')",
                    id + 10_000
                )]
            } else if worker % 4 == 1 {
                vec![format!("DELETE FROM parent WHERE id = {parent}")]
            } else {
                vec![format!(
                    "UPDATE parent SET code = '{code}x' WHERE id = {parent}"
                )]
            };
            // The two workers of a pair take turns: both take their snapshot
            // before the other workers write, only one of them does, or none
            // does. A worker that does not takes it at its first statement.
            let early_snapshot = match (round + worker / 2) % 4 {
                0 => true,
                1 => worker % 2 == 0,
                2 => worker % 2 == 1,
                _ => false,
            };
            handles.push(turso_stress::future::spawn(async move {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();

                if early_snapshot {
                    query_i64(&conn, "SELECT count(*) FROM parent").await;
                }

                barrier.wait();
                let mut result = Ok(0);

                for sql in &statements {
                    result = conn.execute(sql, ()).await;

                    if result.is_err() {
                        break;
                    }
                }

                if result.is_ok() {
                    result = conn.execute("COMMIT", ()).await;
                }

                match result {
                    Ok(_) => false,
                    Err(turso::Error::BusySnapshot(message))
                        if message.starts_with("could not serialize access") =>
                    {
                        let _ = conn.execute("ROLLBACK", ()).await;
                        true
                    }
                    Err(turso::Error::Error(message)) if message == "Write-write conflict" => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                        true
                    }
                    Err(turso::Error::Constraint(message))
                        if message.contains("FOREIGN KEY constraint failed") =>
                    {
                        let _ = conn.execute("ROLLBACK", ()).await;
                        false
                    }
                    Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_)) => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                        false
                    }
                    Err(error) => panic!("unexpected error: {error:?}"),
                }
            }));
        }

        let mut conflicted = Vec::with_capacity(num_workers);

        for handle in handles {
            conflicted.push(handle.await.unwrap());
        }

        // Workers 2k and 2k + 1 write the same parent. A conflict fails one of
        // the two, never both.
        for pair in conflicted.chunks_exact(2) {
            assert!(
                !(pair[0] && pair[1]),
                "round {round}: both transactions of a conflicting pair failed"
            );
        }

        let conn = db.connect().unwrap();
        let orphans = query_i64(
            &conn,
            "SELECT count(*) FROM child WHERE \
             (parent_id IS NOT NULL AND parent_id NOT IN (SELECT id FROM parent)) \
             OR (parent_code IS NOT NULL AND parent_code NOT IN (SELECT code FROM parent))",
        )
        .await;
        assert_eq!(orphans, 0, "round {round} left child rows without a parent");
        // Bring the parents back for the next round.
        conn.execute("DELETE FROM child", ()).await.unwrap();
        conn.execute("DELETE FROM parent", ()).await.unwrap();
        conn.execute("INSERT INTO parent VALUES (1, 'a'), (2, 'b')", ())
            .await
            .unwrap();
    }
}

#[test]
fn shuttle_test_foreign_key_orphans() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(foreign_key_orphans_scenario(4, 4, true)));
}

#[test]
fn shuttle_test_foreign_key_orphans_without_child_indexes() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(foreign_key_orphans_scenario(4, 4, false)));
}

/// A BEGIN IMMEDIATE transaction starts while a concurrent transaction
/// commits. One inserts a child row, and the other deletes its parent row.
/// Only the concurrent transaction checks its foreign key reads, so the
/// exclusive one must not start with a snapshot from before that COMMIT.
async fn foreign_key_orphans_with_exclusive_writer_scenario(rounds: usize) {
    const INSERT_CHILD: &str = "INSERT INTO child VALUES (1, 1)";
    const DELETE_PARENT: &str = "DELETE FROM parent WHERE id = 1";

    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id));
         INSERT INTO parent VALUES (1);",
    )
    .await;

    for round in 0..rounds {
        let (concurrent_write, exclusive_write) = if round % 2 == 0 {
            (INSERT_CHILD, DELETE_PARENT)
        } else {
            (DELETE_PARENT, INSERT_CHILD)
        };
        let committer = db.connect().unwrap();
        let starter = db.connect().unwrap();

        for conn in [&committer, &starter] {
            conn.execute("PRAGMA foreign_keys = ON", ()).await.unwrap();
        }

        committer.execute("BEGIN CONCURRENT", ()).await.unwrap();
        committer.execute(concurrent_write, ()).await.unwrap();

        let commit = turso_stress::future::spawn(async move {
            wait_random_steps();
            let _ = committer.execute("COMMIT", ()).await;
        });
        let start = turso_stress::future::spawn(async move {
            wait_random_steps();

            for sql in ["BEGIN IMMEDIATE", exclusive_write, "COMMIT"] {
                if starter.execute(sql, ()).await.is_err() {
                    let _ = starter.execute("ROLLBACK", ()).await;
                    break;
                }
            }
        });
        commit.await.unwrap();
        start.await.unwrap();

        let conn = db.connect().unwrap();
        let orphans = query_i64(
            &conn,
            "SELECT count(*) FROM child WHERE parent_id NOT IN (SELECT id FROM parent)",
        )
        .await;
        assert_eq!(
            orphans, 0,
            "round {round} left a child row without a parent"
        );

        for sql in [
            "DELETE FROM child",
            "INSERT OR IGNORE INTO parent VALUES (1)",
        ] {
            conn.execute(sql, ()).await.unwrap();
        }
    }
}

/// Lets the other threads run for a random number of steps, so that two
/// statements that start together overlap at each of their steps.
fn wait_random_steps() {
    use shuttle::rand::Rng;

    for _ in 0..shuttle::rand::thread_rng().gen_range(0..400) {
        shuttle::thread::yield_now();
    }
}

#[test]
fn shuttle_test_foreign_key_orphans_with_exclusive_writer() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner
        .run(|| shuttle::future::block_on(foreign_key_orphans_with_exclusive_writer_scenario(20)));
}

/// Workers insert child rows of one parent row while another worker updates a
/// column of the parent that is not a key. Neither conflicts with the other, so
/// every transaction commits.
async fn foreign_key_no_false_conflict_scenario(num_child_writers: usize, rounds: usize) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id));
         INSERT INTO parent VALUES (1, 'a');",
    )
    .await;

    for round in 0..rounds {
        let barrier = Arc::new(Barrier::new(num_child_writers + 1));
        let mut handles = Vec::new();

        for worker in 0..=num_child_writers {
            let conn = db.connect().unwrap();
            conn.execute("PRAGMA foreign_keys = ON", ()).await.unwrap();
            let barrier = barrier.clone();
            let sql = if worker == 0 {
                format!("UPDATE parent SET name = 'round {round}' WHERE id = 1")
            } else {
                let id = 100 + round * num_child_writers + worker;
                format!("INSERT INTO child VALUES ({id}, 1)")
            };
            handles.push(turso_stress::future::spawn(async move {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                query_i64(&conn, "SELECT count(*) FROM parent").await;
                barrier.wait();
                conn.execute(&sql, ()).await.unwrap();
                conn.execute("COMMIT", ()).await.unwrap();
            }));
        }

        for handle in handles {
            handle.await.unwrap();
        }
    }

    let conn = db.connect().unwrap();
    let children = query_i64(&conn, "SELECT count(*) FROM child").await;
    assert_eq!(children, (num_child_writers * rounds) as i64);
}

#[test]
fn shuttle_test_foreign_key_no_false_conflict() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(foreign_key_no_false_conflict_scenario(3, 4)));
}

async fn snapshot_isolation_scenario(num_writers: usize, num_readers: usize, writer_rounds: i64) {
    let (db, _dir) = setup_mvcc_db("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)").await;

    let done = Arc::new(AtomicBool::new(false));
    let violation_count = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();

    // Writers: continuously insert batches of 5 rows
    for w in 0..num_writers as i64 {
        let conn = db.connect().unwrap();
        let done = done.clone();
        handles.push(turso_stress::future::spawn(async move {
            let mut i = 0i64;
            while !done.load(Ordering::Relaxed) && i < writer_rounds {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                let mut ok = true;
                for j in 0..5i64 {
                    let id = w * 100_000 + i * 5 + j;
                    if conn
                        .execute(&format!("INSERT INTO t VALUES({id}, {id})"), ())
                        .await
                        .is_err()
                    {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    if conn.execute("COMMIT", ()).await.is_err() {
                        let _ = conn.execute("ROLLBACK", ()).await;
                    }
                } else {
                    let _ = conn.execute("ROLLBACK", ()).await;
                }
                i += 1;
            }
        }));
    }

    // Readers: open snapshot, read COUNT(*) twice, assert they match
    for _ in 0..num_readers {
        let conn = db.connect().unwrap();
        let done = done.clone();
        let violation_count = violation_count.clone();
        handles.push(turso_stress::future::spawn(async move {
            let mut i = 0;
            while !done.load(Ordering::Relaxed) && i < writer_rounds {
                conn.execute("BEGIN CONCURRENT", ())
                    .await
                    .unwrap();
                let count1 = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
                shuttle::future::yield_now().await; // Let writers commit between reads
                let count2 = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
                conn.execute("COMMIT", ()).await.unwrap();
                if count1 != count2 {
                    let n = violation_count.fetch_add(1, Ordering::Relaxed) + 1;
                    eprintln!(
                        "VIOLATION #{n}: COUNT changed {count1} -> {count2} within same txn (delta={})",
                        count2 - count1
                    );
                }
                i += 1;
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    let violations = violation_count.load(Ordering::Relaxed);
    assert_eq!(
        violations, 0,
        "Snapshot isolation violated: COUNT(*) changed within a BEGIN CONCURRENT txn ({violations} violations)"
    );
}

#[test]
fn shuttle_test_snapshot_isolation_violation() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(snapshot_isolation_scenario(4, 4, 6)));
}

#[test]
fn shuttle_test_snapshot_isolation_violation_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(snapshot_isolation_scenario(12, 12, 15)));
}

async fn ghost_commits_scenario(num_workers: usize, ops_per_worker: i64) {
    let (db, _dir) = setup_mvcc_db("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)").await;

    let barrier = Arc::new(Barrier::new(num_workers));
    let mut handles = Vec::new();

    for worker_id in 0..num_workers as i64 {
        let conn = db.connect().unwrap();
        let barrier = barrier.clone();
        handles.push(turso_stress::future::spawn(async move {
            barrier.wait();
            let mut successes = 0i64;
            let mut errors = 0i64;
            for i in 0..ops_per_worker {
                let id = worker_id * 10_000 + i;
                // Autocommit INSERT (no explicit BEGIN/COMMIT)
                match conn
                    .execute(&format!("INSERT INTO t VALUES({id}, {i})"), ())
                    .await
                {
                    Ok(_) => successes += 1,
                    Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_)) => errors += 1,
                    Err(e) => panic!("unexpected error: {e:?}"),
                }
            }
            (successes, errors)
        }));
    }

    let mut total_successes = 0i64;
    let mut total_errors = 0i64;
    for handle in handles {
        let (s, e) = handle.await.unwrap();
        total_successes += s;
        total_errors += e;
    }

    let conn = db.connect().unwrap();
    let actual_rows = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
    assert_eq!(
        actual_rows,
        total_successes,
        "Ghost commits! {actual_rows} rows in DB but only {total_successes} reported as Ok ({total_errors} errors). \
         {} inserts committed despite returning Busy.",
        total_successes - actual_rows,
    );
}

#[test]
fn shuttle_test_ghost_commits() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(ghost_commits_scenario(4, 20)));
}

#[test]
fn shuttle_test_ghost_commits_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(ghost_commits_scenario(12, 60)));
}

/// Disjoint Writes No False Conflict: N workers each own a distinct row and update it
/// concurrently. Since no two workers touch the same row, all commits must succeed —
/// no WriteWriteConflict should ever fire.
async fn disjoint_writes_no_false_conflict_scenario(num_workers: usize, rounds: i64) {
    // Create one row per worker: (1, 0), (2, 0), ..., (N, 0)
    let mut schema = String::from("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER);");
    for i in 1..=num_workers {
        schema.push_str(&format!("INSERT INTO t VALUES({i}, 0);"));
    }
    let (db, _dir) = setup_mvcc_db(&schema).await;

    let barrier = Arc::new(Barrier::new(num_workers));
    let mut handles = Vec::new();

    for worker_id in 1..=num_workers as i64 {
        let conn = db.connect().unwrap();
        let barrier = barrier.clone();
        handles.push(turso_stress::future::spawn(async move {
            barrier.wait();
            for i in 0..rounds {
                let new_val = worker_id * 1000 + i + 1;
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                conn.execute(
                    &format!("UPDATE t SET val = {new_val} WHERE id = {worker_id}"),
                    (),
                )
                .await
                .unwrap();
                conn.execute("COMMIT", ()).await.unwrap();
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // Verify every worker's final update landed
    let conn = db.connect().unwrap();
    for worker_id in 1..=num_workers as i64 {
        let expected = worker_id * 1000 + rounds;
        let actual = query_i64(&conn, &format!("SELECT val FROM t WHERE id = {worker_id}")).await;
        assert_eq!(
            actual, expected,
            "worker {worker_id}: expected val={expected}, got val={actual}"
        );
    }
}

#[test]
fn shuttle_test_disjoint_writes_no_false_conflict() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(disjoint_writes_no_false_conflict_scenario(6, 6)));
}

#[test]
fn shuttle_test_disjoint_writes_no_false_conflict_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(disjoint_writes_no_false_conflict_scenario(12, 15)));
}

/// OTV: Observed Transaction Vanishes
/// A writer updates multiple rows in one transaction. Concurrent readers must see
/// either ALL or NONE of the writer's changes — never a partial state.
async fn otv_scenario(num_writers: usize, num_readers: usize, rounds: i64) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER);
         INSERT INTO t VALUES(1, 0);
         INSERT INTO t VALUES(2, 0);",
    )
    .await;

    let violation_found = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // Writers: atomically update both rows to the same new value
    for w in 0..num_writers {
        let conn = db.connect().unwrap();
        let violation_found = violation_found.clone();
        handles.push(turso_stress::future::spawn(async move {
            for i in 0..rounds {
                let new_val = (w as i64) * 1000 + i + 1;
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                let r1 = conn
                    .execute(&format!("UPDATE t SET val = {new_val} WHERE id = 1"), ())
                    .await;
                if r1.is_err() {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    continue;
                }
                let r2 = conn
                    .execute(&format!("UPDATE t SET val = {new_val} WHERE id = 2"), ())
                    .await;
                if r2.is_err() {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    continue;
                }
                if conn.execute("COMMIT", ()).await.is_err() {
                    let _ = conn.execute("ROLLBACK", ()).await;
                }
            }
            // Silence unused variable warning — violation_found kept alive for readers
            let _ = &violation_found;
        }));
    }

    // Readers: read both rows within a snapshot, assert they match
    for _ in 0..num_readers {
        let conn = db.connect().unwrap();
        let violation_found = violation_found.clone();
        handles.push(turso_stress::future::spawn(async move {
            for _ in 0..rounds {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                let val1 = query_i64(&conn, "SELECT val FROM t WHERE id = 1").await;
                shuttle::future::yield_now().await;
                let val2 = query_i64(&conn, "SELECT val FROM t WHERE id = 2").await;
                let _ = conn.execute("COMMIT", ()).await;
                if val1 != val2 {
                    violation_found.store(true, Ordering::Relaxed);
                    eprintln!(
                        "OTV VIOLATION: row1={val1}, row2={val2} — partial transaction visible"
                    );
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    assert!(
        !violation_found.load(Ordering::Relaxed),
        "OTV: reader saw partial transaction state (row1 != row2 within snapshot)"
    );
}

#[test]
fn shuttle_test_otv() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(otv_scenario(4, 4, 6)));
}

#[test]
fn shuttle_test_otv_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(otv_scenario(9, 9, 15)));
}

/// Rollback Isolation: rolled-back writes must never be visible to concurrent readers.
/// Writers repeatedly update a row then ROLLBACK. Readers must only ever see the
/// originally committed value.
async fn rollback_isolation_scenario(num_writers: usize, num_readers: usize, rounds: i64) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT);
         INSERT INTO t VALUES(1, 'committed');",
    )
    .await;

    let violation_found = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // Writers: update then always rollback
    for w in 0..num_writers {
        let conn = db.connect().unwrap();
        handles.push(turso_stress::future::spawn(async move {
            for i in 0..rounds {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                let aborted_val = format!("aborted_w{w}_i{i}");
                let _ = conn
                    .execute(
                        &format!("UPDATE t SET val = '{aborted_val}' WHERE id = 1"),
                        (),
                    )
                    .await;
                let _ = conn.execute("ROLLBACK", ()).await;
            }
        }));
    }

    // Readers: verify we only ever see 'committed'
    for _ in 0..num_readers {
        let conn = db.connect().unwrap();
        let violation_found = violation_found.clone();
        handles.push(turso_stress::future::spawn(async move {
            for _ in 0..rounds {
                let val = query_string(&conn, "SELECT val FROM t WHERE id = 1").await;
                if val != "committed" {
                    violation_found.store(true, Ordering::Relaxed);
                    eprintln!("ROLLBACK ISOLATION VIOLATION: saw '{val}' instead of 'committed'");
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    assert!(
        !violation_found.load(Ordering::Relaxed),
        "Rollback isolation violated: reader saw data from a rolled-back transaction"
    );
}

#[test]
fn shuttle_test_rollback_isolation() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(rollback_isolation_scenario(4, 4, 6)));
}

#[test]
fn shuttle_test_rollback_isolation_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(rollback_isolation_scenario(9, 9, 15)));
}

/// Phantom Prevention: predicate query results must not change within a snapshot,
/// even as other transactions insert matching rows and commit.
async fn phantom_prevention_scenario(num_writers: usize, num_readers: usize, ops_per_writer: i64) {
    let (db, _dir) = setup_mvcc_db("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)").await;

    let violation_found = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(num_writers + num_readers));
    let mut handles = Vec::new();

    // Writers: insert rows with values divisible by 3
    for w in 0..num_writers as i64 {
        let conn = db.connect().unwrap();
        let barrier = barrier.clone();
        handles.push(turso_stress::future::spawn(async move {
            barrier.wait();
            for i in 0..ops_per_writer {
                let id = w * 10_000 + i;
                let val = (i + 1) * 3; // always divisible by 3
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                if conn
                    .execute(&format!("INSERT INTO t VALUES({id}, {val})"), ())
                    .await
                    .is_err()
                {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    continue;
                }
                if conn.execute("COMMIT", ()).await.is_err() {
                    let _ = conn.execute("ROLLBACK", ()).await;
                }
            }
        }));
    }

    // Readers: within a snapshot, predicate COUNT must be stable
    for _ in 0..num_readers {
        let conn = db.connect().unwrap();
        let violation_found = violation_found.clone();
        let barrier = barrier.clone();
        handles.push(turso_stress::future::spawn(async move {
            barrier.wait();
            for _ in 0..ops_per_writer {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
                let count1 = query_i64(&conn, "SELECT COUNT(*) FROM t WHERE val % 3 = 0").await;
                shuttle::future::yield_now().await;
                let count2 = query_i64(&conn, "SELECT COUNT(*) FROM t WHERE val % 3 = 0").await;
                let _ = conn.execute("COMMIT", ()).await;
                if count1 != count2 {
                    violation_found.store(true, Ordering::Relaxed);
                    eprintln!(
                        "PHANTOM: predicate COUNT changed {} -> {} within same txn",
                        count1, count2
                    );
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    assert!(
        !violation_found.load(Ordering::Relaxed),
        "Phantom prevention violated: predicate query results changed within a single txn"
    );
}

#[test]
fn shuttle_test_phantom_prevention() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(phantom_prevention_scenario(4, 4, 10)));
}

#[test]
fn shuttle_test_phantom_prevention_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(phantom_prevention_scenario(9, 9, 24)));
}

/// Speculative visibility abort: concurrent UPDATE + ROLLBACK on MVCC-store rows.
async fn speculative_abort_delete_scenario(num_workers: usize, rounds: i64) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER);
         INSERT INTO t VALUES(1, 0);
         INSERT INTO t VALUES(2, 0);
         INSERT INTO t VALUES(3, 0);",
    )
    .await;

    let barrier = Arc::new(Barrier::new(num_workers));
    let mut handles = Vec::new();

    for w in 0..num_workers as i64 {
        let conn = db.connect().unwrap();
        let barrier = barrier.clone();
        let should_rollback = w % 2 == 0;
        handles.push(turso_stress::future::spawn(async move {
            barrier.wait();
            for i in 0..rounds {
                conn.execute("BEGIN CONCURRENT", ()).await.unwrap();

                // Mix of self-update (SET val=val) and actual changes
                let result = if i % 3 == 0 {
                    conn.execute("UPDATE t SET val = val", ()).await
                } else {
                    let new_val = w * 1000 + i + 1;
                    conn.execute(&format!("UPDATE t SET val = {new_val}"), ())
                        .await
                };

                match result {
                    Ok(_) => {
                        if should_rollback {
                            // Force abort to create the Preparing → Aborted window
                            let _ = conn.execute("ROLLBACK", ()).await;
                        } else {
                            match conn.execute("COMMIT", ()).await {
                                Ok(_) => {}
                                Err(_) => {
                                    let _ = conn.execute("ROLLBACK", ()).await;
                                }
                            }
                        }
                    }
                    Err(_) => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                    }
                }
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // All rows must survive — no corruption
    let conn = db.connect().unwrap();
    let count = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
    assert_eq!(
        count, 3,
        "Rows disappeared! Expected 3 rows but found {count}. \
         Likely hit the speculative visibility abort bug in MvccLazyCursor::delete()."
    );
}

#[test]
fn shuttle_test_speculative_abort_delete() {
    let scheduler = RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(speculative_abort_delete_scenario(6, 6)));
}

#[test]
fn shuttle_test_speculative_abort_delete_slow() {
    let scheduler = RandomScheduler::new(10);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(speculative_abort_delete_scenario(30, 60)));
}

#[test]
fn shuttle_test_begin_publish_window_gc_hazard() {
    let scheduler = PctScheduler::new(5, 10000);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(begin_publish_window_gc_scenario(3, 5)));
}

/// Begin-publish-window GC hazard (regression test for PR #7493).
///
/// With aggressive inline GC enabled (`PRAGMA mvcc_gc_threshold = 1`), every
/// committed write runs `gc_incremental` on the commit path. A reader that has
/// allocated its begin timestamp but is not yet published into `txs` is invisible
/// to `compute_lwm`; if a writer commits in that window, inline GC could free the
/// version the reader still needs. The reader then resumes, reads at its old
/// snapshot, finds the new version invisible, falls through to an empty B-tree
/// (nothing is checkpointed at this size), and observes NO ROW.
///
/// The fix publishes a transaction into `txs` atomically with its begin
/// timestamp under the clock lock, so a committing writer always sees the
/// reader's snapshot (or assigns a strictly newer commit timestamp the reader
/// will see). Row id=1 is inserted once at setup and never deleted, so every
/// snapshot MUST observe exactly one row for it; a reader seeing zero rows is
/// the violation.
async fn begin_publish_window_gc_scenario(num_readers: usize, rounds: i64) {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER);
         INSERT INTO t VALUES(1, 0);",
    )
    .await;

    // Make every committed write trigger an inline GC pass.
    {
        db.connect()
            .unwrap()
            .execute("PRAGMA mvcc_gc_threshold = 1", ())
            .await
            .unwrap();
    }

    let row_disappeared = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    {
        let conn = db.connect().unwrap();
        handles.push(turso_stress::future::spawn(async move {
            for i in 0..rounds {
                let _ = conn
                    .execute(&format!("UPDATE t SET val = {} WHERE id = 1", i + 1), ())
                    .await;
            }
        }));
    }

    for _ in 0..num_readers {
        let conn = db.connect().unwrap();
        let row_disappeared = row_disappeared.clone();
        handles.push(turso_stress::future::spawn(async move {
            let mut saw_one = false;

            for _ in 0..rounds {
                if row_disappeared.load(Ordering::Acquire) {
                    return;
                }
                match conn
                    .query("SELECT val FROM t WHERE id = 1", ())
                    .await
                    .unwrap()
                    .next()
                    .await
                {
                    Ok(Some(_)) => saw_one = true,
                    Ok(None) if saw_one => {
                        row_disappeared.store(true, Ordering::Release);
                    }
                    _ => {}
                }
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    assert!(
        !row_disappeared.load(Ordering::Acquire),
        "Observed a row, and then no row. This violates Snapshot Isolation"
    );
}

#[test]
fn shuttle_test_index_scan_after_concurrent_delete_rollback() {
    let scheduler = RunUntilYieldScheduler::default();
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner
        .run(|| shuttle::future::block_on(index_scan_after_concurrent_delete_rollback_scenario()));
}

async fn index_scan_after_concurrent_delete_rollback_scenario() {
    let (db, dir) = setup_mvcc_db(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);
         CREATE INDEX t_v ON t(v);
         INSERT INTO t VALUES(1, 10), (2, 20), (3, 30);",
    )
    .await;
    {
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        assert!(rows.next().await.unwrap().is_none());
    }
    drop(db);

    let db = Builder::new_local(dir.path().join("test.db").to_str().unwrap())
        .build()
        .await
        .unwrap();
    let reader = db.connect().unwrap();
    let writer = db.connect().unwrap();
    assert_eq!(
        query_string(
            &reader,
            "SELECT group_concat(v) FROM t INDEXED BY t_v ORDER BY v"
        )
        .await,
        "10,20,30"
    );
    reader.execute("BEGIN CONCURRENT", ()).await.unwrap();
    writer.execute("BEGIN CONCURRENT", ()).await.unwrap();
    writer.execute("SAVEPOINT s", ()).await.unwrap();

    let mut rows = reader
        .query("SELECT v FROM t INDEXED BY t_v ORDER BY v", ())
        .await
        .unwrap();
    let start = Arc::new(Barrier::new(2));
    let writer_done = Arc::new(Barrier::new(2));

    let reader_handle = {
        let start = start.clone();
        let writer_done = writer_done.clone();
        turso_stress::future::spawn(async move {
            start.wait();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                10
            );
            writer_done.wait();
            assert_eq!(
                reader
                    .execute("DELETE FROM t WHERE id = 3", ())
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                20
            );
            assert!(rows.next().await.unwrap().is_none());
        })
    };

    let writer_handle = turso_stress::future::spawn(async move {
        start.wait();
        assert_eq!(
            writer
                .execute("DELETE FROM t WHERE id = 3", ())
                .await
                .unwrap(),
            1
        );
        writer.execute("ROLLBACK TO s", ()).await.unwrap();
        writer.execute("ROLLBACK", ()).await.unwrap();
        writer_done.wait();
    });

    writer_handle.await.unwrap();
    reader_handle.await.unwrap();
}

#[derive(Debug, Default)]
struct RunUntilYieldScheduler {
    started: bool,
}

impl Scheduler for RunUntilYieldScheduler {
    fn new_execution(&mut self) -> Option<Schedule> {
        if std::mem::replace(&mut self.started, true) {
            None
        } else {
            Some(Schedule::new(0))
        }
    }

    fn next_task(
        &mut self,
        runnable: &[&Task],
        current: Option<TaskId>,
        is_yielding: bool,
    ) -> Option<TaskId> {
        if !is_yielding {
            if let Some(current) = current {
                if runnable.iter().any(|task| task.id() == current) {
                    return Some(current);
                }
            }
        }
        Some(
            runnable
                .iter()
                .find(|task| Some(task.id()) != current)
                .unwrap_or(&runnable[0])
                .id(),
        )
    }

    fn next_u64(&mut self) -> u64 {
        0
    }
}

#[test]
fn shuttle_fts_aborted_writer_does_not_report_corruption() {
    let scheduler = PctScheduler::new_from_seed(2735639250783491977, 3, 50);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(|| shuttle::future::block_on(fts_aborted_writer_scenario()));
}

async fn fts_aborted_writer_scenario() {
    use std::future::Future;
    use std::task::Poll;

    let dir = tempfile::tempdir().unwrap();
    let db = Builder::new_local(dir.path().join("fts.db").to_str().unwrap())
        .with_io("memory_yield")
        .experimental_index_method(true)
        .build()
        .await
        .unwrap();
    let setup = db.connect().unwrap();
    let mut rows = setup
        .query("PRAGMA journal_mode = 'experimental_mvcc'", ())
        .await
        .unwrap();
    while rows.next().await.unwrap().is_some() {}
    drop(rows);
    setup
        .execute_batch(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
         CREATE INDEX idx ON docs USING fts(body);
         CREATE TABLE padding(id INTEGER PRIMARY KEY);
         INSERT INTO docs VALUES (1, 'alpha');
         PRAGMA mvcc_checkpoint_threshold = -1;",
        )
        .await
        .unwrap();

    let ready = Arc::new(Barrier::new(2));
    let start = Arc::new(Barrier::new(2));
    let writer_handle = {
        let ready = ready.clone();
        let start = start.clone();
        let db = db.clone();
        turso_stress::future::spawn(async move {
            let writer = db.connect().unwrap();
            writer.execute("BEGIN CONCURRENT", ()).await.unwrap();
            let docs = (2..=201)
                .map(|id| format!("({id}, 'bravo')"))
                .collect::<Vec<_>>()
                .join(",");
            writer
                .execute(&format!("INSERT INTO docs VALUES {docs}"), ())
                .await
                .unwrap();
            let values = (1..=1025)
                .map(|id| format!("({id})"))
                .collect::<Vec<_>>()
                .join(",");
            writer
                .execute(&format!("INSERT INTO padding VALUES {values}"), ())
                .await
                .unwrap();
            let mut statement = writer.prepare("COMMIT").await.unwrap();
            let mut commit = Box::pin(statement.execute(()));
            std::future::poll_fn(|cx| match commit.as_mut().poll(cx) {
                Poll::Pending => Poll::Ready(()),
                Poll::Ready(result) => {
                    panic!("commit finished before the reader started: {result:?}")
                }
            })
            .await;
            ready.wait();
            start.wait();
            shuttle::thread::yield_now();
            drop(commit);
            drop(statement);
        })
    };

    ready.wait();
    let probe = db.connect().unwrap();
    probe.execute("BEGIN CONCURRENT", ()).await.unwrap();
    assert_eq!(
        query_i64(&probe, "SELECT count(*) FROM docs WHERE id = 2").await,
        1
    );
    drop(probe);
    let reader = db.connect().unwrap();
    reader.execute("BEGIN CONCURRENT", ()).await.unwrap();
    let mut optimize = reader.prepare("OPTIMIZE INDEX idx").await.unwrap();
    start.wait();
    let result = optimize.execute(()).await;
    writer_handle.await.unwrap();
    assert!(
        matches!(result, Ok(_) | Err(turso::Error::BusySnapshot(_))),
        "FTS returned an unexpected error after a writer aborted: {result:?}"
    );
}
