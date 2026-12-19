use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, LiveRow, MemoryIO, OpenOptions, Result,
    SessionRole, Value,
};
use turso_sqlite::SqliteDialect;

fn fixture() -> Result<(Arc<Connection>, Arc<Connection>)> {
    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_views(true)),
    )?;
    let c = || db.connect(ConnectOpts::new(SessionRole::Superuser));
    let w = c()?;
    w.execute("pragma journal_mode=wal")?;
    w.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, project INTEGER, done INTEGER, points INTEGER, title TEXT)")?;
    w.execute("CREATE INDEX filtered ON t(project,done)")?;
    Ok((w, c()?))
}

#[test]
fn issue_8850() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE foo(id INTEGER PRIMARY KEY)")?;
    let mut prepared = w.prepare("INSERT INTO foo VALUES (1),(2),(3)")?;
    let mut live = r.prepare("SELECT * FROM foo WHERE id < 10")?.watch()?;
    assert!(live.take_initial().unwrap().is_empty());
    assert!(live.take_initial().is_none());
    prepared.run_ignore_rows()?;
    let p = live.try_next()?.unwrap();
    assert_eq!(p.len(), 3);
    assert!(p.iter().all(|r| r.weight == 1));
    w.execute("INSERT INTO foo VALUES(11),(12),(13)")?;
    assert!(live.try_next()?.is_none());
    w.execute("INSERT INTO t(id) VALUES (1)")?;
    assert!(live.try_next()?.is_none());
    assert_eq!(r.db.live_query_count(), 1);
    drop(live);
    assert_eq!(r.db.live_query_count(), 0);
    Ok(())
}

#[test]
fn membership_and_unrelated_commits() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("INSERT INTO t VALUES(2,7,1,3,'closed')")?;
    let mut q = r.prepare("SELECT id,title FROM t WHERE project=?1 AND done=0")?;
    q.bind_at(NonZeroUsize::MIN, Value::from_i64(7))?;
    let mut live = q.watch()?;
    assert!(live.take_initial().unwrap().is_empty());
    w.execute("INSERT INTO t VALUES(1,7,0,1,'new')")?;
    assert_eq!(live.try_next()?.unwrap()[0].values[0].as_int(), Some(1));
    w.execute("UPDATE t SET done=0 WHERE id=2")?;
    assert_eq!(live.try_next()?.unwrap()[0].values[0].as_int(), Some(2));
    for n in 100..200 {
        w.execute(format!("INSERT INTO t VALUES({n},8,0,0,'other')"))?;
        assert!(live.try_next()?.is_none());
    }
    w.execute("UPDATE t SET title='new title' WHERE id=1")?;
    assert_eq!(live.try_next()?.unwrap().len(), 2);
    w.execute("UPDATE t SET project=8 WHERE id=2")?;
    assert_eq!(live.try_next()?.unwrap()[0].weight, -1);
    w.execute("DELETE FROM t")?;
    assert_eq!(live.try_next()?.unwrap().len(), 1);
    Ok(())
}

#[test]
fn commit_only_savepoint_and_constraint_failure() -> Result<()> {
    let (w, r) = fixture()?;
    let mut live = r.prepare("SELECT id,points FROM t")?.watch()?;
    w.execute("BEGIN")?;
    w.execute("INSERT INTO t(id,points) VALUES(1,10)")?;
    w.execute("SAVEPOINT x")?;
    w.execute("INSERT INTO t(id,points) VALUES(2,20)")?;
    w.execute("SAVEPOINT y")?;
    w.execute("DELETE FROM t")?;
    w.execute("ROLLBACK TO x")?;
    w.execute("RELEASE x")?;
    assert!(w.execute("INSERT INTO t(id) VALUES (3),(1)").is_err());
    assert!(live.try_next()?.is_none());
    w.execute("COMMIT")?;
    let p = live.try_next()?.unwrap();
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].values[0].as_int(), Some(1));
    w.execute("BEGIN")?;
    w.execute("DELETE FROM t")?;
    w.execute("ROLLBACK")?;
    assert!(live.try_next()?.is_none());
    w.execute("SAVEPOINT outermost")?;
    w.execute("UPDATE t SET points=12")?;
    w.execute("UPDATE t SET points=10")?;
    w.execute("RELEASE outermost")?;
    assert!(live.try_next()?.is_none());
    w.execute("UPDATE t SET points=points+1")?;
    assert_eq!(live.try_next()?.unwrap().len(), 2);
    assert!(live.try_next()?.is_none());
    Ok(())
}

type Bag = BTreeMap<String, i64>;
fn apply(bag: &mut Bag, patch: Vec<LiveRow>) {
    for r in patch {
        let key = format!("{:?}", r.values);
        let count = bag.entry(key).or_default();
        *count += r.weight;
        assert!(*count >= 0);
    }
    bag.retain(|_, n| *n > 0);
}

#[test]
fn differential() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("INSERT INTO t VALUES(1,7,0,2,'a'),(2,7,1,3,'b'),(3,7,0,2,'a'),(4,8,0,NULL,'a')")?;
    w.execute("CREATE TABLE projects(id INTEGER PRIMARY KEY, label TEXT)")?;
    w.execute("INSERT INTO projects VALUES(7,'red'), (8,'blue')")?;
    let schema = "SELECT type,name,rootpage,sql FROM sqlite_schema ORDER BY name";
    let original = r.prepare(schema)?.run_collect_rows()?;
    let mut qs = Vec::new();
    let queries = [
        ("SELECT id,title FROM t WHERE project=?1 AND done=0", 7),
        ("SELECT id,title FROM t WHERE project=?1 AND done=0", 8),
        ("SELECT title FROM t WHERE project=?1", 7),
        ("SELECT id,points*3-1 AS scaled FROM t WHERE points>?1", 2),
        (
            "SELECT done,count(*),sum(points),avg(points) FROM t WHERE project=?1 GROUP BY done",
            7,
        ),
        (
            "SELECT done,min(points),max(points),count(distinct points) \
             FROM t WHERE project=?1 GROUP BY done",
            7,
        ),
        (
            "SELECT title,count(*) FROM t WHERE project=?1 GROUP BY title HAVING count(*)>1",
            7,
        ),
        ("SELECT DISTINCT title FROM t WHERE project=?1", 7),
        ("SELECT t.title,p.label FROM t JOIN projects p ON t.project=p.id WHERE t.points>?1", 2),
        ("SELECT p.label,count(*),sum(t.points) FROM projects p JOIN t ON p.id=t.project WHERE t.done=?1 GROUP BY p.label", 0),
        ("SELECT DISTINCT t.title FROM t JOIN projects p ON p.id=t.project WHERE p.id>=?1", 7),
    ];
    for (sql, b) in queries {
        let bind = || -> Result<_> {
            let mut q = r.prepare(sql)?;
            q.bind_at(NonZeroUsize::MIN, Value::from_i64(b))?;
            Ok(q)
        };
        let mut live = bind()?.watch()?;
        let mut bag = Bag::new();
        apply(&mut bag, live.take_initial().unwrap());
        qs.push((sql, live, bag, bind()?));
    }
    assert_eq!(r.prepare(schema)?.run_collect_rows()?, original);
    let mut rng = 73u64;
    let mut next = |n| {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        (rng >> 32) % n
    };
    for tick in 0..=250 {
        if tick > 0 {
            w.execute("BEGIN")?;
            for j in 0..3 {
                if j == 1 {
                    w.execute("SAVEPOINT s")?;
                }
                let id = 1 + next(48);
                let project = 7 + next(2);
                let done = next(2);
                let points = next(12);
                let name = next(4);
                let sql = match next(8) {
                    0 => format!("DELETE FROM t WHERE id={id}"),
                    1 => format!("UPDATE t SET points=NULL WHERE id={id}"),
                    2 => format!("UPDATE t SET project={project},done={done} WHERE id={id}"),
                    3 => format!("UPDATE t SET points={points},title='t{name}' WHERE id={id}"),
                    4 => {
                        format!("UPDATE t SET done=1-done WHERE project={project} AND id%7={done}")
                    }
                    _ => format!(
                        "INSERT OR REPLACE INTO t VALUES({id},{project},{done},{points},'t{name}')"
                    ),
                };
                w.execute(sql)?;
            }
            match tick % 7 {
                0 => w.execute("DELETE FROM projects WHERE id=8")?,
                1 => w.execute("UPDATE projects SET label='red' WHERE id=8")?,
                2 => w.execute("INSERT OR REPLACE INTO projects VALUES(8,'blue')")?,
                3 => w.execute("DELETE FROM projects WHERE id=8")?,
                _ => (),
            }
            for (_, live, _, _) in &mut qs {
                assert!(live.try_next()?.is_none());
            }
            if tick % 5 == 0 {
                w.execute("ROLLBACK TO s")?;
            }
            w.execute("RELEASE s")?;
            w.execute(if tick % 9 == 0 { "ROLLBACK" } else { "COMMIT" })?;
        }
        for (sql, live, bag, oracle) in &mut qs {
            let before = bag.clone();
            let patch = live.try_next()?;
            let notified = patch.is_some();
            if let Some(p) = patch {
                apply(bag, p);
            }
            oracle.reset()?;
            let mut fresh = Bag::new();
            for row in oracle.run_collect_rows()? {
                *fresh.entry(format!("{row:?}")).or_default() += 1;
            }
            assert_eq!(*bag, fresh, "tick {tick} SQL {sql}");
            assert_eq!(notified, before != fresh, "tick {tick} SQL {sql}");
        }
    }
    assert_eq!(r.db.live_query_count(), qs.len());
    drop(qs);
    assert_eq!(r.db.live_query_count(), 0);
    assert_eq!(r.prepare(schema)?.run_collect_rows()?, original);
    Ok(())
}

#[test]
fn sparse_edits() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("BEGIN")?;
    let mut insert = w.prepare("INSERT INTO t(id,points) VALUES(?1,0)")?;
    for id in 1..=10000 {
        insert.reset()?;
        insert.bind_at(NonZeroUsize::MIN, Value::from_i64(id))?;
        insert.run_ignore_rows()?;
    }
    w.execute("COMMIT")?;
    let mut live = r.prepare("SELECT id,points FROM t")?.watch()?;
    assert_eq!(live.take_initial().unwrap().len(), 10000);
    w.execute("UPDATE t SET points=1 WHERE id IN (1,10000)")?;
    let p = live.try_next()?.unwrap();
    assert_eq!(p.len(), 4);
    assert!(p
        .iter()
        .all(|r| matches!(r.values[0].as_int(), Some(1 | 10000))));
    Ok(())
}

#[test]
fn wake_and_backlog() -> Result<()> {
    let (w, r) = fixture()?;
    let mut live = r.prepare("SELECT id FROM t WHERE id<10")?.watch()?;
    let sender = std::thread::spawn(move || -> Result<()> {
        std::thread::sleep(Duration::from_millis(30));
        w.execute("INSERT INTO t(id) VALUES(11)")?;
        w.execute("INSERT INTO t(id) VALUES(1)")?;
        w.execute("INSERT INTO t(id) VALUES(2)")?;
        Ok(())
    });
    for id in 1..=2 {
        let p = live.recv_timeout(Duration::from_secs(3))?.unwrap();
        assert_eq!(p[0].values[0].as_int(), Some(id));
    }
    sender.join().unwrap()?;
    assert!(live.recv_timeout(Duration::from_millis(2))?.is_none());
    Ok(())
}

#[test]
fn invalidation_and_unsupported_queries() -> Result<()> {
    let (w, r) = fixture()?;
    for sql in [
        "SELECT * FROM t ORDER BY points LIMIT 5",
        "SELECT random() FROM t",
        "SELECT t.id FROM t JOIN t x ON t.id=x.id JOIN t y ON y.id=x.id",
        "SELECT t.id FROM t LEFT JOIN t x ON t.id=x.id",
        "DELETE FROM t",
    ] {
        assert!(r.prepare(sql)?.watch().is_err(), "{sql}");
    }
    assert_eq!(r.db.live_query_count(), 0);
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    for id in 0..34 {
        w.execute(format!("INSERT INTO t(id) VALUES({id})"))?;
    }
    assert!(live.try_next().is_err());
    drop(live);
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("ALTER TABLE t ADD COLUMN comment TEXT")?;
    assert!(live.try_next().is_err());
    Ok(())
}

#[test]
fn coexist_with_persistent_view() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute(
        "CREATE MATERIALIZED VIEW totals AS SELECT project,count(*) AS n FROM t GROUP BY project",
    )?;
    let mut live = r
        .prepare("SELECT project,count(*) AS n FROM t GROUP BY project")?
        .watch()?;
    w.execute("INSERT INTO t(id,project) VALUES (1,7),(2,7)")?;
    let p = live.try_next()?.unwrap();
    assert_eq!(
        p[0].values,
        r.prepare("SELECT * FROM totals")?.run_collect_rows()?[0]
    );
    w.execute("BEGIN")?;
    w.execute("DELETE FROM t")?;
    assert!(w
        .prepare("SELECT * FROM totals")?
        .run_collect_rows()?
        .is_empty());
    w.execute("ROLLBACK")?;
    assert!(live.try_next()?.is_none());
    w.execute("DELETE FROM t WHERE id=1")?;
    assert_eq!(live.try_next()?.unwrap().len(), 2);
    assert_eq!(
        r.prepare("SELECT n FROM totals")?.run_collect_rows()?[0][0].as_int(),
        Some(1)
    );
    Ok(())
}

#[cfg(feature = "fs")]
#[test]
fn disk_reopen_no_persistent_state() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.db");
    let open = || {
        Database::open_file(
            Arc::new(turso_core::PlatformIO::new()?),
            path.to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
    };
    let schema = "SELECT name,type,sql,rootpage FROM sqlite_schema ORDER BY name";
    let expected;
    {
        let db = open()?;
        let w = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        w.execute("PRAGMA journal_mode=wal")?;
        w.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, owner TEXT, v INTEGER)")?;
        w.execute("INSERT INTO items VALUES (1,'o''neil',10)")?;
        let r = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        expected = r.prepare(schema)?.run_collect_rows()?;
        let mut p = r.prepare("SELECT owner, sum(v) FROM items WHERE owner=:who GROUP BY owner")?;
        p.bind_at(
            p.parameter_index(":who").unwrap(),
            Value::build_text("o'neil"),
        )?;
        let mut live = p.watch()?;
        assert_eq!(live.take_initial().unwrap()[0].values[1].as_int(), Some(10));
        assert_eq!(w.prepare(schema)?.run_collect_rows()?, expected);
        w.execute("UPDATE items SET v=42")?;
        let changed = live.try_next()?.unwrap();
        assert!(changed
            .iter()
            .any(|r| r.weight == 1 && r.values[1].as_int() == Some(42)));
        drop(live);
        assert_eq!(db.live_query_count(), 0);
        w.execute("UPDATE items SET v=v+1")?;
    }
    let db = open()?;
    let r = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_eq!(r.prepare(schema)?.run_collect_rows()?, expected);
    assert_eq!(
        r.prepare("SELECT v FROM items")?.run_collect_rows()?[0][0].as_int(),
        Some(43)
    );
    assert_eq!(
        r.prepare("PRAGMA integrity_check")?.run_collect_rows()?[0][0].to_text(),
        Some("ok")
    );
    Ok(())
}

#[test]
fn triggers_and_duplicate_projection() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE incoming(id INTEGER PRIMARY KEY)")?;
    w.execute("CREATE TRIGGER put AFTER INSERT ON incoming BEGIN INSERT INTO t(id,title) VALUES(new.id,'same'); END")?;
    let mut live = r.prepare("SELECT title FROM t")?.watch()?;
    let mut incoming = r.prepare("SELECT id FROM incoming")?.watch()?;
    w.execute("INSERT INTO incoming VALUES (1),(2),(3)")?;
    let ids = incoming.try_next()?.unwrap();
    assert_eq!(ids.len(), 3);
    assert!(ids
        .iter()
        .all(|row| row.weight == 1 && row.values.len() == 1));
    let p = live.try_next()?.unwrap();
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].weight, 3);
    w.execute("UPDATE t SET id=7 WHERE id=1")?;
    assert!(live.try_next()?.is_none());
    w.execute("DELETE FROM t WHERE id=7")?;
    assert_eq!(live.try_next()?.unwrap()[0].weight, -1);
    assert!(incoming.try_next()?.is_none());
    Ok(())
}

#[test]
fn large_statement_invalidates_safely() -> Result<()> {
    let (w, r) = fixture()?;
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("INSERT INTO t(id,title) VALUES (1,zeroblob(300000))")?;
    assert!(live.try_next().is_err());
    assert_eq!(
        r.prepare("SELECT count(*) FROM t")?.run_collect_rows()?[0][0].as_int(),
        Some(1)
    );
    drop(live);
    let mut replacement = r.prepare("SELECT id FROM t")?.watch()?;
    assert_eq!(replacement.take_initial().unwrap().len(), 1);
    Ok(())
}

#[test]
fn rollback_to_before_backpressure_gap() -> Result<()> {
    let (w, r) = fixture()?;
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("BEGIN")?;
    w.execute("INSERT INTO t(id) VALUES (1)")?;
    w.execute("SAVEPOINT s")?;
    for i in 2..135 {
        w.execute(format!("INSERT INTO t(id) VALUES ({i})"))?;
    }
    w.execute("ROLLBACK TO s")?;
    w.execute("INSERT INTO t(id) VALUES (200)")?;
    w.execute("COMMIT")?;
    assert_eq!(live.try_next()?.unwrap().len(), 2);
    Ok(())
}

#[test]
fn private_aggregate_failure_does_not_abort_writer() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("INSERT INTO t(id,project,points) VALUES(1,7,9223372036854775807)")?;
    let mut live = r
        .prepare("SELECT project, sum(points) FROM t GROUP BY project")?
        .watch()?;
    w.execute("INSERT INTO t(id,project,points) VALUES(2,7,1)")?;
    assert!(live.try_next().is_err());
    assert!(live.try_next().is_err());
    assert_eq!(
        r.prepare("SELECT count(*) FROM t")?.run_collect_rows()?[0][0].as_int(),
        Some(2)
    );
    Ok(())
}

#[test]
fn commit_during_grouped_snapshot_is_delivered_once() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (w, r) = fixture()?;
    w.execute(
        "WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<2050)
         INSERT INTO t(id,project,points) SELECT i,7,1 FROM ids",
    )?;

    // Commit on a second connection while the seed SELECT is still running.
    // This would fail with Busy if the watch held the writer lock during the scan.
    let inserted = Arc::new(AtomicBool::new(false));
    let flag = inserted.clone();
    r.set_progress_handler(
        500,
        Some(Box::new(move || {
            if w.db.live_query_count() == 1 && !flag.swap(true, Ordering::SeqCst) {
                w.execute("INSERT INTO t(id,project,points) VALUES (3000,7,2)")
                    .unwrap();
            }
            false
        })),
    );
    let mut live = r
        .prepare("SELECT project,count(*),sum(points) FROM t GROUP BY project")?
        .watch()?;
    r.set_progress_handler(0, None);
    assert!(inserted.load(Ordering::SeqCst));
    let snapshot = live.take_initial().unwrap();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].values[1].as_int(), Some(2050));
    assert_eq!(snapshot[0].values[2].as_int(), Some(2050));
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 2);
    assert!(patch
        .iter()
        .any(|row| row.weight == -1 && row.values == snapshot[0].values));
    let new = patch.iter().find(|row| row.weight == 1).unwrap();
    assert_eq!(new.values[1].as_int(), Some(2051));
    assert_eq!(new.values[2].as_int(), Some(2052));
    assert!(live.try_next()?.is_none());
    Ok(())
}

#[test]
fn backlog_byte_limit_is_per_reader() -> Result<()> {
    let (w, r) = fixture()?;
    let mut slow = r.prepare("SELECT id FROM t")?.watch()?;
    let mut fast = r.prepare("SELECT id FROM t")?.watch()?;
    // Every input fits the change log. Together they exceed the byte budget
    // before they reach the limit on the number of queued commits.
    for id in 1..=23 {
        w.execute(format!(
            "INSERT INTO t(id,title) VALUES ({id},zeroblob(200000))"
        ))?;
        assert_eq!(fast.try_next()?.unwrap()[0].values[0].as_int(), Some(id));
    }
    assert!(slow.try_next().is_err());
    assert!(fast.try_next()?.is_none());
    Ok(())
}

#[test]
fn bound_parameters_remain_invalid_for_stored_views() -> Result<()> {
    let (w, _) = fixture()?;
    assert!(w
        .execute("CREATE MATERIALIZED VIEW bad AS SELECT id FROM t WHERE id=?1")
        .is_err());
    Ok(())
}

#[test]
fn projection_and_filter_use_original_bindings() -> Result<()> {
    let (w, r) = fixture()?;
    let mut stmt = r.prepare("SELECT id, points + :offset FROM t WHERE project=:filter")?;
    stmt.bind_at(
        stmt.parameter_index(":offset").unwrap(),
        Value::from_i64(12),
    )?;
    stmt.bind_at(stmt.parameter_index(":filter").unwrap(), Value::from_i64(7))?;
    let mut live = stmt.watch()?;
    w.execute("INSERT INTO t(id,project,points) VALUES (1,7,1),(2,12,2)")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 1);
    assert_eq!(
        patch[0].values,
        vec![Value::from_i64(1), Value::from_i64(13)]
    );
    Ok(())
}

#[test]
fn projected_integer_and_real_are_distinct_changes() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE untyped(v)")?;
    w.execute("INSERT INTO untyped VALUES(1)")?;
    let mut live = r.prepare("SELECT v FROM untyped")?.watch()?;
    let snapshot = live.take_initial().unwrap();
    w.execute("UPDATE untyped SET v=1.0")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 2);
    let mut bag = Bag::new();
    apply(&mut bag, snapshot);
    apply(&mut bag, patch);
    let current = r.prepare("SELECT v FROM untyped")?.run_collect_rows()?;
    assert_eq!(bag, Bag::from([(format!("{:?}", current[0]), 1)]));
    Ok(())
}

#[test]
fn failed_snapshot_releases_reader_and_registration() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("INSERT INTO t(id,project,points) VALUES(1,7,9223372036854775807),(2,7,1)")?;
    let sql = "SELECT project,sum(points) FROM t GROUP BY project";
    assert!(r.prepare(sql)?.watch().is_err());
    assert_eq!(r.db.live_query_count(), 0);
    assert!(r.get_auto_commit());
    w.execute("DELETE FROM t WHERE id=1")?;
    let mut live = r.prepare(sql)?.watch()?;
    assert_eq!(live.take_initial().unwrap()[0].values[1].as_int(), Some(1));
    Ok(())
}

#[test]
fn incremental_blob_writes_cannot_leave_a_silent_gap() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE files(id INTEGER PRIMARY KEY, data BLOB)")?;
    w.execute("INSERT INTO files VALUES(1,zeroblob(4))")?;
    let mut files = r.prepare("SELECT data FROM files")?.watch()?;
    let mut tasks = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("BEGIN")?;
    let mut blob = w.blob_open("files", "data", 1, true)?;
    blob.write(0, b"abcd")?;
    blob.close()?;
    assert!(files.try_next()?.is_none());
    w.execute("ROLLBACK")?;
    assert!(files.try_next()?.is_none());

    let mut blob = w.blob_open("files", "data", 1, true)?;
    blob.write(0, b"abcd")?;
    blob.close()?;
    assert_eq!(
        r.prepare("SELECT hex(data) FROM files")?
            .run_collect_rows()?[0][0]
            .to_text(),
        Some("61626364")
    );
    assert!(files.try_next().is_err());
    w.execute("INSERT INTO t(id) VALUES(1)")?;
    assert_eq!(tasks.try_next()?.unwrap().len(), 1);
    Ok(())
}

#[test]
fn spilled_changes_only_invalidate_affected_tables() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE other(id INTEGER PRIMARY KEY, data BLOB)")?;
    let mut other = r.prepare("SELECT id FROM other")?.watch()?;
    let mut tasks = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("BEGIN")?;
    w.execute("INSERT INTO other VALUES(1,zeroblob(300000))")?;
    w.execute("INSERT INTO t(id) VALUES(42)")?;
    w.execute("COMMIT")?;
    assert!(other.try_next().is_err());
    assert_eq!(tasks.try_next()?.unwrap()[0].values[0].as_int(), Some(42));
    assert_eq!(r.db.live_query_count(), 1);
    Ok(())
}

#[test]
fn overflow_releases_capture_even_if_reader_is_idle() -> Result<()> {
    let (w, r) = fixture()?;
    let mut slow = r.prepare("SELECT id FROM t")?.watch()?;
    for id in 1..=33 {
        w.execute(format!("INSERT INTO t(id) VALUES({id})"))?;
    }
    assert_eq!(r.db.live_query_count(), 0);
    assert!(slow.try_next().is_err());
    let mut replacement = r.prepare("SELECT id FROM t")?.watch()?;
    drop(slow);
    assert_eq!(r.db.live_query_count(), 1);
    w.execute("INSERT INTO t(id) VALUES(34)")?;
    assert_eq!(
        replacement.try_next()?.unwrap()[0].values[0].as_int(),
        Some(34)
    );
    Ok(())
}

#[test]
fn fail_conflict_keeps_only_rows_written_before_failure() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("INSERT INTO t(id) VALUES(2)")?;
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("BEGIN")?;
    assert!(w
        .execute("INSERT OR FAIL INTO t(id) VALUES(1),(2),(3)")
        .is_err());
    assert!(live.try_next()?.is_none());
    w.execute("COMMIT")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 1);
    assert_eq!(patch[0].values[0].as_int(), Some(1));
    Ok(())
}

#[test]
fn live_query_ends_if_database_switches_to_mvcc() -> Result<()> {
    let (w, r) = fixture()?;
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    drop(r);
    w.execute("PRAGMA journal_mode=mvcc")?;
    assert!(w.mvcc_enabled());
    assert!(live.try_next().is_err());
    assert!(w.prepare("SELECT id FROM t")?.watch().is_err());
    Ok(())
}

#[cfg(feature = "fs")]
#[test]
fn vacuum_replaces_watched_root_pages() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vacuum.db");
    let db = Database::open(
        Arc::new(turso_core::PlatformIO::new()?),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_vacuum(true)),
    )?;
    let w = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    w.execute("PRAGMA journal_mode=wal")?;
    w.execute("CREATE TABLE discard(id INTEGER PRIMARY KEY)")?;
    w.execute("CREATE TABLE keep(id INTEGER PRIMARY KEY)")?;
    w.execute("DROP TABLE discard")?;
    let mut live = w.prepare("SELECT id FROM keep")?.watch()?;
    w.execute("VACUUM")?;
    assert!(live.try_next().is_err());
    Ok(())
}

#[test]
fn same_name_temp_table_does_not_watch_main() -> Result<()> {
    let (_w, r) = fixture()?;
    r.execute("CREATE TEMP TABLE t(id INTEGER PRIMARY KEY)")?;
    assert!(r.prepare("SELECT id FROM t")?.watch().is_err());
    Ok(())
}

#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
#[test]
fn imported_wal_frames_require_a_fresh_snapshot() -> Result<()> {
    let (source, _) = fixture()?;
    let (target, r) = fixture()?;
    let mut live = r.prepare("SELECT id FROM t")?.watch()?;
    source.execute("INSERT INTO t(id) VALUES(7)")?;
    let mut frame = [0u8; 24 + 4096];
    target.wal_insert_begin()?;
    for id in target.wal_state()?.max_frame + 1..=source.wal_state()?.max_frame {
        source.wal_get_frame(id, &mut frame)?;
        target.wal_insert_frame(id, &frame)?;
    }
    target.wal_insert_end(false)?;
    assert_eq!(
        r.prepare("SELECT id FROM t")?.run_collect_rows()?[0][0].as_int(),
        Some(7)
    );
    assert!(matches!(
        live.try_next(),
        Err(turso_core::LimboError::LiveQueryInvalidated(_))
    ));
    Ok(())
}

#[test]
fn rollback_to_savepoint_restores_all_table_queues() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE other(id INTEGER PRIMARY KEY, data BLOB)")?;
    let mut a = r.prepare("SELECT id FROM t")?.watch()?;
    let mut b = r.prepare("SELECT id FROM other")?.watch()?;
    w.execute("BEGIN")?;
    w.execute("INSERT INTO t(id) VALUES (1)")?;
    w.execute("SAVEPOINT p")?;
    w.execute("INSERT INTO other VALUES(2, zeroblob(300000))")?;
    w.execute("INSERT INTO t(id) VALUES (3)")?;
    w.execute("ROLLBACK TO p")?;
    w.execute("INSERT INTO other(id) VALUES (4)")?;
    w.execute("COMMIT")?;
    for (watch, id) in [(&mut a, 1), (&mut b, 4)] {
        let patch = watch.try_next()?.unwrap();
        assert_eq!(patch.len(), 1);
        assert_eq!(patch[0].values[0].as_int(), Some(id));
        assert!(watch.try_next()?.is_none());
    }
    Ok(())
}

#[test]
fn concurrent_writers_deliver_patches_in_commit_order() -> Result<()> {
    let (first, r) = fixture()?;
    let second = r.db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    first.execute("INSERT INTO t(id,points) VALUES(1,0)")?;
    let mut live = r.prepare("SELECT points FROM t WHERE id=1")?.watch()?;
    assert_eq!(live.take_initial().unwrap()[0].values[0].as_int(), Some(0));

    // The next writer can only read the increment after its predecessor commits.
    // Each old value must therefore equal the previous patch's new value.
    let start = Arc::new(std::sync::Barrier::new(2));
    let writers = [first, second].map(|conn| {
        let start = start.clone();
        std::thread::spawn(move || -> Result<()> {
            conn.set_busy_timeout(Duration::from_secs(5));
            start.wait();
            for _ in 0..10 {
                conn.execute("UPDATE t SET points=points+1 WHERE id=1")?;
            }
            Ok(())
        })
    });
    for writer in writers {
        writer.join().unwrap()?;
    }
    for before in 0..20 {
        let patch = live.try_next()?.unwrap();
        assert_eq!(patch.len(), 2);
        for (weight, value) in [(-1, before), (1, before + 1)] {
            assert!(patch
                .iter()
                .any(|row| row.weight == weight && row.values[0].as_int() == Some(value)));
        }
    }
    assert!(live.try_next()?.is_none());
    Ok(())
}

#[test]
fn watch_does_not_end_a_callers_transaction() -> Result<()> {
    let (w, r) = fixture()?;
    r.execute("BEGIN")?;
    r.execute("INSERT INTO t(id) VALUES(1)")?;
    assert!(r.prepare("SELECT id FROM t")?.watch().is_err());
    assert!(!r.get_auto_commit());
    assert!(w
        .prepare("SELECT id FROM t")?
        .run_collect_rows()?
        .is_empty());
    r.execute("COMMIT")?;
    let mut live = w.prepare("SELECT id FROM t")?.watch()?;
    assert_eq!(live.take_initial().unwrap().len(), 1);
    Ok(())
}

#[test]
fn deferred_constraint_keeps_failed_commit_private() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("PRAGMA foreign_keys=ON")?;
    w.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")?;
    w.execute("CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)")?;
    let mut live = r.prepare("SELECT id FROM child")?.watch()?;
    w.execute("BEGIN")?;
    w.execute("INSERT INTO child VALUES(8,1)")?;
    assert!(w.execute("COMMIT").is_err());
    assert!(live.try_next()?.is_none());
    w.execute("INSERT INTO parent VALUES(1)")?;
    w.execute("COMMIT")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 1);
    assert_eq!(patch[0].values[0].as_int(), Some(8));
    assert!(live.try_next()?.is_none());
    Ok(())
}

#[test]
fn join_keeps_each_commits_snapshot_when_the_reader_lags() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT)")?;
    w.execute("INSERT INTO t(id,project) VALUES(1,7)")?;
    let mut live = r
        .prepare("SELECT t.id,p.name FROM t JOIN projects AS p ON p.id=t.project")?
        .watch()?;
    assert!(live.take_initial().unwrap().is_empty());
    assert_eq!(r.db.live_query_count(), 1);

    // All the writes finish before the reader polls. Looking at the current
    // source btrees would miss both the original match and the rename.
    w.execute("INSERT INTO projects VALUES(7,'old')")?;
    w.execute("BEGIN")?;
    w.execute("UPDATE t SET project=8")?;
    w.execute("UPDATE projects SET id=8,name='new'")?;
    assert!(!w.get_auto_commit());
    w.execute("COMMIT")?;
    w.execute("DELETE FROM t")?;
    let first = live.try_next()?.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].weight, 1);
    assert_eq!(first[0].values[1], Value::from_text("old"));
    let rename = live.try_next()?.unwrap();
    assert_eq!(rename.len(), 2);
    assert!(rename
        .iter()
        .any(|x| x.values == first[0].values && x.weight == -1));
    let added = rename.iter().find(|x| x.weight == 1).unwrap();
    assert_eq!(added.values[1], Value::from_text("new"));
    let last = live.try_next()?.unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].weight, -1);
    assert_eq!(last[0].values, added.values);
    assert!(live.try_next()?.is_none());
    drop(live);
    assert_eq!(r.db.live_query_count(), 0);
    Ok(())
}

#[test]
fn join_both_tables_in_one_commit() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT)")?;
    w.execute("INSERT INTO projects VALUES(7,'red'),(8,'blue')")?;
    w.execute("INSERT INTO t(id,project,points) VALUES(1,7,2),(2,7,4)")?;
    let mut stmt = r.prepare("SELECT p.name, count(*), sum(t.points) FROM projects p INNER JOIN t ON p.id=t.project WHERE t.points>?1 GROUP BY p.name")?;
    stmt.bind_at(NonZeroUsize::MIN, Value::from_i64(1))?;
    let mut live = stmt.watch()?;
    let first = live.take_initial().unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].values[2].as_int(), Some(6));
    w.execute("BEGIN")?;
    w.execute("UPDATE projects SET name='green' WHERE id=8")?;
    w.execute("SAVEPOINT s")?;
    w.execute("DELETE FROM t")?;
    w.execute("DELETE FROM projects")?;
    w.execute("ROLLBACK TO s")?;
    w.execute("UPDATE t SET project=8,points=points-1")?;
    assert!(live.try_next()?.is_none());
    w.execute("COMMIT")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 2);
    assert!(patch
        .iter()
        .any(|x| x.values == first[0].values && x.weight == -1));
    let new = patch.iter().find(|x| x.weight == 1).unwrap();
    assert_eq!(new.values[0], Value::from_text("green"));
    assert_eq!(new.values[1].as_int(), Some(1));
    assert_eq!(new.values[2].as_int(), Some(3));
    assert!(live.try_next()?.is_none());
    Ok(())
}

#[test]
fn join_trigger_changes_both_inputs_and_preserves_duplicates() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE tags(project INTEGER, tag TEXT)")?;
    w.execute("CREATE TRIGGER add_tag AFTER INSERT ON t BEGIN INSERT INTO tags VALUES(new.project,'x'); END")?;
    let mut live = r
        .prepare("SELECT tag FROM t JOIN tags USING(project)")?
        .watch()?;
    assert!(live.take_initial().unwrap().is_empty());
    w.execute("INSERT INTO t(project) VALUES(1),(1),(NULL)")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 1);
    assert_eq!(patch[0].weight, 4);
    assert!(live.try_next()?.is_none());
    w.execute("DELETE FROM tags WHERE project=1")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 1);
    assert_eq!(patch[0].weight, -4);
    Ok(())
}

#[test]
fn join_queue_counts_commits_and_unregisters_both_tables() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")?;
    let sql = "SELECT t.id FROM t JOIN p ON t.project=p.id";
    let mut slow = r.prepare(sql)?.watch()?;
    let mut fast = r.prepare(sql)?.watch()?;
    for id in 1..=32 {
        w.execute("BEGIN")?;
        w.execute(format!("INSERT INTO p VALUES({id})"))?;
        w.execute(format!("INSERT INTO t(id,project) VALUES({id},{id})"))?;
        w.execute("COMMIT")?;
        assert_eq!(fast.try_next()?.unwrap().len(), 1);
    }
    assert_eq!(r.db.live_query_count(), 2);
    w.execute("DELETE FROM p WHERE id=8")?;
    assert_eq!(r.db.live_query_count(), 1);
    assert!(matches!(
        slow.try_next(),
        Err(turso_core::LimboError::LiveQueryInvalidated(_))
    ));
    assert_eq!(fast.try_next()?.unwrap()[0].weight, -1);
    drop(fast);
    assert_eq!(r.db.live_query_count(), 0);
    let mut fresh = r.prepare(sql)?.watch()?;
    w.execute("DELETE FROM t WHERE id=9")?;
    assert_eq!(fresh.try_next()?.unwrap()[0].weight, -1);
    Ok(())
}

#[test]
fn join_self_uses_one_input_for_both_scans() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("INSERT INTO t(id,project) VALUES(1,NULL),(2,1)")?;
    let mut live = r
        .prepare(
            "SELECT child.id,parent.id FROM t AS child JOIN t AS parent ON child.project=parent.id",
        )?
        .watch()?;
    assert_eq!(r.db.live_query_count(), 1);
    let init = live.take_initial().unwrap();
    assert_eq!(init.len(), 1);
    assert_eq!(init[0].values, [Value::from_i64(2), Value::from_i64(1)]);
    w.execute("UPDATE t SET project=2 WHERE id=1")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 1);
    assert_eq!(patch[0].weight, 1);
    assert_eq!(patch[0].values, [Value::from_i64(1), Value::from_i64(2)]);
    w.execute("DELETE FROM t WHERE id=2")?;
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 2);
    assert!(patch.iter().all(|row| row.weight == -1));
    assert!(live.try_next()?.is_none());
    Ok(())
}

#[test]
fn join_pins_both_inputs_before_the_first_scan() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE projects(id INTEGER PRIMARY KEY, label TEXT)")?;
    w.execute("INSERT INTO projects VALUES(7,'red')")?;
    w.execute(
        "WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<1030)
               INSERT INTO t(id,project) SELECT i,7 FROM ids",
    )?;
    let once = Arc::new(AtomicBool::new(false));
    let flag = once.clone();
    r.set_progress_handler(
        500,
        Some(Box::new(move || {
            if w.db.live_query_count() == 1 && !flag.swap(true, Ordering::SeqCst) {
                w.execute("BEGIN").unwrap();
                w.execute("UPDATE projects SET label='blue'").unwrap();
                w.execute("INSERT INTO t(project) VALUES(7)").unwrap();
                w.execute("COMMIT").unwrap();
            }
            false
        })),
    );
    let mut live = r
        .prepare("SELECT p.label FROM t JOIN projects p ON t.project=p.id")?
        .watch()?;
    r.set_progress_handler(0, None);
    assert!(once.load(Ordering::SeqCst));
    let initial = live.take_initial().unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].values[0], Value::from_text("red"));
    assert_eq!(initial[0].weight, 1030);
    let patch = live.try_next()?.unwrap();
    assert_eq!(patch.len(), 2);
    assert!(patch
        .iter()
        .any(|x| x.values == initial[0].values && x.weight == -1030));
    assert!(patch
        .iter()
        .any(|x| x.values[0] == Value::from_text("blue") && x.weight == 1031));
    assert!(live.try_next()?.is_none());
    Ok(())
}

#[test]
fn join_gap_on_one_input_expires_only_dependent_watches() -> Result<()> {
    let (w, r) = fixture()?;
    w.execute("CREATE TABLE projects(id INTEGER PRIMARY KEY, data BLOB)")?;
    let mut live = r
        .prepare("SELECT t.id FROM t JOIN projects p ON t.project=p.id")?
        .watch()?;
    let mut single = r.prepare("SELECT id FROM t")?.watch()?;
    w.execute("BEGIN")?;
    w.execute("INSERT INTO t(id,project) VALUES(1,7)")?;
    w.execute("INSERT INTO projects VALUES(7,zeroblob(300000))")?;
    w.execute("COMMIT")?;
    assert!(matches!(
        live.try_next(),
        Err(turso_core::LimboError::LiveQueryInvalidated(_))
    ));
    assert_eq!(r.db.live_query_count(), 1);
    assert_eq!(single.try_next()?.unwrap()[0].values[0].as_int(), Some(1));
    drop(single);
    assert_eq!(r.db.live_query_count(), 0);
    Ok(())
}
