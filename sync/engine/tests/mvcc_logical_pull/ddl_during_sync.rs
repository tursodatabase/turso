//! The app commits DDL on another thread while pulls and checkpoints run on a WAL database,
//! without the SDK's SyncBusyGate. A pull and a checkpoint end by publishing their own
//! connection's schema to the schema that new connections start from. If that replaced a
//! newer schema that the app committed meanwhile, a connection opened later would miss the
//! app's table or column.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use turso_core::{Connection, Value};
use turso_sync_engine::Result;

use crate::harness::{database_opts, retry_on_busy, step_error, InProcessServer, Remote, Replica};

/// Tables in the remote schema. Each schema publish parses every table, so a large schema
/// keeps the publish of a pull or checkpoint running long enough for app DDL to land inside it.
const REMOTE_TABLES: usize = 800;
/// Tables the app creates. Every pull replays all local changes that are not pushed, so each
/// app table makes every later pull slower.
const APP_TABLES: usize = 300;
const CHECKPOINTS_PER_PULL: usize = 4;

#[test]
fn app_ddl_during_wal_pulls_and_checkpoints() -> Result<()> {
    let mut setup = vec!["CREATE TABLE t(x TEXT)".to_string()];
    setup.extend((0..REMOTE_TABLES).map(|i| format!("CREATE TABLE remote_{i}(x)")));
    let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
    let remote = Remote::new_wal(&setup)?;
    let dir = Arc::new(tempfile::tempdir()?);
    let replica = Replica::open(
        &dir,
        InProcessServer::pages_only(remote.clone()),
        database_opts(),
    )?;
    let stop = AtomicBool::new(false);
    let app_done = AtomicBool::new(false);
    let rounds = thread::scope(|scope| -> Result<usize> {
        let app = scope.spawn(|| {
            let result = app_ddl(&replica, &stop);
            app_done.store(true, Ordering::Relaxed);
            result
        });
        let mut rounds = 0;
        let result = (|| -> Result<()> {
            while !app_done.load(Ordering::Relaxed) {
                remote
                    .execute_transaction(&[&format!("INSERT INTO t VALUES ('remote-{rounds}')")])?;
                retry_on_busy(|| replica.pull()).map_err(|e| step_error("pull", rounds, e))?;
                // A checkpoint publishes the schema too, but costs less than a pull.
                for _ in 0..CHECKPOINTS_PER_PULL {
                    retry_on_busy(|| replica.checkpoint())
                        .map_err(|e| step_error("checkpoint", rounds, e))?;
                }
                rounds += 1;
            }
            Ok(())
        })();
        stop.store(true, Ordering::Relaxed);
        app.join().unwrap()?;
        result?;
        Ok(rounds)
    })?;
    assert!(rounds > 0, "no pull ran during the app's DDL");

    replica.pull().map_err(|e| step_error("final pull", 0, e))?;
    replica
        .checkpoint()
        .map_err(|e| step_error("final checkpoint", 0, e))?;
    let conn = replica.connect()?;
    for table in 0..APP_TABLES {
        query(&conn, &format!("SELECT a, b FROM app_{table}"))
            .map_err(|e| step_error("final read", table, e))?;
    }
    assert_eq!(read_rows(&conn, "SELECT count(*) FROM t")?, rounds as i64);
    let check = conn.prepare("PRAGMA integrity_check")?.run_collect_rows()?;
    assert_eq!(check, vec![vec![Value::build_text("ok")]]);
    Ok(())
}

/// Creates [APP_TABLES] tables and adds a column to each, or stops early at `stop`. After each
/// commit, a new connection and a connection opened at the start must see the new table and
/// column.
fn app_ddl(replica: &Replica, stop: &AtomicBool) -> Result<()> {
    let conn = replica.connect()?;
    let old_conn = replica.connect()?;
    for n in 0..APP_TABLES {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        retry_on_busy(|| {
            conn.execute(format!("CREATE TABLE app_{n}(a)"))
                .map_err(Into::into)
        })
        .map_err(|e| step_error("CREATE TABLE", n, e))?;
        retry_on_busy(|| {
            conn.execute(format!("ALTER TABLE app_{n} ADD COLUMN b"))
                .map_err(Into::into)
        })
        .map_err(|e| step_error("ALTER TABLE", n, e))?;
        let mut new_conn = None;
        retry_on_busy(|| {
            new_conn = Some(replica.connect()?);
            Ok(())
        })
        .map_err(|e| step_error("connect", n, e))?;
        let new_conn = new_conn.unwrap();
        for conn in [&new_conn, &old_conn] {
            retry_on_busy(|| query(conn, &format!("SELECT a, b FROM app_{n}")))
                .map_err(|e| step_error("read of the new column", n, e))?;
        }
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

fn query(conn: &Arc<Connection>, sql: &str) -> Result<()> {
    conn.prepare(sql)?.run_collect_rows()?;
    Ok(())
}

fn read_rows(conn: &Arc<Connection>, sql: &str) -> Result<i64> {
    match &conn.prepare(sql)?.run_collect_rows()?[0][0] {
        Value::Numeric(turso_core::Numeric::Integer(value)) => Ok(*value),
        other => panic!("unexpected value {other:?}"),
    }
}
