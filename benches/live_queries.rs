//! Compare the cost of a single committed update and a fresh grouped result.
//! Run with `cargo bench -p turso_benches --features live-queries --bench live_queries`.

use std::{num::NonZeroUsize, sync::Arc};
use turso_benches::Bencher;
use turso_core::{
    ConnectOpts, Connection, Database, MemoryIO, OpenOptions, SessionRole, Statement, Value,
};
use turso_sqlite::SqliteDialect;

fn main() {
    divan::main();
}

#[turso_macros::divan_bench(args = [128, 16_384])]
fn write_only(bencher: Bencher, rows: i64) {
    let (_, mut update) = setup(rows);
    bencher.bench_local(|| write(&mut update));
}

#[turso_macros::divan_bench(args = [128, 16_384])]
fn watch_startup(bencher: Bencher, rows: i64) {
    let (reader, _update) = setup(rows);
    bencher.bench_local(|| {
        let mut live = prepare(&reader).watch().unwrap();
        divan::black_box(live.take_initial().unwrap());
    });
}

#[turso_macros::divan_bench(args = [128, 16_384])]
fn write_and_rerun(bencher: Bencher, rows: i64) {
    let (reader, mut update) = setup(rows);
    let mut select = prepare(&reader);
    assert_eq!(select.run_collect_rows().unwrap().len(), 4);
    bencher.bench_local(|| {
        write(&mut update);
        select.reset().unwrap();
        divan::black_box(select.run_collect_rows().unwrap());
    });
}

#[turso_macros::divan_bench(args = [128, 16_384])]
fn write_and_drain(bencher: Bencher, rows: i64) {
    let (reader, mut update) = setup(rows);
    let mut live = prepare(&reader).watch().unwrap();
    assert_eq!(live.take_initial().unwrap().len(), 4);
    write(&mut update);
    assert_eq!(live.try_next().unwrap().unwrap().len(), 2);
    bencher.bench_local(|| {
        write(&mut update);
        divan::black_box(live.try_next().unwrap().unwrap());
    });
}

fn setup(rows: i64) -> (Arc<Connection>, Statement) {
    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let connect = || {
        db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    };
    let writer = connect();
    writer.execute("PRAGMA journal_mode=wal").unwrap();
    writer
        .execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, project INTEGER, role INTEGER, points INTEGER)",
        )
        .unwrap();
    writer
        .execute("CREATE INDEX by_project ON t(project,role)")
        .unwrap();
    writer
        .execute(format!(
            "WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<{rows})
         INSERT INTO t SELECT i,7,i%4,i FROM ids"
        ))
        .unwrap();
    let update = writer
        .prepare("UPDATE t SET points=points+1 WHERE id=1")
        .unwrap();
    (connect(), update)
}

fn prepare(reader: &Arc<Connection>) -> Statement {
    let mut stmt = reader
        .prepare("SELECT role,count(*),sum(points) FROM t WHERE project=?1 GROUP BY role")
        .unwrap();
    stmt.bind_at(NonZeroUsize::MIN, Value::from_i64(7)).unwrap();
    stmt
}

fn write(update: &mut Statement) {
    update.reset().unwrap();
    update.run_ignore_rows().unwrap();
}
