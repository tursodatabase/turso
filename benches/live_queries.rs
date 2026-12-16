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
    let (_, mut update) = setup(Query::Group(rows));
    bencher.bench_local(|| write(&mut update));
}

#[derive(Clone, Copy, Debug)]
enum Query {
    Group(i64),
    Join(i64),
    RenameRole(i64),
}

const QUERIES: [Query; 4] = [
    Query::Group(128),
    Query::Group(16_384),
    Query::Join(128),
    Query::Join(4_096),
];

#[turso_macros::divan_bench_single_call(args = QUERIES)]
fn watch_startup(bencher: divan::Bencher, query: Query) {
    let (reader, _update) = setup(query);
    bencher.bench_local(|| {
        let mut live = prepare(&reader, query).watch().unwrap();
        divan::black_box(live.take_initial().unwrap());
    });
}

#[turso_macros::divan_bench_single_call(args = updates())]
fn write_and_rerun(bencher: divan::Bencher, query: Query) {
    let (reader, mut update) = setup(query);
    let mut select = prepare(&reader, query);
    assert_eq!(select.run_collect_rows().unwrap().len(), 4);
    bencher.bench_local(|| {
        write(&mut update);
        select.reset().unwrap();
        divan::black_box(select.run_collect_rows().unwrap());
    });
}

#[turso_macros::divan_bench_single_call(args = updates())]
fn write_and_drain(bencher: divan::Bencher, query: Query) {
    let (reader, mut update) = setup(query);
    let mut live = prepare(&reader, query).watch().unwrap();
    assert_eq!(live.take_initial().unwrap().len(), 4);
    write(&mut update);
    assert_eq!(live.try_next().unwrap().unwrap().len(), 2);
    bencher.bench_local(|| {
        write(&mut update);
        divan::black_box(live.try_next().unwrap().unwrap());
    });
}

fn updates() -> impl Iterator<Item = Query> {
    // Renaming a role affects one quarter of the joined rows.
    QUERIES.into_iter().chain([Query::RenameRole(4_096)])
}

fn setup(query: Query) -> (Arc<Connection>, Statement) {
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
    let rows = match query {
        Query::Group(n) | Query::Join(n) | Query::RenameRole(n) => n,
    };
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
    if matches!(query, Query::Join(_) | Query::RenameRole(_)) {
        writer
            .execute("CREATE TABLE roles(id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        writer
            .execute("INSERT INTO roles VALUES(0,'a'),(1,'b'),(2,'c'),(3,'d')")
            .unwrap();
    }
    let update = writer
        .prepare(match query {
            Query::RenameRole(_) => {
                "UPDATE roles SET name=CASE WHEN name='b' THEN 'z' ELSE 'b' END WHERE id=1"
            }
            _ => "UPDATE t SET points=points+1 WHERE id=1",
        })
        .unwrap();
    (connect(), update)
}

fn prepare(reader: &Arc<Connection>, query: Query) -> Statement {
    let sql = match query {
        Query::Group(_) => "SELECT role,count(*),sum(points) FROM t WHERE project=?1 GROUP BY role",
        Query::Join(_) | Query::RenameRole(_) => "SELECT r.name,count(*),sum(t.points) FROM t JOIN roles r ON r.id=t.role WHERE t.project=?1 GROUP BY r.name",
    };
    let mut stmt = reader.prepare(sql).unwrap();
    stmt.bind_at(NonZeroUsize::MIN, Value::from_i64(7)).unwrap();
    stmt
}

fn write(update: &mut Statement) {
    update.reset().unwrap();
    update.run_ignore_rows().unwrap();
}
