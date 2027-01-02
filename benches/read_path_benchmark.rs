//! Read a table without indexes at three sizes. Each measurement runs one prepared
//! query to completion and resets it. A first run checks the result and warms the cache.
//!
//! Run with `cargo bench -p turso_benches --bench read_path_benchmark`.

use std::{sync::Arc, time::Duration};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{
    criterion_group, criterion_main, BenchmarkId, Criterion, Throughput,
};
#[cfg(not(feature = "codspeed"))]
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use turso_core::{ConnectOpts, Database, PlatformIO, SessionRole, Statement};
use turso_sqlite::SqliteDialect;

#[cfg(not(target_family = "wasm"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

enum Expected {
    Groups(usize),
    Distinct(usize),
    Scan(usize),
    Sorted,
}

#[turso_macros::codspeed_criterion_benchmark]
fn bench_reads(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("read_path");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));

    for rows in [10_000, 50_000, 200_000] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reads.db");
        #[allow(clippy::arc_with_non_send_sync)]
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // The multiplier is coprime to each table size. Every key occurs equally
        // often, and the scan does not deliver the keys in sorted order.
        conn.execute(format!(
            "PRAGMA cache_size = -65536;
             CREATE TABLE t(lo, mid, hi, a, b, c, d, e);
             INSERT INTO t
             SELECT value % 10, value * 7919 % ({rows} / 100), value * 7919 % {rows},
                    value, value + 1, value + 2, value + 3, value + 4
             FROM generate_series(0, {rows} - 1)"
        ))
        .unwrap();

        group.throughput(Throughput::Elements(rows as u64));
        let mut measure = |name: &str, sql: &str, expected: Expected| {
            group.bench_with_input(BenchmarkId::new(name, rows), sql, |bencher, sql| {
                let mut stmt = conn.prepare(sql).unwrap();
                check_result(&mut stmt, &expected, rows);
                stmt.reset().unwrap();

                bencher.iter(|| {
                    stmt.run_ignore_rows().unwrap();
                    stmt.reset().unwrap();
                });
            });
        };

        for (key, cardinality) in [("lo", 10), ("mid", rows / 100), ("hi", rows)] {
            measure(
                &format!("group_by_{key}"),
                &format!("SELECT {key}, count(*) FROM t GROUP BY {key}"),
                Expected::Groups(cardinality),
            );
            measure(
                &format!("distinct_{key}"),
                &format!("SELECT DISTINCT {key} FROM t"),
                Expected::Distinct(cardinality),
            );
        }

        measure("scan_1", "SELECT lo FROM t", Expected::Scan(1));
        measure("scan_4", "SELECT lo, mid, hi, a FROM t", Expected::Scan(4));
        measure("scan_8", "SELECT * FROM t", Expected::Scan(8));

        // The sorter uses the cache size as its buffer limit. Add the payload
        // during the query so that even the smaller cache holds the source table.
        let sort = "SELECT hi, zeroblob(256) FROM t ORDER BY hi";
        measure("order_by_memory", sort, Expected::Sorted);
        conn.execute("PRAGMA temp_store = FILE").unwrap();
        conn.execute(format!("PRAGMA cache_size = -{}", rows / 10))
            .unwrap();
        measure("order_by_file", sort, Expected::Sorted);
    }
    group.finish();
}

fn check_result(stmt: &mut Statement, expected: &Expected, rows: usize) {
    let expected_rows = match *expected {
        Expected::Groups(keys) | Expected::Distinct(keys) => keys,
        Expected::Scan(columns) => {
            assert_eq!(stmt.num_columns(), columns);
            rows
        }
        Expected::Sorted => rows,
    };
    let mut seen = vec![false; expected_rows];
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
        match *expected {
            Expected::Groups(_) | Expected::Distinct(_) => {
                let key = row.get::<i64>(0)? as usize;
                assert!(!seen[key], "duplicate key {key}");
                seen[key] = true;
                if let Expected::Groups(groups) = *expected {
                    assert_eq!(row.get::<i64>(1)?, (rows / groups) as i64);
                }
            }
            Expected::Sorted => assert_eq!(row.get::<i64>(0)?, count as i64),
            Expected::Scan(_) => {}
        }
        count += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(count, expected_rows);
}

criterion_group!(benches, bench_reads);
criterion_main!(benches);
