//! CodSpeed memory benchmarks of the memory that open databases, connections,
//! prepared statements, sorted rows, joined rows and foreign key reads keep.
//! Each benchmark keeps `count` databases, connections, statements, sorted
//! rows, joined rows or foreign key reads in memory at the same time, so its
//! peak memory grows with `count` times the memory of one of them. The
//! database files are made before the measurement.

use divan::{Bencher, black_box};
use memory_benchmark::footprint::{DatabaseFiles, FootprintFixture};
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(feature = "codspeed"))]
#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

const COUNTS: &[usize] = &[1, 8, 32];

/// Row counts of the table that `sorted_rows` sorts.
const SORTED_ROWS: &[usize] = &[1_000, 10_000];

/// Row count of the table that `spilled_sorted_rows` sorts. The sorter writes
/// about 35,000 of these rows to a file at a time, so it writes three sorted
/// runs.
const SPILLED_SORTED_ROWS: &[usize] = &[100_000];

/// Row count of each table that `joined_rows` joins.
const JOINED_ROWS: &[usize] = &[10_000];

/// Row count of the table whose keys `foreign_key_reads` reads.
const FOREIGN_KEY_READS: &[usize] = &[10_000];

fn main() {
    divan::main();
}

#[turso_macros::divan_bench_single_call(args = COUNTS, sample_size = 1)]
fn databases(bencher: Bencher, count: &usize) {
    let count = *count;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            rt.block_on(DatabaseFiles::create(&temp_path("databases"), count))
                .unwrap()
        })
        .bench_local_refs(|files| {
            black_box(rt.block_on(files.open_all()).unwrap());
        });
}

#[turso_macros::divan_bench_single_call(args = COUNTS, sample_size = 1)]
fn connections(bencher: Bencher, count: &usize) {
    let count = *count;
    benchmark(bencher, move |rt, fixture| {
        rt.block_on(fixture.open_connections(count)).unwrap()
    });
}

#[turso_macros::divan_bench_single_call(args = COUNTS, sample_size = 1)]
fn statements(bencher: Bencher, count: &usize) {
    let count = *count;
    benchmark(bencher, move |rt, fixture| {
        rt.block_on(fixture.prepare_statements(count)).unwrap()
    });
}

#[turso_macros::divan_bench_single_call(args = SORTED_ROWS, sample_size = 1)]
fn sorted_rows(bencher: Bencher, count: &usize) {
    let count = *count;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            let path = format!("{}.db", temp_path("sorted-rows"));
            rt.block_on(FootprintFixture::with_rows(&path, count))
                .unwrap()
        })
        .bench_local_refs(|fixture| {
            black_box(rt.block_on(fixture.sort_rows()).unwrap());
        });
}

#[turso_macros::divan_bench_single_call(args = SPILLED_SORTED_ROWS, sample_size = 1)]
fn spilled_sorted_rows(bencher: Bencher, count: &usize) {
    let count = *count;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            let path = format!("{}.db", temp_path("spilled-sorted-rows"));
            rt.block_on(FootprintFixture::with_rows(&path, count))
                .unwrap()
        })
        .bench_local_refs(|fixture| {
            black_box(rt.block_on(fixture.sort_rows_spilled()).unwrap());
        });
}

#[turso_macros::divan_bench_single_call(args = JOINED_ROWS, sample_size = 1)]
fn joined_rows(bencher: Bencher, count: &usize) {
    let count = *count;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            let path = format!("{}.db", temp_path("joined-rows"));
            rt.block_on(FootprintFixture::with_join_tables(&path, count))
                .unwrap()
        })
        .bench_local_refs(|fixture| {
            black_box(rt.block_on(fixture.join_rows()).unwrap());
        });
}

#[turso_macros::divan_bench_single_call(args = FOREIGN_KEY_READS, sample_size = 1)]
fn foreign_key_reads(bencher: Bencher, count: &usize) {
    let count = *count;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            let path = format!("{}.db", temp_path("foreign-key-reads"));

            rt.block_on(FootprintFixture::with_parent_rows(&path, count))
                .unwrap()
        })
        .bench_local_refs(|fixture| {
            black_box(rt.block_on(fixture.read_parent_rows()).unwrap());
        });
}

fn benchmark(
    bencher: Bencher,
    run: impl Fn(&tokio::runtime::Runtime, &FootprintFixture) -> usize + Sync,
) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            let path = format!("{}.db", temp_path("database"));
            rt.block_on(FootprintFixture::create(&path)).unwrap()
        })
        .bench_local_refs(|fixture| {
            black_box(run(&rt, fixture));
        });
}

/// A path in the temporary directory that no other input of this process
/// uses, without an extension.
fn temp_path(kind: &str) -> String {
    static NEXT_INPUT: AtomicUsize = AtomicUsize::new(0);
    std::env::temp_dir()
        .join(format!(
            "turso-footprint-{kind}-{}-{}",
            std::process::id(),
            NEXT_INPUT.fetch_add(1, Ordering::Relaxed)
        ))
        .to_string_lossy()
        .into_owned()
}
