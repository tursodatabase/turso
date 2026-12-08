//! CodSpeed memory benchmarks of the memory that open connections and
//! prepared statements keep. Each benchmark keeps `count` connections or
//! statements open at the same time, so its peak memory grows with `count`
//! times the memory of one connection or one statement. The database is made
//! before the measurement.

use divan::{Bencher, black_box};
use memory_benchmark::footprint::FootprintFixture;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(feature = "codspeed"))]
#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

const COUNTS: &[usize] = &[1, 8, 32];

fn main() {
    divan::main();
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

fn benchmark(
    bencher: Bencher,
    run: impl Fn(&tokio::runtime::Runtime, &FootprintFixture) -> usize + Sync,
) {
    static NEXT_DATABASE: AtomicUsize = AtomicUsize::new(0);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    bencher
        .with_inputs(|| {
            let path = std::env::temp_dir().join(format!(
                "turso-footprint-{}-{}.db",
                std::process::id(),
                NEXT_DATABASE.fetch_add(1, Ordering::Relaxed)
            ));
            rt.block_on(FootprintFixture::create(&path.to_string_lossy()))
                .unwrap()
        })
        .bench_local_refs(|fixture| {
            black_box(run(&rt, fixture));
        });
}
