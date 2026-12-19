//! Brute-force SIMD linear scan vs DiskANN ANN index benchmark (#8235).
//!
//! Run: `cargo bench -p turso_benches --bench vector_ann_benchmark`

use divan::{black_box, Bencher};
use mimalloc::MiMalloc;
use std::sync::Arc;
use turso_core::{
    ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags, SessionRole, StepResult,
};
use turso_sqlite::SqliteDialect;

#[global_allocator]
static ALLOC: MiMalloc = MiMalloc;

const DIMS: usize = 64;
// Keep build setup bounded for CodSpeed simulation while still showing 4x scaling
// between brute-force linear scans and DiskANN beam search.
const ROW_COUNTS: [usize; 2] = [500, 2_000];

#[cfg(not(feature = "codspeed"))]
fn main() {
    divan::Divan::default().sample_count(10).main();
}

#[cfg(feature = "codspeed")]
fn main() {
    divan::main();
}

#[turso_macros::divan_bench_single_call(args = ROW_COUNTS)]
fn brute_force_cosine_top10(bencher: Bencher, rows: usize) {
    let (io, _db, conn, query_sql) = build_dataset(rows, None);
    bencher.bench_local(|| {
        let count = run_query_count(&io, &conn, &query_sql);
        black_box(count);
    });
}

#[turso_macros::divan_bench_single_call(args = ROW_COUNTS)]
fn diskann_cosine_top10(bencher: Bencher, rows: usize) {
    let (io, _db, conn, query_sql) = build_dataset(
        rows,
        Some("WITH (metric = 'cosine', max_degree = 32, search_list_size = 64, alpha = 1.2)"),
    );
    bencher.bench_local(|| {
        let count = run_query_count(&io, &conn, &query_sql);
        black_box(count);
    });
}

#[turso_macros::divan_bench_single_call(args = ROW_COUNTS)]
fn diskann_f8_cosine_top10(bencher: Bencher, rows: usize) {
    let (io, _db, conn, query_sql) = build_dataset(
        rows,
        Some(
            "WITH (metric = 'cosine', max_degree = 32, search_list_size = 64, alpha = 1.2, compress = 'f8')",
        ),
    );
    bencher.bench_local(|| {
        let count = run_query_count(&io, &conn, &query_sql);
        black_box(count);
    });
}

fn build_dataset(
    rows: usize,
    diskann_with: Option<&str>,
) -> (
    Arc<dyn turso_core::IO>,
    Arc<Database>,
    Arc<turso_core::Connection>,
    String,
) {
    let io: Arc<dyn turso_core::IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        Arc::clone(&io),
        ":memory:",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, emb BLOB)")
        .unwrap();
    if let Some(with_clause) = diskann_with {
        conn.execute(format!(
            "CREATE INDEX items_emb ON items USING diskann (emb) {with_clause}"
        ))
        .unwrap();
    }

    let mut seed = 0x517C_C1B7_2722_0A95_u64;
    conn.execute("BEGIN").unwrap();
    for id in 1..=(rows as i64) {
        let vec = next_unit_vector(&mut seed, DIMS);
        conn.execute(format!(
            "INSERT INTO items VALUES ({id}, vector32('{}'))",
            format_vector(&vec)
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let query = next_unit_vector(&mut seed, DIMS);
    let query_sql = format!(
        "SELECT id FROM items ORDER BY vector_distance_cos(emb, vector32('{}')) LIMIT 10",
        format_vector(&query)
    );
    (io, db, conn, query_sql)
}

fn run_query_count(
    io: &Arc<dyn turso_core::IO>,
    conn: &Arc<turso_core::Connection>,
    sql: &str,
) -> usize {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = 0usize;
    loop {
        match stmt.step().unwrap() {
            StepResult::Done => break,
            StepResult::Row => rows += 1,
            StepResult::IO | StepResult::Sleep { .. } => io.step().unwrap(),
            StepResult::Yield => {}
            StepResult::Interrupt | StepResult::Busy => panic!("unexpected step result"),
        }
    }
    rows
}

fn next_unit_vector(state: &mut u64, dims: usize) -> Vec<f32> {
    let mut out = Vec::with_capacity(dims);
    let mut sum_sq = 0.0f64;
    for _ in 0..dims {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let raw = ((*state >> 33) as f64 / (u32::MAX as f64)) * 2.0 - 1.0;
        sum_sq += raw * raw;
        out.push(raw as f32);
    }
    let norm = sum_sq.sqrt().max(1e-12);
    for x in &mut out {
        *x = (*x as f64 / norm) as f32;
    }
    out
}

fn format_vector(v: &[f32]) -> String {
    let mut out = String::from("[");
    for (idx, val) in v.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&format!("{val:.5}"));
    }
    out.push(']');
    out
}
