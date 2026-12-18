//! Benchmarks for encoding values into a SQLite record with
//! `ImmutableRecord::build`, the path that every INSERT, UPDATE and index
//! record takes. Each call reuses the buffer of the previous record, as the
//! VDBE does, so the measurement covers encoding and not allocation.

use divan::{black_box, AllocProfiler};
use mimalloc::MiMalloc;
use turso_benches::Bencher;
use turso_core::types::{ImmutableRecord, RecordBuf};
use turso_core::Value;

#[global_allocator]
static ALLOC: AllocProfiler<MiMalloc> = AllocProfiler::new(MiMalloc);

fn main() {
    divan::main();
}

#[turso_macros::divan_bench(args = ["1_int", "2_ints", "1_text_100", "4_mixed", "8_mixed"])]
fn build_record(bencher: Bencher, shape: &str) {
    let values = record_values(shape);
    let mut buf = Some(RecordBuf::alloc());
    bencher.bench_local(|| {
        let record = ImmutableRecord::build(black_box(values.iter()), buf.take().unwrap()).unwrap();
        black_box(record.get_payload());
        buf = Some(record.retire());
    });
}

fn record_values(shape: &str) -> Vec<Value> {
    match shape {
        "1_int" => vec![Value::from_i64(12345)],
        "2_ints" => vec![Value::from_i64(12345), Value::from_i64(7)],
        "1_text_100" => vec![Value::build_text("x".repeat(100))],
        "4_mixed" => vec![
            Value::from_i64(1_000_000),
            Value::from_i64(42),
            Value::build_text("hello world 12345678"),
            Value::from_f64(3.5),
        ],
        "8_mixed" => vec![
            Value::from_i64(1_000_000),
            Value::from_i64(42),
            Value::build_text("hello world 12345678"),
            Value::from_f64(3.5),
            Value::Null,
            Value::from_i64(-5),
            Value::build_text("abc"),
            Value::from_slice(&[1u8; 16]).unwrap(),
        ],
        other => panic!("unknown record shape: {other}"),
    }
}
