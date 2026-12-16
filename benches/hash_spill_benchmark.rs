#[cfg(not(feature = "codspeed"))]
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{
    black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput,
};

use std::sync::Arc;
use turso_core::types::Value;
use turso_core::vdbe::hash_table::{HashTable, HashTableConfig};
use turso_core::vdbe::CollationSeq;
use turso_core::{IOResult, MemoryIO, Numeric};

#[cfg(not(target_family = "wasm"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Create a hash table with the given memory budget
fn create_hash_table(mem_budget: usize) -> HashTable {
    let io = Arc::new(MemoryIO::new());
    let config = HashTableConfig {
        initial_buckets: 64,
        mem_budget,
        num_keys: 1,
        collations: turso_core::alloc::vec![CollationSeq::BINARY],
        temp_store: turso_core::TempStore::Default,
        track_matched: false,
        partition_count: None,
    };
    HashTable::new(config, io).unwrap()
}

/// Insert entries with integer keys and no payload
fn insert_integer_entries(ht: &mut HashTable, count: usize) {
    for i in 0..count {
        let key = turso_core::alloc::vec![Value::from_i64(i as i64)];
        let _ = ht.insert(key, i as i64, turso_core::alloc::vec![], None);
    }
}

/// Insert entries with integer keys and text payload. Each row is one list of
/// its key and its payload value, as HashBuild makes it.
fn insert_entries_with_text_payload(ht: &mut HashTable, count: usize, text_size: usize) {
    let payload_text: String = "x".repeat(text_size);
    for i in 0..count {
        let values = turso_core::alloc::vec![
            Value::from_i64(i as i64),
            Value::Text(payload_text.clone().into())
        ];
        let _ = ht.insert_row(values, i as i64, None);
    }
}

/// Insert entries with text keys (for NOCASE hash testing)
fn insert_text_key_entries(ht: &mut HashTable, count: usize) {
    for i in 0..count {
        let key = turso_core::alloc::vec![Value::Text(format!("key_{i}").into())];
        let _ = ht.insert(key, i as i64, turso_core::alloc::vec![], None);
    }
}

/// Benchmark: Build phase with tight memory budget (forces frequent spilling)
#[turso_macros::codspeed_criterion_benchmark]
fn bench_build_tight_budget(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Build (Tight Budget)");

    for count in [1000, 5000, 10000] {
        group.throughput(Throughput::Elements(count as u64));

        // 32KB budget - will spill frequently
        group.bench_with_input(
            BenchmarkId::new("integer_keys", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_hash_table(32 * 1024);
                    insert_integer_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );

        // With 100-byte text payload per entry
        group.bench_with_input(
            BenchmarkId::new("with_100b_payload", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_hash_table(32 * 1024);
                    insert_entries_with_text_payload(&mut ht, count, 100);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Build phase with relaxed memory budget (occasional spilling)
#[turso_macros::codspeed_criterion_benchmark]
fn bench_build_relaxed_budget(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Build (Relaxed Budget)");

    for count in [1000, 5000, 10000] {
        group.throughput(Throughput::Elements(count as u64));

        // 256KB budget - will spill less frequently
        group.bench_with_input(
            BenchmarkId::new("integer_keys", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_hash_table(256 * 1024);
                    insert_integer_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );

        // With 100-byte text payload
        group.bench_with_input(
            BenchmarkId::new("with_100b_payload", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_hash_table(256 * 1024);
                    insert_entries_with_text_payload(&mut ht, count, 100);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Build + Probe with spilling
#[turso_macros::codspeed_criterion_benchmark]
fn bench_build_and_probe(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Build+Probe");

    for count in [1000, 5000] {
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe

        group.bench_with_input(
            BenchmarkId::new("tight_budget", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    // Build phase
                    let mut ht = create_hash_table(32 * 1024);
                    insert_integer_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);

                    // Probe phase - look up every key
                    let mut found = 0;
                    for i in 0..count {
                        let key =
                            turso_core::alloc::vec![Value::Numeric(Numeric::Integer(i as i64))];
                        if ht.has_spilled() {
                            let partition_idx = ht.partition_for_keys(&key).unwrap();
                            if !ht.is_partition_loaded(partition_idx) {
                                while let Ok(IOResult::IO(_)) =
                                    ht.load_spilled_partition(partition_idx, None)
                                {
                                }
                            }
                            if ht
                                .probe_partition(partition_idx, &key, None)
                                .unwrap()
                                .is_some()
                            {
                                found += 1;
                            }
                        } else if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                        }
                    }
                    black_box(found)
                });
            },
        );

        group.bench_with_input(
            BenchmarkId::new("relaxed_budget", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    // Build phase
                    let mut ht = create_hash_table(256 * 1024);
                    insert_integer_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);

                    // Probe phase
                    let mut found = 0;
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::from_i64(i as i64)];
                        if ht.has_spilled() {
                            let partition_idx = ht.partition_for_keys(&key).unwrap();
                            if !ht.is_partition_loaded(partition_idx) {
                                while let Ok(IOResult::IO(_)) =
                                    ht.load_spilled_partition(partition_idx, None)
                                {
                                }
                            }
                            if ht
                                .probe_partition(partition_idx, &key, None)
                                .unwrap()
                                .is_some()
                            {
                                found += 1;
                            }
                        } else if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                        }
                    }
                    black_box(found)
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Text key hashing (tests NOCASE optimization)
#[turso_macros::codspeed_criterion_benchmark]
fn bench_text_key_hashing(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Text Keys");

    for count in [1000, 5000] {
        group.throughput(Throughput::Elements(count as u64));

        // Binary collation
        group.bench_with_input(
            BenchmarkId::new("binary_collation", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let io = Arc::new(MemoryIO::new());
                    let config = HashTableConfig {
                        initial_buckets: 64,
                        mem_budget: 64 * 1024,
                        num_keys: 1,
                        collations: turso_core::alloc::vec![CollationSeq::BINARY],
                        temp_store: turso_core::TempStore::Default,
                        track_matched: false,
                        partition_count: None,
                    };
                    let mut ht = HashTable::new(config, io).unwrap();
                    insert_text_key_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );

        // NOCASE collation (tests allocation-free hash optimization)
        group.bench_with_input(
            BenchmarkId::new("nocase_collation", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let io = Arc::new(MemoryIO::new());
                    let config = HashTableConfig {
                        initial_buckets: 64,
                        mem_budget: 64 * 1024,
                        num_keys: 1,
                        collations: turso_core::alloc::vec![CollationSeq::NOCASE],
                        temp_store: turso_core::TempStore::Default,
                        track_matched: false,
                        partition_count: None,
                    };
                    let mut ht = HashTable::new(config, io).unwrap();
                    insert_text_key_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Build + Probe and DISTINCT without spilling, from a few rows to
/// many more rows than the initial bucket count
#[turso_macros::codspeed_criterion_benchmark]
fn bench_in_memory(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable In Memory");

    for count in [100, 10_000, 100_000] {
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe
        group.bench_with_input(
            BenchmarkId::new("build_and_probe", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    insert_integer_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);
                    let mut found = 0;
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::from_i64(i as i64)];
                        if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                        }
                    }
                    black_box(found)
                });
            },
        );

        // Every key comes twice, so half of the inserts find a duplicate.
        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(BenchmarkId::new("distinct", count), &count, |b, &count| {
            b.iter(|| {
                let mut ht = create_in_memory_hash_table();
                let mut inserted = 0;
                for i in 0..count {
                    let key = [Value::from_i64((i / 2) as i64)];
                    let key_refs = [key[0].as_ref()];
                    if let Ok(IOResult::Done(true)) = ht.insert_distinct(&key, &key_refs, None) {
                        inserted += 1;
                    }
                }
                black_box(inserted)
            });
        });
    }

    group.finish();
}

/// Benchmark: Build + Probe without spilling, with key shapes of real tables:
/// text keys, NOCASE text keys, single-column payloads, duplicate keys, and misses
#[turso_macros::codspeed_criterion_benchmark]
fn bench_in_memory_key_shapes(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable In Memory Key Shapes");

    for count in [1000, 100_000] {
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe
        group.bench_with_input(BenchmarkId::new("text_keys", count), &count, |b, &count| {
            b.iter(|| {
                let mut ht = create_in_memory_hash_table();
                insert_text_key_entries(&mut ht, count);
                let _ = ht.finalize_build(None);
                let mut found = 0;
                for i in 0..count {
                    let key = turso_core::alloc::vec![Value::Text(format!("key_{i}").into())];
                    if ht.probe(key, None).unwrap().is_some() {
                        found += 1;
                    }
                }
                black_box(found)
            });
        });

        group.bench_with_input(
            BenchmarkId::new("nocase_keys", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table_with_collation(CollationSeq::NOCASE);
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::Text(format!("Key_{i}").into())];
                        let _ = ht.insert(key, i as i64, turso_core::alloc::vec![], None);
                    }
                    let _ = ht.finalize_build(None);
                    let mut found = 0;
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::Text(format!("key_{i}").into())];
                        if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                        }
                    }
                    black_box(found)
                });
            },
        );

        group.bench_with_input(
            BenchmarkId::new("with_payload", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    insert_entries_with_text_payload(&mut ht, count, 32);
                    let _ = ht.finalize_build(None);
                    let mut found = 0;
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::from_i64(i as i64)];
                        if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                        }
                    }
                    black_box(found)
                });
            },
        );

        // A probe reads all four build rows of its key.
        group.bench_with_input(
            BenchmarkId::new("four_rows_per_key", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::from_i64((i / 4) as i64)];
                        let _ = ht.insert(key, i as i64, turso_core::alloc::vec![], None);
                    }
                    let _ = ht.finalize_build(None);
                    let mut found = 0;
                    for key in 0..count / 4 {
                        let key = turso_core::alloc::vec![Value::from_i64(key as i64)];
                        if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                            while ht.next_match().unwrap().is_some() {
                                found += 1;
                            }
                        }
                    }
                    black_box(found)
                });
            },
        );

        // The probe keys are 0, 2, 4, ..., so the half at or above `count` miss.
        group.bench_with_input(
            BenchmarkId::new("half_probes_miss", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    insert_integer_entries(&mut ht, count);
                    let _ = ht.finalize_build(None);
                    let mut found = 0;
                    for i in 0..count {
                        let key = turso_core::alloc::vec![Value::from_i64((i * 2) as i64)];
                        if ht.probe(key, None).unwrap().is_some() {
                            found += 1;
                        }
                    }
                    black_box(found)
                });
            },
        );
    }

    group.finish();
}

/// A hash table that never spills, with the bucket count that the VDBE uses
fn create_in_memory_hash_table() -> HashTable {
    create_in_memory_hash_table_with_collation(CollationSeq::BINARY)
}

fn create_in_memory_hash_table_with_collation(collation: CollationSeq) -> HashTable {
    let io = Arc::new(MemoryIO::new());
    let config = HashTableConfig {
        initial_buckets: 1024,
        mem_budget: usize::MAX,
        num_keys: 1,
        collations: turso_core::alloc::vec![collation],
        temp_store: turso_core::TempStore::Memory,
        track_matched: false,
        partition_count: None,
    };
    HashTable::new(config, io).unwrap()
}

/// Benchmark: Large payload serialization
#[turso_macros::codspeed_criterion_benchmark]
fn bench_large_payload_spill(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Large Payload Spill");

    for payload_size in [100, 500, 1000] {
        let count = 1000;
        group.throughput(Throughput::Bytes((count * payload_size) as u64));

        group.bench_with_input(
            BenchmarkId::new("payload_bytes", payload_size),
            &payload_size,
            |b, &payload_size| {
                b.iter(|| {
                    let mut ht = create_hash_table(32 * 1024); // Tight budget to force spilling
                    insert_entries_with_text_payload(&mut ht, count, payload_size);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Spilled DISTINCT with many buffered entries per partition
#[turso_macros::codspeed_criterion_benchmark]
fn bench_spilled_distinct(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Spilled Distinct");

    for count in [10_000, 50_000] {
        group.throughput(Throughput::Elements(count as u64));

        group.bench_with_input(
            BenchmarkId::new("relaxed_budget", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let mut ht = create_hash_table(256 * 1024);
                    let mut inserted = 0usize;
                    for i in 0..count {
                        let key = [Value::from_i64((i / 2) as i64)];
                        let key_refs = [key[0].as_ref()];
                        loop {
                            if let Ok(IOResult::Done(added)) =
                                ht.insert_distinct(&key, &key_refs, None)
                            {
                                if added {
                                    inserted += 1;
                                }
                                break;
                            }
                        }
                    }
                    black_box(inserted)
                });
            },
        );
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default();
    targets = bench_build_tight_budget, bench_build_relaxed_budget, bench_build_and_probe, bench_text_key_hashing, bench_large_payload_spill, bench_in_memory, bench_in_memory_key_shapes, bench_spilled_distinct
}

criterion_main!(benches);
