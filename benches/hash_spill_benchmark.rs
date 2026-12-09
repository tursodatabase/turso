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
use turso_core::{IOResult, MemoryIO};

#[cfg(not(target_family = "wasm"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Create a hash table with the given memory budget
fn create_hash_table(mem_budget: usize) -> HashTable {
    let io = Arc::new(MemoryIO::new());
    let config = HashTableConfig {
        mem_budget,
        num_keys: 1,
        collations: turso_core::alloc::vec![CollationSeq::BINARY],
        temp_store: turso_core::TempStore::Default,
        track_matched: false,
        partition_count: None,
    };
    HashTable::new(config, io).unwrap()
}

/// Insert one build row for each key, with the same payload in all rows
fn insert_entries(ht: &mut HashTable, keys: &[Vec<Value>], payload: &[Value]) {
    for (i, key) in keys.iter().enumerate() {
        while let IOResult::IO(_) = ht.insert(key, i as i64, payload, None).unwrap() {}
    }
}

/// Benchmark: Build phase with tight memory budget (forces frequent spilling)
#[turso_macros::codspeed_criterion_benchmark]
fn bench_build_tight_budget(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Build (Tight Budget)");
    let payload = text_payload(100);

    for count in [1000, 5000, 10000] {
        let keys = integer_keys(0..count);
        group.throughput(Throughput::Elements(count as u64));

        // 32KB budget - will spill frequently
        group.bench_with_input(BenchmarkId::new("integer_keys", count), &keys, |b, keys| {
            b.iter(|| {
                let mut ht = create_hash_table(32 * 1024);
                insert_entries(&mut ht, keys, &[]);
                let _ = ht.finalize_build(None);
                black_box(ht.has_spilled())
            });
        });

        // With 100-byte text payload per entry
        group.bench_with_input(
            BenchmarkId::new("with_100b_payload", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_hash_table(32 * 1024);
                    insert_entries(&mut ht, keys, &payload);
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
    let payload = text_payload(100);

    for count in [1000, 5000, 10000] {
        let keys = integer_keys(0..count);
        group.throughput(Throughput::Elements(count as u64));

        // 256KB budget - will spill less frequently
        group.bench_with_input(BenchmarkId::new("integer_keys", count), &keys, |b, keys| {
            b.iter(|| {
                let mut ht = create_hash_table(256 * 1024);
                insert_entries(&mut ht, keys, &[]);
                let _ = ht.finalize_build(None);
                black_box(ht.has_spilled())
            });
        });

        // With 100-byte text payload
        group.bench_with_input(
            BenchmarkId::new("with_100b_payload", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_hash_table(256 * 1024);
                    insert_entries(&mut ht, keys, &payload);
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
        let keys = integer_keys(0..count);
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe

        group.bench_with_input(BenchmarkId::new("tight_budget", count), &keys, |b, keys| {
            b.iter(|| {
                let mut ht = create_hash_table(32 * 1024);
                insert_entries(&mut ht, keys, &[]);
                let _ = ht.finalize_build(None);
                black_box(probe_entries(&mut ht, keys))
            });
        });

        group.bench_with_input(
            BenchmarkId::new("relaxed_budget", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_hash_table(256 * 1024);
                    insert_entries(&mut ht, keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, keys))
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
        let keys = text_keys("key_", count);
        group.throughput(Throughput::Elements(count as u64));

        // Binary collation
        group.bench_with_input(
            BenchmarkId::new("binary_collation", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let io = Arc::new(MemoryIO::new());
                    let config = HashTableConfig {
                        mem_budget: 64 * 1024,
                        num_keys: 1,
                        collations: turso_core::alloc::vec![CollationSeq::BINARY],
                        temp_store: turso_core::TempStore::Default,
                        track_matched: false,
                        partition_count: None,
                    };
                    let mut ht = HashTable::new(config, io).unwrap();
                    insert_entries(&mut ht, keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );

        // NOCASE collation (tests allocation-free hash optimization)
        group.bench_with_input(
            BenchmarkId::new("nocase_collation", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let io = Arc::new(MemoryIO::new());
                    let config = HashTableConfig {
                        mem_budget: 64 * 1024,
                        num_keys: 1,
                        collations: turso_core::alloc::vec![CollationSeq::NOCASE],
                        temp_store: turso_core::TempStore::Default,
                        track_matched: false,
                        partition_count: None,
                    };
                    let mut ht = HashTable::new(config, io).unwrap();
                    insert_entries(&mut ht, keys, &[]);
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
        let keys = integer_keys(0..count);
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe
        group.bench_with_input(
            BenchmarkId::new("build_and_probe", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    insert_entries(&mut ht, keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, keys))
                });
            },
        );

        // Every key comes twice, so half of the inserts find a duplicate.
        let distinct_keys = integer_keys((0..count).map(|i| i / 2));
        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(
            BenchmarkId::new("distinct", count),
            &distinct_keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    black_box(insert_distinct_entries(&mut ht, keys))
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Build + Probe without spilling, with key shapes of real tables:
/// text keys, NOCASE text keys, single-column payloads, duplicate keys, misses,
/// keys of more than one column, and long text keys
#[turso_macros::codspeed_criterion_benchmark]
fn bench_in_memory_key_shapes(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable In Memory Key Shapes");
    let payload = text_payload(32);

    for count in [1000, 100_000] {
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe
        let keys = text_keys("key_", count);
        group.bench_with_input(BenchmarkId::new("text_keys", count), &keys, |b, keys| {
            b.iter(|| {
                let mut ht = create_in_memory_hash_table();
                insert_entries(&mut ht, keys, &[]);
                let _ = ht.finalize_build(None);
                black_box(probe_entries(&mut ht, keys))
            });
        });

        // The build keys and the probe keys have different case.
        let build_keys = text_keys("Key_", count);
        let probe_keys = text_keys("key_", count);
        group.bench_with_input(
            BenchmarkId::new("nocase_keys", count),
            &(build_keys, probe_keys),
            |b, (build_keys, probe_keys)| {
                b.iter(|| {
                    let mut ht =
                        create_in_memory_hash_table_with_collations(turso_core::alloc::vec![
                            CollationSeq::NOCASE
                        ]);
                    insert_entries(&mut ht, build_keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, probe_keys))
                });
            },
        );

        let keys = integer_keys(0..count);
        group.bench_with_input(BenchmarkId::new("with_payload", count), &keys, |b, keys| {
            b.iter(|| {
                let mut ht = create_in_memory_hash_table();
                insert_entries(&mut ht, keys, &payload);
                let _ = ht.finalize_build(None);
                black_box(probe_entries(&mut ht, keys))
            });
        });

        // A probe reads all build rows of its key: four rows, or 100 rows as in a
        // join on a foreign key with few distinct values.
        for (name, rows_per_key) in [("four_rows_per_key", 4), ("hundred_rows_per_key", 100)] {
            let build_keys = integer_keys((0..count).map(|i| i / rows_per_key));
            let probe_keys = integer_keys(0..count / rows_per_key);
            group.bench_with_input(
                BenchmarkId::new(name, count),
                &(build_keys, probe_keys),
                |b, (build_keys, probe_keys)| {
                    b.iter(|| {
                        let mut ht = create_in_memory_hash_table();
                        insert_entries(&mut ht, build_keys, &[]);
                        let _ = ht.finalize_build(None);
                        black_box(probe_entries(&mut ht, probe_keys))
                    });
                },
            );
        }

        // The probe keys are 0, 2, 4, ..., so the half at or above `count` miss.
        let build_keys = integer_keys(0..count);
        let probe_keys = integer_keys((0..count).map(|i| i * 2));
        group.bench_with_input(
            BenchmarkId::new("half_probes_miss", count),
            &(build_keys, probe_keys),
            |b, (build_keys, probe_keys)| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    insert_entries(&mut ht, build_keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, probe_keys))
                });
            },
        );

        // Keys of three columns, with text longer than the short single-key
        // compare handles.
        let keys: Vec<Vec<Value>> = (0..count)
            .map(|i| {
                vec![
                    Value::from_i64(i as i64),
                    Value::Text(format!("customer-{i:032}").into()),
                    Value::from_i64((i % 7) as i64),
                ]
            })
            .collect();
        group.bench_with_input(
            BenchmarkId::new("three_column_keys", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table_with_collations(
                        turso_core::alloc::vec![CollationSeq::BINARY; 3],
                    );
                    insert_entries(&mut ht, keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, keys))
                });
            },
        );

        // Keys of two columns under NOCASE, four build rows for each key, and
        // probe keys with different case. The stored key records and the probe
        // key record have different bytes, so the rows after the first match
        // are compared value by value.
        let make_keys = |prefix: &str, n: usize| -> Vec<Vec<Value>> {
            (0..n)
                .map(|i| {
                    vec![
                        Value::Text(format!("{prefix}-{:032}", i / 4).into()),
                        Value::from_i64((i / 4) as i64),
                    ]
                })
                .collect()
        };
        let build_keys = make_keys("Region", count);
        let probe_keys: Vec<Vec<Value>> =
            make_keys("region", count).into_iter().step_by(4).collect();
        group.bench_with_input(
            BenchmarkId::new("two_column_nocase_four_rows_per_key", count),
            &(build_keys, probe_keys),
            |b, (build_keys, probe_keys)| {
                b.iter(|| {
                    let mut ht =
                        create_in_memory_hash_table_with_collations(turso_core::alloc::vec![
                            CollationSeq::NOCASE,
                            CollationSeq::BINARY
                        ]);
                    insert_entries(&mut ht, build_keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, probe_keys))
                });
            },
        );

        // Single-column text keys of 100 bytes, longer than the short
        // single-key compare handles.
        let keys: Vec<Vec<Value>> = (0..count)
            .map(|i| vec![Value::Text(format!("{i:0>100}").into())])
            .collect();
        group.bench_with_input(
            BenchmarkId::new("long_text_keys", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_in_memory_hash_table();
                    insert_entries(&mut ht, keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, keys))
                });
            },
        );
    }

    group.finish();
}

/// A hash table that never spills
fn create_in_memory_hash_table() -> HashTable {
    create_in_memory_hash_table_with_collations(turso_core::alloc::vec![CollationSeq::BINARY])
}

/// A hash table that never spills, with one key column for each collation
fn create_in_memory_hash_table_with_collations(
    collations: turso_core::alloc::Vec<CollationSeq>,
) -> HashTable {
    let io = Arc::new(MemoryIO::new());
    let config = HashTableConfig {
        mem_budget: usize::MAX,
        num_keys: collations.len(),
        collations,
        temp_store: turso_core::TempStore::Memory,
        track_matched: false,
        partition_count: None,
    };
    HashTable::new(config, io).unwrap()
}

/// Benchmark: A small build and probe that runs again and again on one table
/// after `clear()`, as a correlated subquery does with HashClear
#[turso_macros::codspeed_criterion_benchmark]
fn bench_clear_and_rebuild(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Clear And Rebuild");

    for count in [1, 4, 16] {
        let keys = integer_keys(0..count);
        group.throughput(Throughput::Elements(count as u64 * 2)); // build + probe
        group.bench_with_input(
            BenchmarkId::new("build_and_probe", count),
            &keys,
            |b, keys| {
                let mut ht = create_in_memory_hash_table();
                b.iter(|| {
                    ht.clear();
                    insert_entries(&mut ht, keys, &[]);
                    let _ = ht.finalize_build(None);
                    black_box(probe_entries(&mut ht, keys))
                });
            },
        );

        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(BenchmarkId::new("distinct", count), &keys, |b, keys| {
            let mut ht = create_in_memory_hash_table();
            b.iter(|| {
                ht.clear();
                black_box(insert_distinct_entries(&mut ht, keys))
            });
        });
    }

    group.finish();
}

/// Benchmark: Large payload serialization
#[turso_macros::codspeed_criterion_benchmark]
fn bench_large_payload_spill(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Large Payload Spill");
    let count = 1000;
    let keys = integer_keys(0..count);

    for payload_size in [100, 500, 1000] {
        let payload = text_payload(payload_size);
        group.throughput(Throughput::Bytes((count * payload_size) as u64));

        group.bench_with_input(
            BenchmarkId::new("payload_bytes", payload_size),
            &payload,
            |b, payload| {
                b.iter(|| {
                    let mut ht = create_hash_table(32 * 1024); // Tight budget to force spilling
                    insert_entries(&mut ht, &keys, payload);
                    let _ = ht.finalize_build(None);
                    black_box(ht.has_spilled())
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Spilled DISTINCT with many buffered entries per partition, and
/// with duplicates of keys that are already on disk
#[turso_macros::codspeed_criterion_benchmark]
fn bench_spilled_distinct(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashTable Spilled Distinct");

    for count in [10_000, 50_000] {
        let keys = integer_keys((0..count).map(|i| i / 2));
        group.throughput(Throughput::Elements(count as u64));

        group.bench_with_input(
            BenchmarkId::new("relaxed_budget", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_hash_table(256 * 1024);
                    black_box(insert_distinct_entries(&mut ht, keys))
                });
            },
        );

        // All keys come once, then all come again. The budget is small, so
        // when a key comes again, its first copy is usually on disk.
        let keys = integer_keys((0..count).chain(0..count));
        group.throughput(Throughput::Elements(count as u64 * 2));
        group.bench_with_input(
            BenchmarkId::new("duplicates_on_disk", count),
            &keys,
            |b, keys| {
                b.iter(|| {
                    let mut ht = create_hash_table(32 * 1024);
                    black_box(insert_distinct_entries(&mut ht, keys))
                });
            },
        );
    }

    group.finish();
}

/// One single-column integer key for each value. The benchmarks make their keys
/// before they start to measure, so that the measurement is the hash table work
/// and not the work to make the keys.
fn integer_keys(values: impl Iterator<Item = usize>) -> Vec<Vec<Value>> {
    values.map(|i| vec![Value::from_i64(i as i64)]).collect()
}

/// The single-column text keys `{prefix}0`, `{prefix}1`, ...
fn text_keys(prefix: &str, count: usize) -> Vec<Vec<Value>> {
    (0..count)
        .map(|i| vec![Value::Text(format!("{prefix}{i}").into())])
        .collect()
}

/// A payload of one text column with `text_size` bytes
fn text_payload(text_size: usize) -> [Value; 1] {
    [Value::Text("x".repeat(text_size).into())]
}

/// Probe each key and read all of its matches, as a hash join does. Returns the
/// number of matching build rows.
///
/// A spilled table is probed the way the VDBE does it: keys whose partition is
/// in memory are probed at once, and the other keys wait until their partition
/// is loaded, so each spilled partition is read from disk once. Loading a
/// partition for each key would evict and reload partitions again and again,
/// which a real join never does.
fn probe_entries(ht: &mut HashTable, keys: &[Vec<Value>]) -> usize {
    if !ht.has_spilled() {
        let mut found = 0;
        for key in keys {
            if ht.probe(key, None).unwrap().is_some() {
                found += 1 + count_next_matches(ht);
            }
        }
        return found;
    }

    let mut found = 0;
    // (partition, hash, key) for each key whose partition is on disk
    let mut deferred = Vec::new();
    for key in keys {
        let hash = ht.hash_keys(key);
        let partition_idx = ht.partition_index(hash);
        if !ht.is_partition_loaded(partition_idx) {
            deferred.push((partition_idx, hash, key));
        } else if ht
            .probe_partition_with_hash(partition_idx, hash, key, None)
            .unwrap()
            .is_some()
        {
            found += 1 + count_next_matches(ht);
        }
    }

    // Sort by partition so that each partition is loaded once, and probe all of
    // its keys before the next load can evict it.
    deferred.sort_by_key(|&(partition_idx, _, _)| partition_idx);
    for group in deferred.chunk_by(|a, b| a.0 == b.0) {
        let partition_idx = group[0].0;
        while let IOResult::IO(_) = ht.load_spilled_partition(partition_idx, None).unwrap() {}
        for &(_, hash, key) in group {
            if ht
                .probe_partition_with_hash(partition_idx, hash, key, None)
                .unwrap()
                .is_some()
            {
                found += 1 + count_next_matches(ht);
            }
        }
    }
    found
}

/// Read the rest of the matches of the last probe. Returns how many there were.
fn count_next_matches(ht: &mut HashTable) -> usize {
    let mut found = 0;
    while ht.next_match().unwrap().is_some() {
        found += 1;
    }
    found
}

/// Insert each key into a DISTINCT table. Returns the number of keys that were
/// not already in the table.
fn insert_distinct_entries(ht: &mut HashTable, keys: &[Vec<Value>]) -> usize {
    let mut inserted = 0;
    for key in keys {
        let added = loop {
            if let IOResult::Done(added) = ht.insert_distinct(key, None).unwrap() {
                break added;
            }
        };
        if added {
            inserted += 1;
        }
    }
    inserted
}

criterion_group! {
    name = benches;
    config = Criterion::default();
    targets = bench_build_tight_budget, bench_build_relaxed_budget, bench_build_and_probe, bench_text_key_hashing, bench_large_payload_spill, bench_in_memory, bench_in_memory_key_shapes, bench_clear_and_rebuild, bench_spilled_distinct
}

criterion_main!(benches);
