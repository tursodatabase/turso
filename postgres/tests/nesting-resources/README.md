# Memory and stack use of nested PostgreSQL queries

Run from the repository root on a Unix host with a downward-growing stack,
pthreads, Python 3 and the Turso build tools. This probe was tested on arm64
macOS. Each revision needs the same PostgreSQL frontend APIs.

```sh
python3 postgres/tests/nesting-resources/run.py upstream/main HEAD \
  --samples 7 --output target/nesting-comparison
python3 postgres/tests/nesting-resources/run.py upstream/main HEAD \
  --profile debug --samples 7 --jobs 4 --output target/nesting-debug
```

The runner builds a release binary by default. Use `--profile debug` for
Cargo's dev profile. The timeout per process is 15 seconds in release and
120 seconds in debug. Each job runs the heap and stack probes in sequence.
Use the default of one job when comparing elapsed times. Jobs run in
separate processes and can compete for CPU time.

The runner builds a binary in a temporary Git archive for each
revision. It uses a separate Cargo target directory for each build. It adds
the probe and a direct dependency on the locked version of libc only to the
temporary copy of the frontend. Uncommitted changes are excluded. The output
directory must be new. It gets a binary named for each commit, a row for
each run in `samples.csv`, and the median of each metric in `medians.csv`.

To reuse binaries, give a revision as `revision=/path/to/its/binary`.
Choose the matching profile to set the timeout. Run
one case with the binary directly. The heap and stack modes use separate
processes because marking stack pages makes those pages resident.

```sh
binary=target/nesting-comparison/$(git rev-parse HEAD)
"$binary" heap execute 'SELECT (SELECT 1)'
"$binary" stack execute 'SELECT (SELECT 1)'
```

## What the probe measures

The runner interleaves revisions and uses a new process for each sample and
mode. It reports SQLSTATE, a signal, or a timeout separately from success.
If the heap worker aborts, the runner skips the stack probe for that
sample and leaves the measurements empty.
Compare cases with the same outcome. An early rejection can cost much less
than a successful execution.

- `parse` builds and drops the pg_query tree. `prepare` prepares and drops
  a PostgreSQL statement. `execute` runs the SQL with PgConnection.
  `embedded` calls the core connection with PostgresDialect. The embedded
  path can retry the SQL as SQLite. The cast case uses `1::bigint` to
  detect that fallback.
- Scalar depth counts the inner SELECTs around 1. The other shapes cover
  nested EXISTS with empty result lists, PREPARE, SELECT INTO, and CASE
  in a THEN branch. For a wide SELECT, depth is the number of columns.
- `stack_bytes` measures the distance from the top of a 2 MiB worker stack
  to the lowest byte changed after one operation. It includes worker startup,
  native code, and cleanup. The control measures the worker alone. A guard
  page sits below the stack. Unwritten space in a frame can go undetected.
- `peak_rust_bytes` measures the largest increase in live Rust allocation
  requests during a second operation on a warmed worker. `allocated_bytes`
  sums new requests and growth on reallocation. `retained_bytes` is the
  net change after the result is dropped. These counters exclude the input
  string, database setup, allocator overhead and native C allocations.
- `rss_bytes` is the peak resident size of the entire unpainted process
  from getrusage. It includes native allocations, startup and the warmup.
  Small differences can be page rounding or ordinary run-to-run variation.
- `ns` times the second operation with allocation counters active. Use it
  to spot large changes. For throughput, use a separate timing benchmark.

The probe reports resource use and whether execution succeeded. The SQL
conformance tests check the actual returned values.
