# Measuring PostgreSQL nesting resources

The comparison after rebasing onto vendored `pg_query` is in
[`RESULTS.md`](RESULTS.md). The earlier comparison is in
[`RESULTS-before-rebase.md`](RESULTS-before-rebase.md). The `results/`
directory holds medians and all seven samples for each case.

Run the same SQL on each revision with a 2 MiB worker stack. Each sample runs
in a fresh process. The probe warms the operation once, then measures its
second run. The two builds use the same source for the probe. The runner
changes the construction of `PostgresDialect` for revisions with an older
struct definition.

```sh
python3 postgres/tests/nesting-resources/run.py HEAD fix/tur-11-depth-errors \
  --profile release --samples 7 --output /tmp/tur11-release
python3 postgres/tests/nesting-resources/run.py HEAD fix/tur-11-depth-errors \
  --profile debug --samples 7 --output /tmp/tur11-debug
```

The runner exports every sample to `samples.csv` and one median per case to
`medians.csv`. It builds each revision in a private Git archive and target
directory. It reports a SQLSTATE as a result, and it records a signal or
`timeout` separately from an SQL error.

The stack sample paints a private 2 MiB pthread stack and counts the bytes
that the operation overwrites. The heap sample runs on an ordinary 2 MiB
thread with a counting Rust allocator. Peak and cumulative allocation bytes
count requested Rust allocation sizes. They omit C allocations in
`libpg_query`. The process high-water RSS includes C allocations and startup
costs. The heap sample also records wall time and the CPU time of its worker
thread. Time includes parsing, translation, planning and execution for an
`execute` case. CPU time includes work on the measured worker thread. The
stack sample changes the stack layout. Close to the depth limit, it can fail
where the heap sample succeeds. The `state` column reports both outcomes in
that case.

The case list includes 90, 120, 256, and 512 terms joined by `UNION ALL`.
It parses, prepares, and executes each chain so decoder costs can be
separated from planner costs. The `SelectStmt.larg` chain has no nested SQL
`Node` wrapper at each term.

Use medians of repeated release samples to compare byte and time values.
Run debug samples too because debug builds can have much larger recursive
frames. Compare only cases that succeed on both revisions when describing
resource reductions. A failed query can have low heap use because it stops
early. A very deep query must return a controlled SQL error, and the worker
must remain usable. The integration tests in
`postgres/tests/integration/postgres/nested_expressions.rs` check that
behavior. SQL conformance tests check the 16 and 64 level scalar cases.
