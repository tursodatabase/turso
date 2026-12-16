# Live queries in Turso core

Enable the experimental `live-queries` Cargo feature on `turso_core`. Call
`watch()` on a prepared SELECT after binding its parameters. A watch takes
ownership of the statement. It uses the existing incremental view compiler
and keeps any group state in a private in-memory database.

```rust
// reader and writer are idle connections to the same Database in WAL mode.
writer.execute("CREATE TABLE task(id INTEGER PRIMARY KEY, done INTEGER)")?;
let mut tasks = reader.prepare("SELECT id FROM task WHERE done = 0")?.watch()?;
assert!(tasks.take_initial().unwrap().is_empty());

writer.execute("INSERT INTO task VALUES (1, 0), (2, 1)")?;
let added = tasks.try_next()?.unwrap();
assert_eq!(added.len(), 1);
assert_eq!(added[0].values[0].as_int(), Some(1));
assert_eq!(added[0].weight, 1);

writer.execute("UPDATE task SET done = 1 WHERE id = 1")?;
assert_eq!(tasks.try_next()?.unwrap()[0].weight, -1);
drop(tasks);
```

## Apply a patch

Start with an empty collection. Apply the initial rows once, then apply each
patch as a unit. For each row, add its signed weight to the number of copies of
that tuple in the collection. Remove tuples whose count reaches zero. Preserve
SQL value types when comparing tuples. The order of rows has no meaning.

A patch contains the net changes from one committed transaction. For example,
if two tasks with the same title leave a query that selects only the title,
the patch contains that title with weight -2. An update can remove one tuple
and add another. A transaction that leaves the result unchanged produces no
patch.

`try_next()` processes queued commits until it finds a patch or reaches its
work limit. `recv_timeout(duration)` can block the caller while waiting for a
change. Both run the incremental program on the calling thread. Drop the handle
to release the registration, its queue and the private database.

## Scope and cost

- Use an idle, full-access SQLite connection. All writers must share one
  `Database` in single-process WAL mode. Each watch has its own state.
- Start with an unordered SELECT from one ordinary rowid table in `main`.
  The incremental compiler supports filters, projections, DISTINCT and
  grouped aggregates. Joins, scalar aggregates, ORDER BY and LIMIT are
  outside this first version.
- Startup briefly reserves the writer to register against a pinned snapshot.
  It releases the reservation before the initial scan. Grouped queries scan
  the source in batches of 1,024 rows. The initial result and group state
  can still grow with the data.
- Writers capture input rows for watched tables. The reader evaluates filters,
  so even rows outside the result can use queue space. A transaction can
  stage up to 128 input batches. Each reader can queue up to 32 commits and
  4 MiB of serialized input. These limits exclude allocation overhead.
- A schema change, a gap in capture (including a spill of the change log or
  a previously prepared truncate), an overflow or an evaluation error ends
  the stream. On error, drop the handle and replace the local result with
  a fresh watch's snapshot. There is no durable replay position.

Run the example cases with
`cargo test -p core_tester --features live-queries --test integration_tests -- live_dbsp::`.
