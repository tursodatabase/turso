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
- The watch compiles the query and builds private state before it reserves
  the WAL writer. It then pins the snapshot, checks that the schema still
  matches, registers and releases the writer before scanning. If another
  writer holds the reservation, startup can return `LimboError::Busy`.
- A filter or projection runs the original SELECT for its snapshot. Grouped
  queries scan the source in batches of 1,024 rows to seed the accumulators.
  The initial result and group state can grow with the data.
- Writers capture input rows for watched tables. The reader evaluates filters,
  so even rows outside the result can use queue space. Each transaction can
  stage up to 128 input batches and 4 MiB of serialized rows per watched table.
  Each reader can queue up to 32 commits and 4 MiB of input. These limits
  exclude allocation overhead. A batch shared by several tables counts
  against each table's budget.

## Recover from a gap

If the watch loses input, `try_next()` and `recv_timeout()` return
`LimboError::LiveQueryInvalidated`. The engine removes the registration
immediately. Drop the handle, prepare the query again and replace the client
collection with the new snapshot. Use the same recovery if the incremental
program fails, for example on integer overflow. The first call returns the
evaluation error. There is no durable replay position.

- Queue overflow affects only the reader that fell behind.
- A transaction over budget, a spill of the change log, a previously prepared
  truncate or an incremental BLOB write can leave a gap for a table. Only
  watches of affected tables expire when the transaction commits.
- A schema change, in-place VACUUM, WAL import, external database restore or
  a switch to MVCC can invalidate the whole database's watches.

## Verify the behavior and cost

```sh
cargo test -p core_tester --features live-queries --test integration_tests -- live_dbsp::
cargo bench -p turso_benches --features live-queries --bench live_queries
```

The benchmark uses an in-memory WAL database with four groups. Each timed
update changes one row. It measures startup separately and compares the cost
of a write alone, a write followed by a fresh SELECT and a write followed by
consuming the next patch.
