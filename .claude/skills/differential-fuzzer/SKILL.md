---
name: differential-fuzzer
description: How to run the differential fuzzer, which compares Turso against SQLite on generated SQL, and how to reproduce and minimize its failures
---

# Differential Fuzzer

The differential fuzzer compares Turso results against SQLite for generated SQL statements to find correctness bugs.

## Location

`testing/differential-oracle/fuzzer/`

## Running the Fuzzer

```bash
cargo run --bin differential_fuzzer -- --seed 12345 --keep-files   # reproducible run, keep .db files
cargo run --bin differential_fuzzer -- loop 50                     # 50 runs with random seeds; omit the count to run forever
```

Run with `--help` for all options (statement count, tables, columns, `--profile`, `--verbose`).

## Foreign Key Mode

```bash
cargo run --bin differential_fuzzer -- --seed 12345 --profile foreign-keys   # implies --foreign-keys
cargo run --bin differential_fuzzer -- --seed 12345 --profile ddl --foreign-keys
```

`--foreign-keys` runs both engines with `PRAGMA foreign_keys=ON`, generates
foreign keys (column and table constraints, composite keys, self-references,
all five actions, `DEFERRABLE INITIALLY DEFERRED`, cross-type columns),
upserts, `PRAGMA defer_foreign_keys` (set ON or OFF, or read), and child
values that hit existing parent keys. After every statement it compares
`PRAGMA foreign_key_check` on both engines, and after DDL it compares the
foreign keys of every table. `--profile foreign-keys`
turns the mode on by itself. The state dumps and `minimized.sql` carry the
mode as `PRAGMA foreign_keys=...` lines, so the probe and the shrinker replay
them with foreign keys on.

The generator also builds the foreign key shapes in `sql_gen::FkShape`
(composite keys, composite primary key parents, cascade chains, RESTRICT and
CASCADE siblings, self and mutual references, SET DEFAULT children,
cross-type keys, deferred keys, cross-schema keys, triggers on key tables):
while the schema lacks a shape that applies to the dialect, it favors the
statement that builds the shape (CREATE TABLE, or CREATE TRIGGER for a
trigger) and builds one. At the end of the run the results table shows, per
shape, how many statements wrote to a table of it. `--require-fk-shapes`
fails a run that completes without a write to a table of every shape that
applies; a run that stops on an oracle failure reports that failure.

## Column Statistics Mode

```bash
cargo run --bin differential_fuzzer -- --seed 12345 --profile joins --column-stats
```

`--column-stats` sets `PRAGMA analyze_options =
'column_stats_full_scan,row_sample_full_scan'` and runs `ANALYZE` on both
engines after every 25 statements, outside a transaction. SQLite ignores the
pragma. Turso then plans the statements with column statistics and row
samples, which are older than the data for most statements. The
pragma and each `ANALYZE` are lines of `test.sql`, so a replay gives Turso the
same statistics. The state dumps end with the two statements: their replay has
the statistics of the state at the failure, not those of the run.

## Hash Search Options

```bash
cargo run --bin differential_fuzzer -- --seed 12345 --profile joins --column-stats --hash-search-build-after 0
cargo run --bin differential_fuzzer -- --seed 12345 --profile joins --column-stats --hash-search-build-after 1 --hash-search-mem-budget 100
```

A hash search reads a table of a join with a hash table after some searches
with an index. The statement builds the hash table when these searches have
cost as much as the build, and the small tables of a run rarely reach that
moment. `--hash-search-build-after N` makes each hash search of a Turso
statement build its hash table after N searches (0: for the first search).
`--hash-search-mem-budget BYTES` sets the memory of each of these hash tables:
a hash table that gets larger stops its build, and the statement continues
without it. The optimizer gives a hash search only to a table with statistics,
so use these options with `--column-stats`. A failure reproduces only with the
same options.

## Output Files

All output goes to `simulator-output/` directory:

| File | Description |
|------|-------------|
| `test.sql` | All executed SQL statements. Failed statements prefixed with `-- FAILED:`, errors with `-- ERROR:` |
| `schema.json` | Database schema at end of run (or at failure) |
| `test.db` | Turso database file (only with `--keep-files`) |
| `test-sqlite.db` | SQLite database file (only with `--keep-files`) |

## Reproducing Errors

1. **Find the seed and profile** in the error output:
   ```
   INFO: Starting differential_fuzzer with config: SimConfig { seed: 12345, ..., weight_profile: Writes }
   ```

2. **Re-run with that seed and profile** (a seed only replays under the same profile):
   ```bash
   cargo run --bin differential_fuzzer -- --seed 12345 --profile writes --verbose --keep-files
   ```

3. **Read the minimized reproduction first.** On an oracle failure the fuzzer
   writes these files to `simulator-output/`:
   - `minimized.sql` - a shrunken state script plus the shrunken failing
     statement, produced automatically. Start here.
   - `turso-state.sql` / `sqlite-state.sql` - each engine's full state as a
     replayable script, when you need more than the minimized version kept.
   - `test.sql` - every executed statement (the failing one is marked
     `-- FAILED:`). The minimizer falls back to replaying this history when
     the failure depends on how the state was built, not just its contents.
   - `schema.json` - table structure at failure time.

4. **Probe the reproduction with `differential_probe`.** It runs a
   statement-per-line script on Turso and SQLite side by side, prints both
   outcomes for every statement, marks divergences, and compares the final
   table contents. Exit code 1 means something diverged.
   ```bash
   cargo run -q -p differential-fuzzer --bin differential_probe -- \
       simulator-output/minimized.sql
   ```
   Use it instead of piping SQL into the two shells: the tursodb shell cannot
   `ATTACH ':memory:' AS aux`, so fuzzer reproductions with an `aux` schema
   only run correctly through the probe. Reading from stdin also works:
   `echo "SELECT ~X'96';" | cargo run -q -p differential-fuzzer --bin differential_probe`.

5. **Bisect by editing the script.** Copy `minimized.sql`, simplify one thing
   at a time (replace an expression with a constant, drop a column, drop a
   state line), and re-run the probe after each edit. The divergence marker
   tells you immediately whether the edit kept the bug. This loop usually
   ends at a one-line statement you can hand to `EXPLAIN` on both engines.

6. The minimized failure becomes a `*.sqltest` regression (see the testing skill). A Rust test is for behavior `.sqltest` cannot express.

## Oracle Warnings

A LIMIT without ORDER BY that returns different rows in the two engines is a warning, not a failure.

## PostgreSQL Mode

`--dialect postgres` compares Turso's PostgreSQL frontend (tursopg) with a
real PostgreSQL server. The fuzzer runs the frontend in process through the
`turso_pg` crate, with foreign keys on. It needs a server URL in `PG_DSN` or
`--pg-dsn`; `with-postgres.sh` starts one in Docker:

```bash
postgres/conformance/with-postgres.sh cargo run -p differential-fuzzer --bin differential_fuzzer -- \
    --dialect postgres --seed 12345 --profile foreign-keys -n 1000
```

Each run creates and drops its own database (`dfz_<seed>_<pid>`) with the
schemas `public`, `auth` and `billing`. The oracle compares the outcome kind
(rows, command or error), the SQLSTATE (known gaps are allow-listed in
`fuzzer/pg/oracle.rs`), the rows as multisets, and the transaction state.
After writes and DDL it compares every table and checks that tursopg has no
orphan rows; after DDL it also compares the catalogs. There is no shrinker:
`simulator-output/test.sql` holds the full history, with the command that
reproduces the run and the setup statements, and `psql -f` replays it on an
empty database. After a divergence, the line after the failing statement is
`-- FAILED: the statement above diverged.`

The generator writes valid, type-correct PostgreSQL: PostgreSQL types,
schema-qualified tables (also tables of the same name in two schemas) and
typed expressions. `--profile foreign-keys` (or `--foreign-keys`) adds
cross-schema foreign keys, upserts and child values that hit parent keys; in
PostgreSQL mode that profile keeps to writes, upserts, transactions,
savepoints and DDL with simple conditions and SELECTs, which tursopg handles
like PostgreSQL.

## Known Gaps

Known differences between the engines are listed in
`sql_gen/src/known_gap.rs` (`KnownGap`). Most are Turso or tursopg bugs, and
some are SQLite behaviors that Turso does not copy. Each entry names its
issue when there is one. By default the generator avoids each one and the
comparison accepts its difference, and the run stats count how often each
avoidance changed a statement (`Avoided ...`) or accepted a difference
(`Accepted ...`). To see whether a gap still reproduces:

```bash
cargo run --bin differential_fuzzer -- --dialect postgres --list-known-gaps
cargo run --bin differential_fuzzer -- --profile foreign-keys --seed 1 -n 800 \
    --no-avoid-known-gap FailedStatementKeepsDeferredViolations
cargo run --bin differential_fuzzer -- --profile foreign-keys --no-avoid-known-gaps
```

The CI job `differential-fuzzer-known-gaps` does this for every gap on seeds
1 to 4. When a fix lands, delete the variant; the compiler shows every place
that used it. When a new bug stops most runs, add a variant for it.

## Tracing

Set `RUST_LOG` for more detailed output:

```bash
RUST_LOG=debug cargo run --bin differential_fuzzer -- --seed 12345
```
