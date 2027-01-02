---
name: differential-fuzzer
description: How to run the differential fuzzer, which compares Turso against SQLite on generated SQL, and how to read its findings, reproduce them and record a known failure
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

`--profile window-functions` makes half of the result columns window
functions. `--window-function-probability 0.3` sets that share for each
profile: it adds window functions to another profile, and `0` removes them
from `window-functions`.

## Findings

A run does not stop at the first failure. For each failure the fuzzer:

1. Shrinks the script: it makes the smallest script that still shows the
   same kind of difference (the setup statements and one last statement on
   which the engines differ). This is the shrunk script.
2. Gives the script an id, `dfz-<10 hex digits>`. The id comes from the kind
   of difference, the shape of the last statement (literals become `?int`,
   `?text`, ...) and the keywords of the setup. Two seeds that find the same
   bug give the same id.
3. Continues. After a failed query, and after a statement that only one
   engine refuses, it continues on the same databases. After any other
   failure it starts again with empty databases, because the states of the
   engines can differ.

At the end the run prints one line per distinct failure:

```
dfz-ba374005df x3 [NEW] rows differ (blob where the reference has text)
    SELECT X'' || X''
dfz-4149c4f581 x1 [known (contains dfz-ba374005df: #4860)] rows differ (Turso has more rows)
    SELECT 0 WHERE 'a' BETWEEN 0 AND X'' || X''
```

The exit status is 1 only when a failure is `NEW`.

Two kinds of failure have an id without the statement. The fuzzer gives a
failure such a kind only when it has a proof. Without the proof the failure
is an ordinary finding.

1. One engine fails with the error of an expression that the result does
   not need (`..., from an expression that fails in both engines by itself
   and that the result does not need`).

   ```sql
   SELECT * FROM t WHERE CASE 0 WHEN 1 THEN 1 / 0 END;   -- tursopg: division by zero   PostgreSQL: no rows
   SELECT 1 / 0;                                         -- both: division by zero
   SELECT * FROM t WHERE CASE 0 WHEN 1 THEN 7 END;       -- both: no rows, also with NULL, 0, '' for 7
   ```

   The proof is the second and the third line: the expression fails in both
   engines by itself, and with a value in its place the engines agree and
   give the result of the engine that did not fail. The values are `NULL`,
   `0`, `1`, `''`, `TRUE`, `FALSE` and the literals of the statement.
   `SELECT 1 FROM t WHERE (1 / 0) > 0` has no such proof, because the value
   changes the rows.

2. The engines keep different rows of several equal rows (`rows differ
   (another one of several equal rows, ...)`).

   ```sql
   CREATE TABLE t (a); INSERT INTO t VALUES (0), (0.0);
   SELECT DISTINCT a FROM t;   -- 0 or 0.0: SQL does not say which one stays
   SELECT a FROM t;            -- 0 and 0.0
   ```

   The proof is the third line: the results are equal when 0 is equal to
   0.0, and each row of Turso is a row that SQLite gives for the statement
   without DISTINCT, without GROUP BY, or with UNION ALL.

A third kind has an id without the statement and needs no proof: one
engine refuses to prepare the statement, and the other engine runs it
(`only Turso refuses the statement (...)`). The id has the error message
and the kinds of the statements of the shrunk setup. For the script below
these are `ATTACH`, `CREATE TABLE` and `CREATE TEMP TRIGGER`. The refusals
with one error message after a setup of the same kinds have one id.

```sql
ATTACH ':memory:' AS aux;
CREATE TABLE aux.t(a);
CREATE TABLE u(b);
CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1); END;
INSERT INTO aux.t VALUES (1);   -- Turso: no such table: aux.u   SQLite: inserts the row
```

The engine that accepts the statement runs it in a way that leaves its
database as it was: SQLite runs a write in a savepoint and rolls it back,
and Turso runs only a query. So the run continues on the same databases.
The statement is skipped, with a warning in `test.sql`, when both engines
refuse it, when only one refuses a write in an open transaction, and when
SQLite needs more than a million steps of its bytecode to run it.

The file of a known failure with such an id makes each statement known
that the engine refuses with that message after a setup of the same kinds.
Another bug with the same message and the same kinds of setup statements
shows only after the file is gone.

`--shrink-seconds` (60) limits the time to shrink one script, and
`--shrink-seconds-total` (300) limits that time for the run. A script that
is not fully shrunk says `shrunk: partial` or `shrunk: no`; its id says
little about the cause, and it never counts as a known failure.
`--shrink-seconds 0` turns shrinking off.

Shrinking can end on a smaller expression that differs in another way
than the statement did: `SELECT quote(X'' || X'') < 'a'` (other rows) ends
as `SELECT X'' || X''` (blob or text). The finding then names the smaller
difference. If the statement also has a second bug, that bug shows again
after the first one is fixed.

## Known Failures

`testing/differential-oracle/known-failures/<id>.sql` is a finding file with
one more line, `-- status:`, which names the issue or says why the
difference is accepted:

```sql
-- id: dfz-ba374005df
-- status: #4860
SELECT X'' || X'';
```

A finding counts as known when its id has a file, or when its shrunk script
contains the expression of a known failure that needs no table (`X'' || X''`
above) with literals in the same places. A column name does not count as
the literal: `SELECT a || a FROM t` is not known by `X'' || X''`. To record
a failure, copy `simulator-output/findings/<id>.sql` to the directory and
add the `-- status:` line.

A known failure is a bug that is still open, or a difference that the team
accepts. It is not a test: the file must fail. The fix of the bug deletes
the file and adds the script as a `.sqltest` test, which must pass. When
you close the duplicates of an issue, keep the issue that a `-- status:`
line names open.

A run in which every finding is known exits with status 0, so that a known
bug does not stop each pull request. The run still prints each known
finding with its count.

```bash
cargo run --bin differential_fuzzer -- check-known      # each file must still fail with its id
cargo run --bin differential_fuzzer -- shrink some.sql  # shrink a script by hand and print its id
```

The test `known_failures_still_fail` runs the first command, and each run
does the same check before its first statement. The check replays each file
in the mode of its `-- mode:` line with every check on, so flags such as
`--mvcc` or `--no-integrity-check` do not change its result. A file
without a `-- mode:` line also makes the same failure known in a `--mvcc`
run. A file with `-- mode: mvcc` is for a failure that only MVCC mode has. When the check says
that the script does not fail any more, the fix landed: delete the file and
close the issue. When it says that a statement before the last one does not
run alike on both engines, the script says nothing about the bug: write it
again without that statement. On main, CI files one
issue per id that has no open issue (`scripts/fuzzer-issues.sh`). An id
whose issue was closed as "not planned" gets no new issue. A finding whose
script contains the script of another new finding of the run gets no issue
of its own: the issue of that finding names it. The failures of
a run that are not fully shrunk go into one issue together.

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
turns the mode on by itself. The state dumps and the finding files carry the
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
applies. A run with a new failure reports the failure only. A run whose
failures are all known failures still needs every shape.

## Output Files

All output goes to `simulator-output/` directory:

| File | Description |
|------|-------------|
| `findings/<id>.sql` | The shrunk script of each distinct failure, with its id, the difference and the seed in comments |
| `findings.json` | The same findings for tools: id, known status, difference, script, the seed and the statement that failed. The run writes both after each failure, so a run that is stopped keeps them |
| `test.sql` | All executed SQL statements. Failed statements prefixed with `-- FAILED:`, errors with `-- ERROR:` |
| `test-from-statement-<n>.sql` | The statements after a restart with empty databases, which happened at statement `<n>` |
| `schema.json` | Database schema at end of run |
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

3. **Read the finding file first.** `simulator-output/findings/<id>.sql` is
   the shrunk script of the failure. Its comments say how the
   engines differ. These files have the rest:
   - `turso-state.sql` / `sqlite-state.sql` - the full state of each engine
     at the last failure, as a script that can run again.
   - `test.sql` - every executed statement (a failed one is marked
     `-- FAILED:`). The shrinker starts from this history when the failure
     depends on how the state was built, not only on its contents.

4. **Probe the script with `differential_probe`.** It runs a
   statement-per-line script on Turso and SQLite side by side, prints both
   outcomes for every statement, marks divergences, and compares the final
   table contents. Exit code 1 means something diverged.
   ```bash
   cargo run -q -p differential-fuzzer --bin differential_probe -- \
       simulator-output/findings/dfz-ba374005df.sql
   ```
   Use it instead of piping SQL into the two shells: the tursodb shell cannot
   `ATTACH ':memory:' AS aux`, so fuzzer reproductions with an `aux` schema
   only run correctly through the probe. Reading from stdin also works:
   `echo "SELECT ~X'96';" | cargo run -q -p differential-fuzzer --bin differential_probe`.

5. **Shrink a script that you changed.** `differential_fuzzer shrink file.sql`
   shrinks the script again and prints the finding. The shrinker keeps an
   edit only when the engines still differ in the same way, so it does not
   move to another bug. It ends at the smallest expression on which the
   engines differ: `SELECT quote(X'' || X'') < 'a'` ends at
   `SELECT X'' || X''`.

6. The shrunk script becomes a `*.sqltest` regression (see the testing skill). A Rust test is for behavior `.sqltest` cannot express.

## Oracle Warnings

A difference is a warning, not a failure, when SQL does not define the
result. The fuzzer finds this out from SQLite itself: it runs the query
again on SQLite with `PRAGMA reverse_unordered_selects=ON`, with the
ties of each ORDER BY broken in both directions, and with the rows of each
table in ascending and in descending order of their rowids. When both engines give
rows and SQLite then gives other rows than before, the rows depend on the
order in which the engine reads them. Turso must still give the rows of
SQLite in each column that SQLite does not change: for
`SELECT group_concat(a), typeof(b) FROM t`, a difference in the second
column is a failure. The rule does not look into a column that SQLite
changes: a wrong value in `SELECT group_concat(a) || typeof(b) FROM t` is
only a warning. An error of one engine is a warning
only when SQLite shows the same outcome in another order: it fails too
when only Turso fails, and it gives the rows of Turso when only SQLite
fails.

```sql
SELECT a FROM t LIMIT 1;                      -- which row is first?
SELECT group_concat(a ORDER BY b) FROM t;     -- two rows with the same b
SELECT lead(a) OVER (ORDER BY b) FROM t;      -- two rows with the same b
SELECT sum(n) FROM big;                       -- integer overflow for 1, MAX, -1 and not for -1, 1, MAX
```

Reals that differ by at most 16 units in the last place are their own kind
of difference (`rows differ (last digits of a real)`). They are reported,
with one id per statement shape, so one known-failure file accepts them.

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
orphan rows; after DDL it also compares the catalogs. Findings work as in
SQLite mode: the run continues after a failure, each failure is shrunk,
and a known failure file has the line `-- mode: postgres`. The shrinker
uses one PostgreSQL database. An attempt runs on tursopg first, and it
runs on PostgreSQL only when the result of tursopg can still be the
failure. Attempts with the same setup run on the same tables: a
transaction or a savepoint undoes a statement that writes or that is in
an open transaction. The database is emptied when the setup changes and
for each attempt of a script that names a sequence, and
the shrunk script runs once more on an empty database. `shrink` and `check-known`
take `--dialect postgres`. When one engine alone fails inside a transaction,
the kind of the failure is the error, and the message also gives the
transaction states. When a replay of a query that has a LIMIT gives other
rows in the two engines, the query runs two more times on PostgreSQL, with
the rows that its ORDER BY does not order in ascending and in descending
order. When the two results differ, other rows of the same number from
tursopg are only a warning. `simulator-output/test.sql` holds the full
history, with the command that reproduces the run and the setup statements,
and `psql -f` replays it on an empty database. A statement that failed is a
`-- FAILED:` comment.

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
