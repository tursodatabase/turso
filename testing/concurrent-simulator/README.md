# Turso Whopper - Concurrent Simulator

Deterministic concurrent simulator for Turso.

## Swarm testing

A run with all workloads and fixed fault probabilities cannot get to some states.
For example, DELETE keeps tables small, ROLLBACK discards writes, and frequent checkpoints keep the WAL short.
With `--swarm`, the seed of each run also picks these settings:

- The workloads. Each workload is off in about half of the runs. The weight of each other workload is 1/4, 1/2, 1, 2, or 4 times its usual weight.
- The connections. In-process runs use 1 to 8 connections. Multiprocess runs use 2 to 4 processes, with 1 to 4 connections in each process.
- The reopen, allocation fault, and checkpoint probe probabilities. In multiprocess mode, the kill probability.
- With MVCC, the auto-checkpoint threshold: the default, 1 KiB, or 64 KiB of logical log.

Two rules apply to the workloads:

- A read workload that checks results always stays on, for example `PRAGMA integrity_check`. A write workload, such as `nextval`, can be off. Then the run does not use that feature.
- If BEGIN stays on, COMMIT or ROLLBACK also stays on. Otherwise, a transaction never ends.

A flag that you give keeps its value.
For example, `--swarm --max-connections 2` always uses two connections, and the seed picks the other settings.
`--swarm` works with the `fast`, `chaos`, and `ragnarok` modes, without `--elle`.
The other modes use their own workloads.
The swarm does not turn on `--enable-experimental-mvcc-passive-checkpoint`, because this checkpoint has open recovery bugs.

The output shows the settings of the run:

```text
mode = fast
seed = 14
swarm: --max-connections 6 --reopen-probability 0.001 --allocation-fault-probability 0.01 --checkpoint-probe-probability 0
swarm: workloads WalCheckpoint:5 CreateSimpleTable:10 SimpleSelect:5 Json:10 Update:8 Delete:8 ...
swarm: workloads off SimpleInsert CreateIndex CreateSequence NextVal SetVal ...
```

To repeat a run, use the same seed and the same flags:

```bash
SEED=14 cargo run --release -p turso_whopper -- --mode fast --swarm
```

CI runs in-process swarm profiles for WAL and MVCC on stable and nightly Rust.
On pull requests, iteration N uses seed N, so each pull request tests the same settings.
On pushes to main, each iteration uses a new random seed.
If an iteration fails, the log ends with the command that repeats the run.
CI does not run swarm profiles in multiprocess mode, because some of these runs take about one hour.

## FTS in WAL and MVCC

These profiles test full-text search (FTS) in WAL and MVCC.
FTS finds documents that contain a search word.
The FTS profiles use WAL by default.
Add `--enable-mvcc` to use MVCC.

WAL allows one writer at a time.
WAL writers use `BEGIN IMMEDIATE`, and WAL readers use `BEGIN DEFERRED`.
MVCC uses `BEGIN CONCURRENT` for write transactions that overlap.
A checkpoint copies committed changes to the database file.
A passive checkpoint does not wait for active transactions.
The MVCC profiles also enable passive checkpoints.

The profiles need at least two connections in one process.
They do not support encryption, Elle workloads, or `--multiprocess`.
A shared FTS cache stores index data between statements.
It keeps that data in memory.
The multiprocess driver does not open recovery copies or disable shared FTS caches during simulation steps.

Build Whopper and select a profile:

```bash
cargo build -p turso_whopper
SEED=8940 target/debug/turso_whopper --mode fts-merge --max-steps 100000
SEED=8940 target/debug/turso_whopper --mode fts-snapshots --max-steps 100000
SEED=8940 target/debug/turso_whopper --mode fts-recovery --max-steps 100000
```

Run the same profiles in MVCC:

```bash
SEED=8940 target/debug/turso_whopper --mode fts-merge --enable-mvcc --max-steps 100000
SEED=8940 target/debug/turso_whopper --mode fts-snapshots --enable-mvcc --max-steps 100000
SEED=8940 target/debug/turso_whopper --mode fts-recovery --enable-mvcc --max-steps 100000
```

An index merge combines smaller index parts.
A savepoint marks where to undo later transaction changes.
The profiles run these workloads:

- `fts-merge`: Several connections change rows that use the same small range of IDs.
  They update documents, request index merges, undo changes after savepoints, commit, and roll back.
  The index also merges automatically when it reaches the merge threshold.
- `fts-snapshots`: One reader keeps seeing the rows from its first read while other connections write and merge.
  The simulator disables shared FTS caches during simulation steps, so repeated statements load index data from storage.
- `fts-recovery`: The merge workload also cancels unfinished statements and opens copies of the current database files.
  The simulator copies the database and WAL before the original statement finishes or rolls back.
  If MVCC is enabled, it also copies the MVCC log.

A database view is data visible to a transaction.
Each profile compares FTS results with a table scan in the same view.
The comparison counts how often each row ID appears.
If FTS returns a row twice, the comparison fails.
Savepoint tests also make sure that rollback keeps changes made before the savepoint.
Every run reopens the database and compares results for every test word.

The output counts completed result comparisons, recovery copies, and canceled statements.
It also counts OPTIMIZE statements, commits, savepoint rollbacks, reads from an old view, and checkpoints.
An OPTIMIZE count does not prove that every statement merged index parts.
Another connection can already be doing the merge.

CI runs each profile in WAL and MVCC on stable and nightly Rust.
Each job runs ten random seeds at 100,000 steps per seed.
Each job sets the allocation failure probability to `0.001` per eligible allocation.
Only nightly jobs with `--cfg nightly` inject allocation failures.

During unfinished writes, commits, and checkpoints, `fts-recovery` opens file copies with a 2% probability per simulation step.
It cancels the statement with a 1% probability per step.
The copies contain complete writes that the simulator already issued.
They test recovery before the simulator finishes or cancels the original statement.
They do not test partly written pages, writes completed out of order, or unsaved writes lost after a power failure.

The simulator can switch connections when the engine pauses execution or waits for I/O.
Two connections can read that an index key is missing and then both insert it.
If the engine never pauses between those steps, the simulator cannot switch connections to test that sequence.
That case still needs a separate test with a fixed execution order.

## Coverage

To collect line coverage from actual Whopper execution:

```bash
make whopper-coverage WHOPPER_RUNS=10
```

Pass regular Whopper CLI flags through `WHOPPER_ARGS`:

```bash
make whopper-coverage WHOPPER_RUNS=10 \
  WHOPPER_ARGS="--mode fast --max-steps 10000 --multiprocess --processes 2 --connections-per-process 2"
```

Reports are written to:

- `.coverage/whopper/report.txt`
- `.coverage/whopper/html/index.html`

## Running Elle Locally (macOS)

### One-time setup

```bash
brew install leiningen openjdk graphviz

sudo ln -sfn $(brew --prefix openjdk)/libexec/openjdk.jdk /Library/Java/JavaVirtualMachines/openjdk.jdk

# Build elle-cli
git clone --depth 1 https://github.com/ligurio/elle-cli.git /tmp/elle-cli
cd /tmp/elle-cli && lein uberjar
```

### Running sim and elle analysis

Get the seed from CI logs and run the sim:

```shell
cargo build -p turso_whopper
SEED=14201626211019268779 ./target/debug/turso_whopper \
    --elle list-append \
    --elle-output elle-history.edn \
    --max-steps 100000 \
    --enable-mvcc
```

and then elle:

```shell
java -jar /tmp/elle-cli/target/elle-cli-0.1.9-standalone.jar \
    --model list-append \
    --consistency-models snapshot-isolation \
    --verbose \
    --directory elle-results \
    elle-history.edn
```

### Foreign keys

Elle has no model of foreign keys. It finds cycles in the dependencies between the reads
and writes of the history. The reads of a foreign key check occur inside the engine, and
the history does not show them. Thus Elle cannot find a broken foreign key, and the
simulator searches for it.

With `--elle-foreign-keys`, the Elle table gets three foreign key columns that reference
the table `elle_parents`:

- `parent` references the `INTEGER PRIMARY KEY` of the parent. The engine checks it at the end of each statement.
- `lazy_parent` references a `UNIQUE` column of the parent, with `DEFERRABLE INITIALLY DEFERRED`. The engine checks it at COMMIT.
- `weak_parent` has `ON DELETE SET NULL`. A parent delete changes the Elle rows that reference the parent.

Each connection runs `PRAGMA foreign_keys = ON`. Half of the Elle writes also change one
foreign key column in the same statement. Thus the foreign key check decides if the Elle
write succeeds. Other workloads insert and delete parent rows.

If a write in a transaction fails with a foreign key error, the engine undoes only that
statement, and the transaction continues. The history gives the write a failed transaction
of its own, on process 1000000 plus the fiber number. If a read sees the value of that
write, Elle reports an aborted read (G1a).

The `ElleForeignKeysHold` property fails if a search finds a row that references a missing
parent. A search is a query or `PRAGMA foreign_key_check`. During the run, fibers search
outside of transactions. At the end of the run, the simulator reopens the database and
does both searches again.

```shell
./target/debug/turso_whopper \
    --elle list-append \
    --elle-foreign-keys \
    --elle-output elle-history.edn \
    --max-steps 100000
```

In MVCC mode, the foreign key checks of a `BEGIN CONCURRENT` transaction read its snapshot.
Thus one transaction can insert a child row while another deletes the parent, and both
commit ([#5955](https://github.com/tursodatabase/turso/issues/5955)). With `--enable-mvcc`,
the search finds such a row in most runs. For this reason, CI uses `--elle-foreign-keys`
only without MVCC.
