# stress-server

`turso_stress_server` is a stress test of Turso with a server and test commands. It looks for crashes, damage and
statements that do not end. It does not examine the data of the rows.

The older stress test, `turso_stress` (`testing/stress`), is one process that does all the work. Antithesis runs the
two tools in the same experiment until the team removes the older one. The Antithesis template of this tool is
[`testing/antithesis/stress-server`](../antithesis/stress-server).

## The Template

The `stress-server` template runs `turso_stress_server` as one server and many clients:

- The stress server is the only process that opens the database. It runs in the `stress-server` container for the
  full timeline. It runs the SQL of its clients, with one database connection for each client connection.
- A test command is one run of `turso_stress_server client <command>` in the workload container. The command connects to the
  server, does one unit of work, and exits.

Thus Antithesis decides how many commands run at the same time, in which order they run, and when the test ends.

The server keeps the database connection of a command that ends, up to 8 connections. In 3 of 4 runs, a command of
the workload continues with one of these connections, and its random numbers select which one. In the other runs, it
gets a new connection. Thus a command also starts with the state that an earlier command left in a connection: the
page cache, and the state after a statement or a checkpoint that failed. A close of the database closes the kept
connections too.

| Files | What the command does |
| --- | --- |
| `first_*.sh` | Creates the database. Antithesis runs exactly one `first_` command in a timeline, so each file is one variant of the test: the first journal mode, an IO backend, or the FTS workload. |
| `parallel_driver_*.sh` | Runs a random number of statements or transactions. Each command has a different bias: single statements, mixed transactions, transactions that only read, writes to a small set of rows, large values, nested savepoints, checkpoints, and the integrity check of Turso. Some reads compare an index with its table. |
| `parallel_driver_crash_server.sh` | In one run of 20, asks the server process to stop without a close of the database. The server stops only if it started at least 2 minutes ago. A loop in the container starts the server again. Then the command runs the integrity check of Turso. |
| `parallel_driver_liveness_check.sh` | Asks the server for the statements that run for a long time. If there are none, the command ends. If not, it stops the faults for 60 seconds, and the server waits for the end of these statements. |
| `parallel_driver_fault.sh` | Arms the fault library of the server for 1 to 8 calls: a short write, a full disk or an IO error. See [The Fault Library](#the-fault-library). |
| `serial_driver_reopen.sh` | Closes the database, removes it from the registry of Turso, and opens the file again. The open recovers the database. |
| `serial_driver_sqlite_integrity_check.sh` | Closes the database, copies its files to the temporary directory of the server, and runs the integrity check of SQLite on the copy. SQLite cannot read the MVCC mode. Thus Turso first changes a copy in MVCC mode to WAL mode. The database of the test keeps its files and its journal mode. |
| `serial_driver_switch_journal_mode.sh` | Changes the journal mode of the database of the test with `PRAGMA journal_mode`: from WAL to MVCC, or from MVCC to WAL. The faults are active during the change, as they can be when an application changes the mode. |
| `eventually_check_after_faults.sh` | Runs after the faults stop. Waits until the server ended the sessions of the other commands. Makes sure that a write commits, and runs the integrity check of Turso. Then it compares each index of the workload with its table. Then it changes a database in MVCC mode to WAL mode, and runs the integrity check of SQLite. |

To add a variant, add a `first_` file. To add a test command, do these steps:

1. Add a variant to `Command` in `testing/stress-server/commands.rs`.
2. Add a script that runs the command.
3. Add the command to `PARALLEL_COMMANDS` or `SERIAL_COMMANDS` in `testing/stress-server/local.rs`. The local mode runs only
   the commands of these two lists. A command that the local mode must not run goes in `NOT_SCHEDULED`, in the tests
   of the same file. A test fails if a command is not in exactly one of the three lists. A different test fails if
   the tool refuses the command line of a script.

A fault can stop the server while a command runs. A command that loses its connection exits with status 0, because
that is not a bug. Only the setup, the ping, and the check after the faults must complete. A command exits with
status 1 if the server finds that one of its checks failed.

A command and the server do not wait for each other without a limit:

- A command waits at most 5 minutes for the answer to one request. Then it stops as if it lost its connection.
- The server ends a session that sends no request for 10 seconds, and rolls back its transaction. Thus a command
  that is gone, and whose connection did not close, does not keep a lock.

A loop in the `stress-server` container starts the server again when it stops. The new process continues with the
database of the process before it. If the database was in memory, the new process makes the schema again in an empty
database. The check after the faults fails if the server has no database, because such a timeline tests nothing.

The loop gives the exit status of the server to the next server process. The status shows why the server stopped:

| Status | Cause |
| --- | --- |
| 0 | An assertion of Turso failed in the Antithesis build. The process reported the assertion. |
| 1 | `parallel_driver_crash_server.sh` asked for the stop, or the server did not start. |
| 101 | The server panicked. The process reported the property `the stress server panicked`. |
| 128 + N | Signal N stopped the server. |

A process that a signal stops reports nothing. Thus the next server process reports the property
`a signal stopped the stress server process`. Examples are SIGSEGV, and SIGABRT after a stack overflow. The signals
SIGHUP, SIGINT, SIGQUIT, SIGKILL and SIGTERM are not a failure, because they come from outside of the server.
SIGKILL is also the signal of the system when the container has no more memory. A database in memory grows for the
full timeline, so such a stop is not always a bug of Turso. As a result, no property shows a server that uses too
much memory.

### Assertions

The server reports the properties of the test to Antithesis, and a test command does not. When a process reports its
first assertion, the Antithesis SDK writes the catalog of all the assertions of the binary, which is about 400 KB.
Each test command is a new process. Thus a command that reports an assertion on each run fails the Antithesis property
"Logging output was limited". The limit of this property is 200 MB of output for each core-hour of the simulation.

A server process that opens the database writes the catalog too, and the first result of each assertion that it gets
to. Together, that is about 0.5 MB for each server process. The template limits this output in these ways:

- `parallel_driver_crash_server.sh` stops only a server process that started at least 2 minutes ago. The random numbers
  of the fuzzer select the runs that ask for a stop, so the probability of the script is not a limit.
- The first server process writes the catalog at its start. Antithesis takes its first snapshot after the server
  starts, and each timeline continues from that snapshot. Thus this catalog is in the output one time, and not one
  time for each timeline.
- A later server process reports nothing before it opens the database. Thus a server that starts again and gets no
  request writes nothing.
- The loop in the `stress-server` container doubles its pause, up to 25.6 seconds, after each run of the server of
  less than 30 seconds. It halves the pause, down to 0.2 seconds, after a longer run. Thus the server starts less
  than 250 times in one hour.

The name of a property in the report starts with the path of the source file in brackets, because the assertion
macros of Turso add it.

The steps to add a test command, a check or a property are in
[`.claude/skills/stress-server/SKILL.md`](../../.claude/skills/stress-server/SKILL.md).

The server reports a failed check only for a statement that completes without an error. An error at the end of a
statement makes its rows not valid. For example, a read with no open transaction can depend on a commit that fails,
and the read then fails at its end. Some checks examine only the first row of their statement. If that row passes,
the server stops the statement there, so that the test also has statements that stop before their end.

The server also fails a property when a statement gives an error that only a broken engine gives. These errors are
damage (`Corrupt`, `NotAdb`), an internal error, and `no such table` for a table that the setup made. The
workload drops no table, so this error shows that the engine lost a table. The test commands ignore each other error that is not a fault.

A test command can use `turso_assert_unreachable!` and `turso_soft_unreachable!` on a path that shows a failure.
`scripts/lint/run.sh` refuses the other assertion macros in the code of the commands. The rule examines the files
that only a client process runs. It does not see an assertion in the arguments of a different macro.

### Indexes That Disagree with Their Table

Some reads of the workload compare an index with its table. One statement does the comparison, and a statement reads
one snapshot of the database. Thus the index and the table must agree, also while other transactions write.

In a database with random tables, one read in four examines a column in which no value can occur two times. Such a
column has the `UNIQUE` constraint, or it is the only column of the primary key. The statement gives four numbers:

1. The rows that a scan of the table gives.
2. The rows that a scan in the order of the column gives. If the column has an index, Turso reads the index for this
   scan. A primary key of the type `INTEGER` has no index, because it is the key of the table.
3. The values of the column that are not `NULL`.
4. The different values of the column.

The first two numbers must be equal, and the last two numbers must be equal. If not, the server reports the property
`the index of a unique column disagrees with its table`.

In a database of the FTS workload, the statement counts the rows that only the FTS index has, and the rows that only
a scan of the table has, for one word. If a count is not zero, the server reports the property
`FTS search disagrees with table scan or index is missing`.

`eventually_check_after_faults.sh` runs the comparison for each unique column of each table, or for each table and
each word of the FTS workload.

### Statements That Do Not End

No person has to search a run for a transaction that hangs. Two commands find a statement that does not end, and the
server reports it as a property that failed.

`parallel_driver_liveness_check.sh` runs in the middle of a timeline. It asks the server for the statements that run
for longer than the busy timeout of the workload and 30 seconds more. A statement waits for a lock for at most the
busy timeout, so without a fault no statement runs for that time. If no statement runs for that time, the command
ends immediately, and the faults continue. A fault can make a statement slow. Thus, if a statement runs for that
time, the command stops the faults for 60 seconds with
[`ANTITHESIS_STOP_FAULTS`](https://antithesis.com/docs/product/writing_tests/pausing_faults/). Then the server waits
30 seconds for the end of that statement. If the statement stays, the server reports the property `a statement does
not end while the faults are stopped`. A request that closes the database shows as a statement too, and so does the
open of the database. The timeline continues after this command.

A statement that hangs and does not yield holds one worker thread of the server. The server has at least 16 worker
threads, so it answers this command while fewer than 16 statements hang. One worker thread without a task reads the
sockets, and a statement that hangs can take that thread. Thus a thread of its own wakes the runtime of the server
each second, and a different worker thread then reads the sockets.

`eventually_check_after_faults.sh` runs after Antithesis stops the faults and the other commands, and it ends its
timeline. The server ends the sessions of the stopped commands, and a session ends after the statement that it runs.
The command first waits until only its own session is left. If a different session stays for 60 seconds, the server
reports the property `a session of a stopped command does not end after the faults stopped`. The option
`--sessions-end-limit` of `check-after-faults` changes the 60 seconds. Then the command makes sure that a write
commits. Antithesis decides in which timelines it runs this command.

The details of the two properties have the statements that run. The server also writes
[a report](#the-report-of-a-failure) to its output.

Each transaction also writes a `stress_transaction_started` message when it starts and a
`stress_transaction_finished` message when it ends. The two messages are SDK events with the same `id`. They show the
transactions before a failure in the [Logs Explorer](https://antithesis.com/docs/reference/logs_explorer_search/) of
a run. A command that Antithesis stops writes no finished message, and the server rolls back its transaction.

### The Report of a Failure

The SQL log of the server is a file in the `stress-server` container, so it is not in the output of a run. Thus the
server writes a report to its output when a check fails, or when a statement gives an error that shows an engine bug.
Each line of the report starts with `stress report:`. For example:

```
stress report: report 1 of at most 2 of this server process
stress report: failure in session 9:integrity-check-0f3a9c61d2e4b7a8 conn:4: the integrity check failed: [[Text("Page 7: never used")]]
stress report: the statements of the open transactions, and the last lines of the SQL log:
stress report: #212 BEGIN CONCURRENT; -- [session:7:hot-rows-5b8e2f90c1a7d364 conn:2] OK
stress report: #215 INSERT INTO t (x) VALUES (1); -- [session:7:hot-rows-5b8e2f90c1a7d364 conn:2] OK
stress report: #371 PRAGMA integrity_check; -- [session:9:integrity-check-0f3a9c61d2e4b7a8 conn:4] OK [[Text("Page 7: never used")]]
stress report: the statements that run at this time:
stress report: COMMIT; -- [session:7:hot-rows-5b8e2f90c1a7d364 conn:2] started after #370
stress report: end of the report
```

The report has these parts:

- The session that has the failure, and the cause.
- The statements of each open transaction. For a transaction of more than 24 statements, the report has the first
  statement and the last 23 statements.
- The last 100 lines of the SQL log.
- The statements that run. Each one has the number of the last line that the log had when the statement started.

The lines of the report have the format of the SQL log. The number at the start of a line is the position of the
line in the lines of this server process, so the numbers show where the report has no lines. The report has at most
200 characters of a statement, and at most 200 characters of its result.

One server process writes at most 2 reports, because Antithesis limits the output of a run. The limits are constants
in `testing/stress-server/sql_logging.rs`. The server also writes each failure to the SQL log, in a line that starts with
`-- the server found a failure`.

### Running the Stress Test Locally

`thesis` cannot run this template, because the commands need a server process. Use the local mode of `turso_stress_server`.
It runs the test commands in one process, with a scheduler that does the job of Test Composer. It does not run
`crash-server`, because a stop of the process stops the full run:

```sh
cargo run -p turso_stress_server -- --tx-mode concurrent --nr-threads 4 --nr-commands 500
```

`--tx-mode` gives the first journal mode of the database. The scheduler also runs `switch-journal-mode`, so a long
run uses the two modes. A run with `--db-ref` keeps the journal mode of `--tx-mode`, because the engine cannot use
each table of a reference database in MVCC mode.

You can also run the server and the commands as processes, one terminal for the server and one for the commands:

```sh
cargo run -p turso_stress_server -- server --db-file /tmp/turso-stress/stress.db
```

```sh
cargo run -p turso_stress_server -- client setup --tx-mode concurrent
cargo run -p turso_stress_server -- client interactive-transaction
cargo run -p turso_stress_server -- client check-after-faults
```

`cargo run -p turso_stress_server -- client --help` lists the commands.

The local mode runs the `fault` command only with `--faults`, and the process must load
[the fault library](#the-fault-library):

```sh
make -C testing/stress-server/fault-library
LD_PRELOAD=./testing/stress-server/fault-library/stress-faults.so cargo run -p turso_stress_server -- --faults --nr-commands 500
```

## Faults

The database of the server is on a volume of its own with the disk faults of Antithesis. See
[Disk Faults](../antithesis/README.md#disk-faults). The template handles these faults in this way:

- A statement that fails with an I/O error is not a failure of the test. A check that gets an I/O error stops with no
  result.
- A change of the journal mode that fails with an I/O error is not a failure of the test. The server keeps the new
  mode, and the next statement opens the database and tries the change again. Thus no statement runs while the file
  has a different mode than the commands.
- After a crash fault, the `stress-server` container starts again, and the server recovers the database.
- `eventually_check_after_faults.sh` runs after the faults stop. An I/O error in this command is a failure.
- The `stress-server` container does not set `TMPDIR`, so the temporary directory of the server is not on the
  volume. The server copies the files of the database there for each integrity check of SQLite. Thus no disk fault
  changes what SQLite reads, and SQLite does not write to the files of the test.
- The server sets `PRAGMA data_sync_retry = 1`, as the older stress tool does. With this
  setting, a failed fsync does not stop Turso. With the fsyncgate fault, the next fsync succeeds while the data is not
  on the disk. Thus a run can report damage that is not a Turso bug.

### The Fault Library

The disk faults of Antithesis possibly have no short write and no full disk. Thus the server process loads
[`fault-library/stress-faults.c`](fault-library/stress-faults.c) with `LD_PRELOAD`. The library replaces
`pwrite`, `pwritev`, `fsync` and `ftruncate` of the C library, and it can make these faults:

- A short write: the call succeeds and writes only a part of its bytes.
- A full disk: the call fails with `ENOSPC`.
- An IO error: the call fails with `EIO`.

The library fails no call until a test command arms it:

- `parallel_driver_fault.sh` selects a kind of fault and a number from 1 to 8, with the random numbers of the fuzzer.
  The library fails that number of calls, and then it fails no call again. Thus a fault command that Antithesis stops
  leaves no fault on.
- A command that examines the database stops the faults first: `integrity-check`, `sqlite-integrity-check`,
  `check-after-faults`, and `liveness-check` when it stops the faults of Antithesis. The server removes the faults
  that wait, and it arms no fault while the session of that command is open. The end is automatic, so a command that
  Antithesis stops leaves no faults off.
- The server stops the faults by itself for a session that runs an integrity check. A new command with a different
  check calls `Session::stop_faults` as its first step.

The library sees only the calls to the C library. The `io_uring` backend and the memory backends make no such call,
so the server arms no fault in the timelines of those backends.

Two properties show that the faults work: `a test command arms the fault library` and `the fault library fails a call
of the stress server`. A `fault` command fails if the server process did not load the library.

## The Files of a Run on Antithesis

[How to Dump Artifacts from a Test Run](../antithesis/README.md#how-to-dump-artifacts-from-a-test-run) gives the steps
to get a file from a run. If a check failed, read the report of the server in the output of the run first. See
[The Report of a Failure](#the-report-of-a-failure).

The files of this template are in the `stress-server` container, in `/var/lib/turso-stress/`:

| File | Contents |
| --- | --- |
| `stress.db.sql` | The SQL log. |
| `stress.db` | The database. |
| `stress.db-wal` | The WAL. Do not forget to get it. |
| `stress.db-log` | The logical log of MVCC, if the database was in MVCC mode. |
| `stress.db.jsonl` | The tracing events of the server. |
| `stress.db.setup.json` | The mode and the schema of the database, and the statements that made the schema. |

For example, these commands print a download link to the SQL log:

```
print(environment.extract_file({moment, path: "/var/lib/turso-stress/stress.db.sql", container: "stress-server"}))
```

Each line of the SQL log has one statement, then a comment with the session that ran it and its result:

```
INSERT INTO t (x) VALUES (1); -- [session:12:hot-rows-0f3a9c61d2e4b7a8 conn:5] OK
```

A session is one run of a test command. `conn:5` is the database connection that ran the statement. Two sessions
that have the same number used the same connection, one after the other. The numbers of the sessions and of the
connections start at 0 in each server process. The line `-- the server process starts` shows where the lines of a
new process start. The session `copy` has the statements that Turso runs on the copy of the database for SQLite.

`serial_driver_switch_journal_mode.sh` changes the journal mode of the database during the timeline, so the file
can be in WAL mode or in MVCC mode. `sqlite3` cannot read a file in MVCC mode. To read it with `sqlite3`, change a
copy to WAL mode with `tursodb` and `PRAGMA journal_mode = wal`. Sometimes the SQL log is sufficient to reproduce a
problem: redirect the file to `cargo run`, with the same VFS as the test. One connection then runs the statements of all the sessions. To get the statements of one session or of one
connection only, filter the lines with `grep`.
