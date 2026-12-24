# Antithesis Test Suite

Each directory here is an Antithesis [test template](https://antithesis.com/docs/test_templates/): executables whose
filename prefix (`first_`, `parallel_driver_`, `singleton_driver_`, `anytime_`, `eventually_`, `finally_`, ...) tells
Test Composer when to run them. `Dockerfile.antithesis` copies them to `/opt/antithesis/test/v1/`.

## Running a Template Locally

Use [`thesis`](../../tools/thesis) to run a template on your machine as a single seeded timeline. From the repository
root:

```sh
uv run --group antithesis thesis run testing/antithesis/stress-composer --seed 42 --steps 500 --timeout 2m
```

The `antithesis` dependency group builds `pyturso` from your checkout, so the run tests your local changes (the first
run takes a few minutes to compile). `thesis` seeds the SDK's `get_random()` and `random_choice()`, so the same seed
replays the same commands with the same random choices. It also evaluates SDK assertions: a failing `always()` or a
reached `unreachable()` fails the run, as does a command exiting non-zero. On failure it prints a command to reproduce
the run up to the failing step, e.g.:

```
thesis: reproduce with: thesis run .../testing/antithesis/stress-composer --seed 42 --steps 57
```

Commands run one at a time in a fresh temporary directory, which is kept on failure with each command's output. Other
useful flags: `--duration 10m` or `--forever` instead of `--steps`, `--strict` to also fail on `sometimes()` and
`reachable()` assertions that never fired, and `-v` to stream command output. See the
[`thesis` README](../../tools/thesis/README.md) for details and for what a seed does not make reproducible.

## The `stress` Template

The `stress` template runs `turso_stress` (`testing/stress`) as one server and many clients:

- The stress server is the only process that opens the database. It runs in the `stress-server` container for the
  full timeline. It runs the SQL of its clients, with one database connection for each client connection.
- A test command is one run of `turso_stress client <command>` in the workload container. The command connects to the
  server, does one unit of work, and exits.

Thus Antithesis decides how many commands run at the same time, in which order they run, and when the test ends.

| Files | What the command does |
| --- | --- |
| `first_*.sh` | Creates the database. Antithesis runs exactly one `first_` command in a timeline, so each file is one variant of the test: a journal mode, an IO backend, or the FTS workload. |
| `parallel_driver_*.sh` | Runs a random number of statements or transactions. Each command has a different bias: single statements, mixed transactions, transactions that only read, writes to a small set of rows, large values, nested savepoints, checkpoints, and the integrity check of Turso. |
| `parallel_driver_crash_server.sh` | In one run of 20, stops the server process without a close of the database. A loop in the container starts the server again. Then the command runs the integrity check of Turso. |
| `serial_driver_reopen.sh` | Closes the database and removes it from the registry of Turso. The next statement opens the file again and recovers it. |
| `serial_driver_sqlite_integrity_check.sh` | Closes the database and runs the integrity check of SQLite on the file. SQLite cannot read the MVCC mode, so a database in MVCC mode changes to WAL mode for the check. The next statement changes it back. |
| `eventually_check.sh` | Runs after the faults stop. Makes sure that a write commits, then runs the integrity checks of Turso and SQLite. |

To add a variant, add a `first_` file. To add a test command, do these steps:

1. Add a variant to `Command` in `testing/stress/commands.rs`.
2. Add a script that runs the command.
3. Add the command to `PARALLEL_COMMANDS` or `SERIAL_COMMANDS` in `testing/stress/local.rs`. The local mode runs only
   the commands of these two lists. A test fails if a command is in no list.

A fault can stop the server while a command runs. A command that loses its connection exits with status 0, because
that is not a bug. Only the setup, the ping, and the check after the faults must complete. A command exits with
status 1 if the server finds that one of its checks failed.

A loop in the `stress-server` container starts the server again when it stops. The new process continues with the
database of the process before it. If the database was in memory, the new process makes the schema again in an empty
database. The check after the faults fails if the server has no database, because such a timeline tests nothing.

### Assertions

The server reports the properties of the test to Antithesis, and a test command does not. When a process reports its
first assertion, the Antithesis SDK writes the catalog of all the assertions of the binary, which is about 400 KB.
Each test command is a new process. Thus a command that reports an assertion on each run fails the Antithesis property
"Logging output was limited".

To add a property that a command examines, do these steps:

1. Add a variant to `Check` in `testing/stress/protocol.rs`.
2. Examine the rows of the statement in `testing/stress/checks.rs`.
3. Send the statement with `Session::check` in the command.

A test command can use `turso_assert_unreachable!` on a path that shows a failure. `scripts/lint/run.sh` refuses the
other assertion macros in the code of the commands.

### Transactions That Hang

Each transaction writes a `stress_transaction_started` message when it starts and a `stress_transaction_finished`
message when it ends. The two messages have the same `id`. To find a transaction that hangs, search the events of a
run for an `id` that has a started message and no finished message.

### Running the Stress Test Locally

`thesis` cannot run this template, because the commands need a server process. Use the local mode of `turso_stress`.
It runs the same test commands in one process, with a scheduler that does the job of Test Composer:

```sh
cargo run -p turso_stress -- --tx-mode concurrent --nr-threads 4 --nr-iterations 500
```

You can also run the server and the commands as processes, one terminal for the server and one for the commands:

```sh
cargo run -p turso_stress -- server --db-file /tmp/turso-stress/stress.db
```

```sh
cargo run -p turso_stress -- client setup --tx-mode concurrent
cargo run -p turso_stress -- client interactive-transaction
cargo run -p turso_stress -- client eventually-check
```

`cargo run -p turso_stress -- client --help` lists the commands.

## Disk Faults

In Antithesis, the test databases are on volumes with the `disk_fault` driver (see
[`testing/stress/docker-compose.yaml`](../stress/docker-compose.yaml)). Antithesis puts such a volume on Amnesia, a
FUSE filesystem that injects disk faults. Each container that has databases owns one volume:

| Volume | Container | Directory | Contents |
| --- | --- | --- | --- |
| `stress-data` | `stress-server` | `/var/lib/turso-stress` | The database, the logs and the saved setup of the stress server. |
| `turso-data` | `limbo` | `/data` | The databases of the other templates. |

Three run parameters turn on the faults:

- `custom.disk_fault_crash`: a simulated power loss. Antithesis kills the container during a filesystem operation, and
  the data that the program did not fsync is lost. The container then starts again.
- `custom.disk_fault_eio`: filesystem operations (read, write, fsync, rename and more) return EIO.
- `custom.disk_fault_fsyncgate`: fsync returns EIO and marks the pages that it did not write as clean. A second fsync
  then succeeds, but the data is lost at the next power loss if the program does not write it again.

The `Antithesis experiment` workflow and `scripts/antithesis/launch.sh` always turn on the three faults. They also clear
`custom.include_for_node_termination`, so that the node kill fault does not also kill a container.

The `limbo` container sets `TMPDIR` and its working directory to `/data`. Thus `mktemp --tmpdir` and the templates
that open a database by a relative path create their files on the faulted volume.

The `stress` template handles the faults in this way:

- A statement that fails with an I/O error is not a failure of the test. A check that gets an I/O error stops with no
  result.
- After a crash fault, the `stress-server` container starts again, and the server recovers the database.
- `eventually_check.sh` runs after the faults stop. An I/O error in this command is a failure.
- The server sets `PRAGMA data_sync_retry = 1`, as the stress tool did before the `stress` template. With this
  setting, a failed fsync does not stop Turso. With the fsyncgate fault, the next fsync succeeds while the data is not
  on the disk. Thus a run can report damage that is not a Turso bug.

## How to Dump Artifacts from a Test Run

To dump the stress tool's log and the database from an Antithesis test run, follow these steps. Note that they require
access to the Turso tenant (currently only Turso employees and contractors).

First, start a [multiverse debugging](https://antithesis.com/docs/multiverse_debugging/). In a test run's view, hover
over the last timestamp in the log view, then click it to copy the "moment" details. Then, replace the session id, input
hash and vtime with yours in the request below. The `Authorization` header contains a base64-encoded
`username:password`. The values are in the AWS secret
manager ([link](https://us-east-1.console.aws.amazon.com/secretsmanager/secret?name=antithesis%2Fturso&region=us-east-1)).

```sh
curl -X POST --location "https://turso.antithesis.com/api/v1/launch/debugging" \
    -H "Authorization: Basic XXX" \
    -H "Content-Type: application/json" \
    -d '{
          "params": {
            "antithesis.debugging.session_id": "0c5577383578e9291d87c77424671dd7-44-22",
            "antithesis.debugging.input_hash": "5148272061563518",
            "antithesis.debugging.vtime": "23.747334333136678",
            "antithesis.report.recipients": "you@turso.tech"
          }
        }'
```

After 5 minutes or so, you will receive an email with a link to your session. The left half of the screen is a
JavaScript Jupyter-like notebook that you can use to run commands one at a time. on your test environment.

The files of the `stress` template are in the `stress-server` container, in `/var/lib/turso-stress/`. Paste these
commands to print a download link to the SQL log:

```js
// The list has the names of all the containers. Use the name of the stress server.
print(environment.containers.list({moment}).map(c => c.name))
container = "stress-server"
print(environment.extract_file({moment, path: "/var/lib/turso-stress/stress.db.sql", container}))
```

The other files are in the same directory:

| File | Contents |
| --- | --- |
| `stress.db` | The database. |
| `stress.db-wal` | The WAL. Do not forget to get it. |
| `stress.db-log` | The logical log of MVCC, if the timeline uses MVCC. |
| `stress.db.jsonl` | The tracing events of the server. |
| `stress.db.setup.json` | The mode and the schema of the database, and the statements that made the schema. |

## I have the DB and log, now what?

Each line of the SQL log has one statement, then a comment with the session that ran it and its result:

```
INSERT INTO t (x) VALUES (1); -- [session:12:hot-rows-0f3a9c61d2e4b7a8] OK
```

A session is one run of a test command, and the server gives each session its own database connection. Sometimes it's
enough to feed the SQL to Turso to reproduce the issue: redirect the file to `cargo run`, using the same VFS as the
test. One connection then runs the statements of all the sessions. To get the statements of one session only, filter
the lines with `grep`.

If that doesn't do it, then it's going to take more work. You can try observing the state of the B-trees
using [sqlite-viz](https://github.com/LeMikaelF/sqlite-viz). SQLite (and possibly Turso) can mask corruption. sqlite-viz
can also dump information about certain pages in a human-readable form (see the `dump` command and the `-p` flag for
pages, or `-t` for trees), so that you can either reason better about them, or pass them to an LLM.

You might also try binary-searching for the time that the corruption occurred. The resolution of `rewind()` is
only one millisecond, but that will at least give you an idea:

```js
// play with this
before = moment.rewind(Time.milliseconds(1000))
// for every timestamp you check, download the DB and its WAL
print(environment.extract_file({moment: before, path: "/var/lib/turso-stress/stress.db", container}))
print(environment.extract_file({moment: before, path: "/var/lib/turso-stress/stress.db-wal", container}))
```
