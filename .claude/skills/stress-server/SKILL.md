---
name: stress-server
description: How turso_stress_server works (a server that has the database, and short test commands that Antithesis Test Composer schedules), how to run it, and how to add a test command, a check or a property. Use when you change testing/stress-server or testing/antithesis/stress-server, or when you examine a failure of this stress test. The older tool turso_stress (testing/stress) is a different program.
---

# stress-server

`turso_stress_server` (`testing/stress-server/`) is a stress test of Turso. It looks for crashes, damage and
statements that do not end. It does not examine the data of the rows.

The older stress test `turso_stress` (`testing/stress/`) is a different program: one process that does all the work.
The two tools run in the same Antithesis experiment until the team removes the older one. Do not change the older
tool for a change of this one.

`testing/stress-server/README.md` describes the Antithesis side: the scripts, the properties, the faults and the
report of a failure. Read it before you change a script or a property.

## The Parts

- **Server** (`turso_stress_server server`): the only process that opens the database. Each client gets a session with one
  database connection. The server runs the SQL, examines the checks and reports the properties.
- **Test command** (`turso_stress_server client <command>`): one short unit of work. It connects, sends requests and exits.
  The server rolls back the transaction of a command that stops.
- **Driver**: what starts the commands. On Antithesis it is Test Composer, with one script for each command in
  `testing/antithesis/stress-server/`. In the local mode (no subcommand) it is the scheduler of `local.rs`, in one process
  with the server. CI and Shuttle use the local mode.

| File | Contents |
| --- | --- |
| `protocol.rs` | `Request`, `Response`, `Check`, `ErrorKind`, `Workload` |
| `server.rs` | The sessions, the statements, the failure report, the requests that close the database |
| `checks.rs` | What the server examines in the rows of a check, and the properties |
| `session.rs` | The client side of a session, and `Stop` (why a command stops) |
| `commands.rs` | The `Command` enum, `run` (the dispatch) and each command |
| `sql.rs`, `schema.rs`, `fts.rs`, `checkpoint.rs` | The statements and the schema of the workload |
| `rng.rs` | `CommandRng`: the random numbers of a command |
| `local.rs` | The scheduler of the local mode, and the tests that compare the commands with the scripts |
| `tcp.rs` | The server process, the client process and the time limits |
| `faults.rs` | The functions of the fault library `testing/stress-server/fault-library` in the server process |
| `sql_logging.rs` | The SQL log (`<db file>.sql`) and the failure report |
| `tests/client_server.rs` | Tests that start the binary as a server and as commands |

## Running

```bash
cargo run -p turso_stress_server -- --nr-threads 4 --nr-commands 500 --seed 1          # local mode, WAL first
cargo run -p turso_stress_server -- --tx-mode concurrent --nr-commands 500              # local mode, MVCC first
cargo run -p turso_stress_server -- --fts --nr-commands 500                             # FTS workload
cargo run -p turso_stress_server -- server --db-file /tmp/turso-stress/stress.db        # the server, in one terminal
cargo run -p turso_stress_server -- client setup && cargo run -p turso_stress_server -- client query   # commands, in a second one
cargo test -p turso_stress_server
```

- `--nr-commands` is the number of test commands, and one command runs about 20 statements.
- The local mode prints the path of the SQL log. Each line has the session, the command and the connection, for
  example `[session:12:hot-rows-0f3a9c61d2e4b7a8 conn:5]`. Read this log first when a run fails.
- The exit status is 1 if a check failed. The server also writes lines that start with `stress report:`.
- Faults: `make -C testing/stress-server/fault-library`, then
  `LD_PRELOAD=./testing/stress-server/fault-library/stress-faults.so cargo run -p turso_stress_server -- --faults --nr-commands 500`.
  The `fault` command makes the library fail 1 to 8 calls of the server (a short write, `ENOSPC` or `EIO`). Linux and
  the default IO backend only. On Antithesis, the server process always loads the library.
- Shuttle: `RUSTFLAGS="--cfg shuttle" CARGO_TARGET_DIR=target/shuttle cargo run -p turso_stress_server -- --nr-threads 3 --nr-commands 120`.
  A run with a page size of 512 is slow in a build without optimization.
- Antithesis build check: `RUSTFLAGS="--cfg=tokio_unstable --cfg=antithesis" CARGO_TARGET_DIR=target/antithesis-check cargo clippy -p turso_stress_server --all-targets -- --deny=warnings`.

## Rules

- **Only the server reports a property that can pass.** Each test command is a new process, and the first
  assertion of a process writes a large catalog to the output, which Antithesis limits. A command can use
  `turso_assert_unreachable!` for a failure. The lint rule `stress-client-reports-only-failures` refuses the rest.
- **An assertion message is a literal, at one place.** The macros put the path of the file in front of it, so a
  move to a different file gives the property a new name on Antithesis.
- **Pair a failure with a pass.** `turso_soft_unreachable!` passes if no run gets to it. Put a
  `turso_assert_reachable!` on the path where the check passes, so that a check that never runs shows.
- **Take each random number from `CommandRng`.** On Antithesis it reads the SDK, so the fuzzer controls each
  choice. Do not use `rand` in a command, and do not give a seed to a different generator.
- **A fault is not a bug.** `ErrorKind::Busy` and `ErrorKind::Storage` stop a command with no failure
  (`Stop::is_failure`). Only the check after the faults treats them as failures. If the engine gets a new I/O
  error, give it its kind in `sql_error` of `server.rs`.
- **A command that examines the database stops the faults first.** The server does this by itself for a session
  that runs an integrity check. For a different check, call `Session::stop_faults` as the first step. The server
  then arms no fault of the fault library until the session of the command ends.
- **Do not wait on real time for a decision.** A fault can stop a process for a long time. The waits of the server
  count their looks (`wait_until`).
- **Do not change the engine for the stress test.** If the test finds an engine bug, open an issue.

## Add a Test Command

1. Add a variant to `Command` in `commands.rs`, its name in `Command::name`, and its arm in `run`.
2. Write the command as a function that takes a `Session`. Start a workload command with `start`, which selects a
   connection and its settings.
3. Add it to `PARALLEL_COMMANDS` or `SERIAL_COMMANDS` in `local.rs`, with a weight. A command that closes the
   database is serial. If the local mode cannot run it, add it to `NOT_SCHEDULED` in the tests of `local.rs`.
4. Add an executable script `testing/antithesis/stress-server/<prefix>_<name>.sh`. The prefix says when Antithesis runs
   it: `first_`, `parallel_driver_`, `serial_driver_` or `eventually_`.
5. Add the command to the table of `testing/stress-server/README.md` and to the loops of `tests/client_server.rs`.

The tests of `local.rs` fail if a command has no script, if a script names no command, or if the tool refuses the
command line of a script.

## Add a Check or a Property

1. Add a variant to `Check` in `protocol.rs`, and the query that makes its row (see `unique_check` in `sql.rs`).
2. Examine the rows in `checks.rs` (`examine`). Report the failure and the pass there.
3. Send the query with `Session::check`. The server reads the first row. If the row fails the check, the server
   reads the statement to its end, and it reports a failure only if the statement completes with no error.
4. Add the property to the list in `testing/stress-server/README.md`.

A property for a state that the test must get to (for example a restart) is a `turso_assert_sometimes!` or a
`turso_assert_reachable!` in `server.rs`.

## Add a Request

Add the variant to `Request` in `protocol.rs`, a method to `Session` in `session.rs`, and an arm to `Server::handle`
in `server.rs`. The local mode and the TCP mode use the same `Request` values. A request that closes the database
takes the write side of `gate`, and `handle` shows it as a statement that runs.

## What a Check Can Miss

- A committed row that is lost, if the structure of the database stays correct.
- An error that is not `Corrupt`, `NotAdb`, `Internal error:` or `no such table:` (`is_engine_bug`). The commands
  ignore it.
- A statement that hangs in a timeline that runs no `liveness-check` and no `eventually_` command after it.

## Before You Push

```bash
cargo test -p turso_stress_server
cargo clippy -p turso_stress_server --all-features --all-targets -- --deny=warnings
scripts/lint/run.sh
```

Also run the Antithesis build check and one Shuttle command if you changed `local.rs`, `server.rs` or a macro call.
A property and the stop of the faults exist only on Antithesis: start an experiment with the workflow
`antithesis.yml` to see them.
