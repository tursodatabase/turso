# synctest

`synctest` runs sync scenarios: several sync clients and one sync server, driven step by
step from a `.synctest` file.

Each test run gets its own `tursodb --sync-server` process and its own client directories.
The runner drives the clients through `sync/sdk-kit`, the SDK layer under the language
bindings, one step at a time on one thread. Tests run in parallel.

## Run

```bash
cargo build --bin tursodb --bin synctest
target/debug/synctest run testing/synctest/tests
target/debug/synctest run testing/synctest/tests --filter pull --keep-failed
target/debug/synctest check testing/synctest/tests
```

Options of `run`:

| Option | Description |
|--------|-------------|
| `--tursodb PATH` | The server binary. Default: `target/debug/tursodb`, or the `TURSODB` environment variable. |
| `--filter TEXT` | Run only the tests whose name contains `TEXT`. |
| `-j N` | Number of tests that run at the same time. |
| `--step-timeout SECONDS` | A step that takes longer fails the test. Default: 120. |
| `--keep-failed` | Keep the databases and `server.log` of a failed test, and print their directory. |
| `--io yield\|platform` | Database IO of the clients. `yield` (default): files in memory, and each read, write and sync completes only at the next IO step, so a task yields at each of them. `platform`: files on disk. |
| `--max-schedules N` | Runs of a test with an `interleave` block. Default: 200. |
| `--seed N`, `--pct-depth N` | Seed and depth of the PCT scheduler of shuttle. Default: 0 and 3. |
| `--replay FILE` | Run only the schedule that a failed test wrote to `FILE`. Use with `--filter`. |
| `--runner rust\|js\|go` | The program that runs the client steps. `rust` (default): `sync/sdk-kit` in process. `js`, `go`: a driver process for each client, which uses that SDK. See [drivers/PROTOCOL.md](drivers/PROTOCOL.md). |
| `--driver CMD` | The command of the driver process, split at spaces. Default: `node testing/synctest/drivers/js/driver.mjs` for `js`, `target/synctest-go-driver` for `go`. |

`RUST_LOG=info` prints each step, each poll of a task and the log of the sync engine.
With a driver, it also prints each request and response.

`synctest check --list-runner-tags PATHS` prints each place that has a runner tag, as
`file:line: [runners] kind`.

### Driver runners

With `--runner js` or `--runner go`, the driver of the SDK runs the client steps. The
runner keeps the `server` steps and the checks. These rules are different:

- A test with `step` is skipped: the runner cannot advance a task in a driver by yields.
  A test with `cancel`, `backup`, `restore`, `init from` or a sync option of `init` is
  skipped too.
- A task is a request that the driver runs in the background until `wait`. The driver
  picks the order of the tasks. Thus a test with `interleave` runs one time, not
  `--max-schedules` times: a second run is not a new schedule. At the end of the block,
  the runner waits for all its tasks, as the `rust` runner does.
- A failure of the driver (exit, bad response, no response in `--step-timeout`) fails the
  test. The message shows the end of the stderr of the driver.

## Format

```
# A comment.
@skip-file "reason"          # optional: do not run the tests in the file

@skip "reason"               # optional: the next test must fail; it fails the run when it passes
test push-then-pull {
    server exec CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT);
    a init
    b init
    a exec INSERT INTO t VALUES (1, 'a');
    a push
    b pull
    expect {
        true
    }
    b exec SELECT * FROM t;
    expect {
        1|a
    }
}
```

A test is a list of steps. A step is `<target> <command> [arguments]`. The steps run in
order. A step starts only after the step before it ended.

### Targets

| Target | Meaning |
|--------|---------|
| `server` | The database on the sync server. Supports only `exec`. All `server` steps use one connection, so a transaction can span steps. |
| `<client>` | The `main` connection of the client `<client>`. |
| `<client>.<connection>` | The connection `<connection>` of the client. The runner opens it at its first `exec`. Use several connections to keep a transaction open while the client pulls or pushes. |

Client and connection names start with a letter and contain letters, digits, `_` and `-`.

### Commands

| Command | Meaning | Result |
|---------|---------|--------|
| `init [ungated] [from <path>] [options]` | Create the client and bootstrap it from the server. With `ungated`, the connections of the client do not check the sync busy gate of the SDK, as in the JavaScript binding, so their statements run while a sync operation runs. `reopen` keeps the options. See [Init options](#init-options). | no rows |
| `exec <sql>;` | Run SQL. The SQL can continue on the next lines and ends at a line that ends with `;`. On a client, several statements are allowed when the step has no `expect` with rows. On the server, give one statement per step. | the rows of the statement |
| `pull` | Pull changes from the server. | `true` if changes were applied, else `false` |
| `push` | Push local changes to the server. | no rows |
| `sync` | Push, then pull. | the result of the pull |
| `checkpoint` | Run a sync checkpoint. | no rows |
| `reopen` | Close the client and all its connections, then open it again from its local files. | no rows |
| `<client>.<connection> close` | Close one connection. An open transaction on it is rolled back. | no rows |
| `backup <name>` | Close the client, copy all its local files (database, WAL and sync metadata) to the backup `<name>`, then open it again. | no rows |
| `restore <name>` | Close the client, replace its local files with the backup `<name>`, then open it again. The backup must come from the same client. | no rows |

`pull`, `push`, `sync`, `checkpoint`, `reopen`, `backup` and `restore` apply to the whole
client, so they take no connection name.

### Init options

Only the `rust` runner supports these options.

| Option | Meaning |
|--------|---------|
| `from <path>` | Before the client opens, copy the file `<path>` and its `-wal` file (if it exists) to the database of the client. The path is relative to the `.synctest` file. The sync engine then opens a database that has no sync metadata. |
| `pull_bytes_threshold=N` | Set the pull bytes threshold of the sync engine. |
| `partial_bootstrap_strategy_prefix=N` | Partial sync: bootstrap the first `N` bytes of the database. |
| `partial_bootstrap_strategy_query="SQL"` | Partial sync: bootstrap the pages that the query reads. |
| `partial_bootstrap_segment_size=N` | Partial sync: the segment size. Needs a strategy. |
| `partial_bootstrap_prefetch` | Partial sync: prefetch pages. Needs a strategy. |

### Expectations

An `expect` block after a step checks the result of that step. A step without an `expect`
block must succeed; its rows are not checked.

```
expect {               # the rows, in order; the columns of a row are joined by `|`
    1|a
}
expect unordered {     # the rows, in any order
    2|b
    1|a
}
expect {               # an empty block expects zero rows
}
expect error {         # the step must fail; the error message must match the regex (case is ignored)
    busy|locked
}
expect error {         # an empty block accepts any error
}
```

Values are shown as in `.sqltest` files: `NULL` is an empty string, a whole REAL keeps
`.0` (`1.0`), and a BLOB is shown as its bytes.

`expect ... or ...` accepts one of several results.

```
expect {
    true
}
or error {
    busy|locked
}
```

A runner tag limits an `expect` or `or` block to some runners: `expect [js] {`,
`or [go] {`, `or error [js,go] {`. A block without a tag applies to all runners. When no
block applies to the runner, the step must succeed. Tags are `rust`, `js` and `go`.

`@skip [go] "reason"` and `@skip-file [js] "reason"` apply only to the runners in the tag.

### Tasks

A task is a client step that runs in steps. A task yields when it waits for IO (HTTP,
files or database pages). An `exec` with several statements also yields between them.

```
a pull &p             # start the step as the task `p`, and run it to its first yield
step p 10             # advance `p` by 10 yields (default 1); a finished task stays finished
a.w exec INSERT ...;  # other steps run to their end while `p` waits
wait p                # run `p` to its end; an `expect` after `wait` checks its result
expect {
    true
}
```

`cancel p` drops the task `p` at its current yield, as an app that drops a future. Only the
`rust` runner supports `cancel`.

`init`, `reopen`, `close`, `backup`, `restore` and `server` steps cannot be tasks. A client cannot open a
connection while one of its sync operations runs, so open connections before.

`interleave { ... }` starts the tasks in the block and runs them to their ends. The test
runs many times (`--max-schedules`), and in each run shuttle's PCT scheduler picks the
order of the polls of the tasks. Check the results with `wait` after the block. A failed
run prints the file of its schedule for `--replay`. A test can have one `interleave` block.

```
interleave {
    a pull &pull
    a.w exec BEGIN;
        INSERT INTO t VALUES (2, 'local');
        COMMIT; &tx
}
```

SQL lines that are indented deeper than the step belong to its `exec`.

### Server in MVCC mode

The server database starts in WAL mode. To test MVCC, make the first step
`server exec PRAGMA journal_mode = 'mvcc';`. Clients then bootstrap into MVCC, and their
pulls get the logical log of the server, not pages. See `tests/mvcc-logical.synctest`.

### Issue reproducers

A test with `@issue N` reproduces the open issue `N`. It passes while the issue reproduces,
and fails when the issue is fixed. Put these tests in `tests/issues/`.

```
@issue 1234
test pull-loses-row {
    a init
    a pull
    a exec SELECT * FROM t;
    expect {          # the correct result
        1|a
    }
    current {         # optional: the result while the issue is open
    }
}
```

The `expect` blocks give the correct results. A `current` block after a step or a `wait`
gives the result of that step while the issue is open: `current { rows }`,
`current unordered { rows }`, `current error { regex }`, `current crash` or
`current hang`. A step can have several `current` blocks, and a block can have a runner
tag: `current [js] {`.

The runner runs the steps until the first step whose result does not match its `expect`:

- If the step has a `current` block that applies to the runner, the result must match one
  of them. Then the issue reproduces. If not, the test fails and shows the result, the
  `expect` blocks and the `current` blocks.
- If the step has no `current` block, any wrong result reproduces the issue.
- A crash (a panic or an exit of the server or driver) or a hang (no end in
  `--step-timeout`) reproduces the issue, except when the step records only the other one
  (`current hang` for a crash, `current crash` for a hang).
- If all steps match, the test fails with `issue #N fixed`. Remove `@issue` and move the
  test to `tests/`.

In an `interleave` test, the issue reproduces if one schedule reproduces it. A test cannot
have both `@issue` and `@skip`, and a `current` block needs `@issue`.

A test that reproduces its issue prints `ISSUE`, and the summary counts it as passed:
`5 passed (2 known issue), 0 failed, 1 skipped`.

## Limits

- All tasks run on one thread, and switch only at their yields. Races that need preemptive
  threads (an app thread that commits between two instructions of a pull) do not happen.
- With `--io yield`, pages in the page cache do not yield. A short critical section of a
  sync operation can thus run in one poll.
- There is no fault injection and no server restart yet.
