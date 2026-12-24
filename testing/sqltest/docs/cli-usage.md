# CLI Usage

This document describes the command-line interface for the test runner.

## Installation

```bash
# Build from source
cargo build --release -p sqltest-sqlite -p sqltest-pg

# The binaries will be at:
./target/release/sqltest      # SQLite frontend
./target/release/sqltest-pg   # PostgreSQL frontend
```

A runner binary links one SQL dialect. The two binaries take the same commands
and options, and both accept the `cli`, `js`, `tursopg` and `postgres` backends.
Each one adds the backend that runs its dialect in the runner process, and that
backend is its default. `sqltest` also has the `sqlite` backend, which runs the
bundled SQLite library in the runner process:

| Binary | Own backend (default) |
|--------|-----------------------|
| `sqltest` | `rust` |
| `sqltest-pg` | `tursopg-embedded` |

Only `sqltest` has the `generate-db` command.

## Commands

### `run` - Execute Tests

Run SQL tests from files or directories.

```bash
sqltest run <PATHS>... [OPTIONS]
```

#### Arguments

- `<PATHS>...` - One or more test files (`.sqltest`) or directories to scan

#### Options

| Option | Short | Default | Description |
|--------|-------|---------|-------------|
| `--backend <NAME>` | | `rust` for `sqltest`, `tursopg-embedded` for `sqltest-pg` | Where the tests run: `rust` and `sqlite` (only `sqltest`), `tursopg-embedded` (only `sqltest-pg`), `cli`, `js`, `tursopg`, or `postgres` (see [Backends](#backends)) |
| `--binary <PATH>` | | `tursodb` | Path to the tursodb CLI binary |
| `--fail-fast` | | | Stop at the first failed test or error |
| `--filter <PATTERN>` | `-f` | | Filter tests by name (glob pattern) |
| `--isolate` | | | Run each test file in its own process (see [Isolated runs](#isolated-runs)) |
| `--jobs <N>` | `-j` | CPU count | Maximum concurrent test jobs. With `--isolate`, the maximum number of concurrent processes; each process runs one test at a time |
| `--output <FORMAT>` | `-o` | `pretty` | Output format: `pretty` or `json` |
| `--timeout <SECS>` | | `90` | Timeout in seconds: per query with the `cli`, `js`, `tursopg` and `postgres` backends, and per test file with `--isolate`. Without `--isolate`, the `rust` backend does not use it, except for a file with a crash or hang block, where the default is `30` (see [Isolated runs](#isolated-runs)) |
| `--postgres-dsn <URL>` | | | With `--backend postgres`: the URL of the PostgreSQL server, for example `postgres://sqltest@127.0.0.1:5432/postgres` |

#### Backends

| Backend | Runs the tests on |
|---------|-------------------|
| `rust` | The Turso Rust bindings, in the runner process |
| `cli` | A `tursodb` (or `sqlite3`) process that `--binary` names |
| `js` | The Turso JavaScript bindings, in a Node.js process |
| `sqlite` | The bundled SQLite library, in the runner process. It prints values like the `rust` backend, so it checks that a file's expectations are SQLite's answers. Only `sqltest` has it. |
| `tursopg` | A `tursopg` server that `--binary` names. The runner starts one server for each test database. |
| `tursopg-embedded` | The PostgreSQL frontend, in the runner process. Only `sqltest-pg` has it. |
| `postgres` | The real PostgreSQL server at `--postgres-dsn` |

#### Isolated runs

The `rust` and `tursopg-embedded` backends run the tests in the runner process.
The runner catches a panic, but a stack overflow, an abort or a segfault stops
the run, and a hang blocks it. With `--isolate`, each test file runs in a child
process: the same binary with the same options, for that one file. A child runs
one test at a time (`--jobs` sets the number of children), so the runner knows
which test ran when the child stopped. The runner kills a child after
`--timeout` seconds. On Unix, when a child stops abnormally, or when
`--fail-fast` stops the run, the runner also kills the processes that the child
started, for example tursodb. When a child stops before it completes the file, the test
that ran fails. The reason tells what occurred, for example `timeout after 90s`
or `process killed by signal 11`, and shows the last lines of the stderr of the
child. An `@issue` test without an `expect @<backend>` block reproduces its
issue instead (see Issue Tests in [dsl-spec.md](dsl-spec.md)). Each test of the
file that did not start fails with `did not run: the process ended during test
<name>: <cause>`. Each child makes the default databases and fixtures that its
file needs.

Without `--isolate`, a file that has an `expect @<backend> crash` or
`expect @<backend> hang` block for the selected backend also runs in a child
process (see Issue Tests in [dsl-spec.md](dsl-spec.md)). The other files run in
the runner process. These children start after the other files complete. When
the run has no `--timeout`, the runner kills such a child after 30 seconds.
For these blocks, a timeout of the child is a hang. Each other abnormal stop of
the child is a crash: a signal, an exit before the file is complete, or a
panic.

#### Examples

```bash
# Run all tests in a directory
sqltest run sqlite/conformance/sqlite-sqltests/

# Run a specific test file
sqltest run sqlite/conformance/sqlite-sqltests/select.sqltest

# Run multiple paths
sqltest run sqlite/conformance/sqlite-sqltests/select.sqltest sqlite/conformance/sqlite-sqltests/insert/

# Custom binary path
sqltest run sqlite/conformance/sqlite-sqltests/ --binary ./target/release/tursodb

# Filter by test name
sqltest run sqlite/conformance/sqlite-sqltests/ -f "select-*"
sqltest run sqlite/conformance/sqlite-sqltests/ -f "*-join-*"

# Limit concurrent jobs
sqltest run sqlite/conformance/sqlite-sqltests/ -j 4

# JSON output for CI
sqltest run sqlite/conformance/sqlite-sqltests/ -o json

# Run each file in its own process, and kill a file after 60 seconds
sqltest run sqlite/conformance/sqlite-sqltests/ --isolate --timeout 60

# Run the PostgreSQL corpus against a real PostgreSQL server
sqltest run postgres/conformance/pg-sqltests/ --backend postgres \
    --postgres-dsn postgres://sqltest@127.0.0.1:5432/postgres
```

### `check` - Validate Syntax

Validate test file syntax without executing tests.

```bash
sqltest check <PATHS>...
```

#### Examples

```bash
# Check a single file
sqltest check sqlite/conformance/sqlite-sqltests/select.sqltest

# Check all files in a directory
sqltest check sqlite/conformance/sqlite-sqltests/
```

## Output Formats

### Pretty (Default)

Human-readable colored output with progress indication:

```
Running tests...

sqlite/conformance/sqlite-sqltests/select.sqltest
  [PASS] select-const-1                     (2ms)
  [PASS] select-users                       (5ms)
  [FAIL] select-join                        (3ms)
         expected: 1|Alice
         actual:   1|Bob
  [SKIP] select-buggy                       (known issue #123)

sqlite/conformance/sqlite-sqltests/insert.sqltest
  [PASS] insert-basic                       (4ms)
  [ERROR] insert-readonly                   (1ms)
          setup 'users' failed: table users already exists

Summary:
  4 passed, 1 failed, 1 skipped, 1 error
  Total time: 127ms
```

### JSON

Machine-readable output for CI integration:

```json
{
  "files": [
    {
      "path": "sqlite/conformance/sqlite-sqltests/select.sqltest",
      "results": [
        {
          "name": "select-const-1",
          "outcome": "passed",
          "duration_ms": 2
        },
        {
          "name": "select-join",
          "outcome": "failed",
          "reason": "expected: 1|Alice\nactual: 1|Bob",
          "duration_ms": 3
        }
      ],
      "duration_ms": 15
    }
  ],
  "summary": {
    "total": 6,
    "passed": 4,
    "failed": 1,
    "skipped": 1,
    "errors": 0,
    "duration_ms": 127
  }
}
```

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | All tests passed (or skipped) |
| 1 | One or more tests failed or errored |
| 2 | Invalid arguments or configuration error |

## Filter Patterns

The `--filter` option supports simple glob patterns:

| Pattern | Matches |
|---------|---------|
| `select-*` | Tests starting with "select-" |
| `*-test` | Tests ending with "-test" |
| `*join*` | Tests containing "join" |
| `select-const-1` | Exact match |

## Environment Variables

| Variable | Description |
|----------|-------------|
| `TURSO_TEST_BINARY` | Default path to tursodb binary (overridden by `--binary`) |
| `NO_COLOR` | Disable colored output |

## CI Integration

### GitHub Actions

```yaml
- name: Run SQL tests
  run: |
    sqltest run sqlite/conformance/sqlite-sqltests/ \
      --binary ./target/release/tursodb \
      --output json \
      > test-results.json

- name: Upload results
  uses: actions/upload-artifact@v3
  with:
    name: test-results
    path: test-results.json
```

### Exit on First Failure

By default, all tests run to completion. Use `--fail-fast` to stop at the first failed test or
error. Tests that are still running are cancelled, and tests that have not started are not run. The
summary only counts the tests that finished.

```bash
sqltest run sqlite/conformance/sqlite-sqltests/ --fail-fast
```

## Performance Tips

1. **Increase parallelism**: Use `-j` to match your CPU count for maximum throughput
2. **Use filters during development**: Run only relevant tests with `-f`
3. **Prefer :memory: databases**: In-memory databases are faster than temp files
4. **Batch queries in setups**: Combine multiple setup statements into one block

---

## Implementation Details

### CLI Argument Parsing (`src/main.rs`)

Uses `clap` with derive macros for argument parsing:

```rust
#[derive(Parser)]
#[command(name = "sqltest")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Run { /* ... */ },
    Check { /* ... */ },
}
```

### Main Entry Point

The `main` function is async using `#[tokio::main]`:

```rust
#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Commands::Run { .. } => run_tests(...).await,
        Commands::Check { paths } => check_files(paths),
    }
}
```

### Output Module (`src/output/`)

The output module provides a trait-based abstraction for formatting:

```rust
pub trait OutputFormat {
    fn write_test(&mut self, result: &TestResult);
    fn write_file(&mut self, result: &FileResult);
    fn write_summary(&mut self, summary: &RunSummary);
    fn flush(&mut self);
}

pub enum Format {
    Pretty,
    Json,
}
```

### Pretty Output (`src/output/pretty.rs`)

- Uses `colored` crate for terminal colors
- Groups output by file
- Shows colored status symbols: green PASS, red FAIL, yellow SKIP, red bold ERROR
- Displays failure reasons inline
- Respects `NO_COLOR` environment variable

### JSON Output (`src/output/json.rs`)

- Uses `serde` and `serde_json` for serialization
- Collects all results then outputs at summary time
- Includes structured file/test/summary hierarchy
- Skips `reason` field when null (using `#[serde(skip_serializing_if)]`)

### Integration Flow

```
1. Parse CLI arguments (clap)
2. Create CliBackend with binary path and timeout
3. Create RunnerConfig with jobs and filter
4. Create TestRunner<CliBackend>
5. Call runner.run_paths(&paths)
6. Create output formatter (Pretty or Json)
7. Write file results
8. Write summary
9. Return exit code based on success
```

### Check Command

The check command validates syntax without running tests:

```rust
fn check_files(paths: Vec<PathBuf>) -> ExitCode {
    for path in paths {
        if path.is_dir() {
            // Glob for *.sqltest and check each
        } else {
            // Parse single file
        }
    }
    // Return success if no parse errors
}
```

### Exit Code Handling

```rust
if summary.is_success() {
    ExitCode::SUCCESS  // 0
} else {
    ExitCode::from(1)  // 1 for test failures
}
// 2 is returned for invalid arguments (before running)
```
