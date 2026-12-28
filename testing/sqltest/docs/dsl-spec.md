# SQL Test DSL Specification

This document specifies the `.sqltest` DSL (Domain-Specific Language) for writing SQL tests.

## Overview

The `.sqltest` format is designed to be:
- **Readable**: Human-friendly syntax with clear structure
- **Composable**: Named setups that can be combined per-test
- **Parallel-safe**: All tests are isolated and run in parallel by default
- **Flexible**: Supports multiple databases and comparison modes

## File Structure

A `.sqltest` file consists of:
1. Database declarations (`@database`)
2. Named setup blocks (`setup name { ... }`)
3. Test cases (`test name { ... } expect { ... }`)
4. Snapshot cases (`snapshot name { ... }`) - for capturing EXPLAIN output

```
@database <db-spec>
@database <db-spec>

setup <name> {
    <sql>
}

@setup <name>
@setup <name>
@skip "reason"
test <name> {
    <sql>
}
expect [modifier] {
    <expected-output>
}

# Snapshot tests (for EXPLAIN output)
@setup <name>
snapshot <name> {
    <sql>
}
```

## Database Declarations

Every file must have at least one `@database` declaration.

### Syntax

```
@database :memory:
@database :temp:
@database :default:
@database :default-no-rowidalias:
@database path/to/file.db readonly
```

### Database Types

| Type | Description |
|------|-------------|
| `:memory:` | Fresh in-memory database for each test |
| `:temp:` | Fresh temporary file database for each test |
| `:default:` | Pre-generated database with `INTEGER PRIMARY KEY` (rowid alias) |
| `:default-no-rowidalias:` | Pre-generated database with `INT PRIMARY KEY` (no rowid alias) |
| `path readonly` | Existing database opened in read-only mode |

### Default Databases

The `:default:` and `:default-no-rowidalias:` database types use pre-generated databases containing fake user and product data. These databases must be generated before running tests.

- `:default:` - Uses `INTEGER PRIMARY KEY`, which creates a rowid alias (column is an alias for the internal rowid)
- `:default-no-rowidalias:` - Uses `INT PRIMARY KEY`, which does NOT create a rowid alias (column is a regular integer with a unique constraint)

Both databases contain:
- `users` table: id, first_name, last_name, email, phone_number, address, city, state, zipcode, age
- `products` table: id, name, price

Database file locations:
- `:default:` → `testing/database.db`
- `:default-no-rowidalias:` → `testing/database-no-rowidalias.db`

### Rules

1. **All databases in a file must be the same type:**
   - Writable (`:memory:`, `:temp:`) - can be mixed together
   - Readonly (`path readonly`, `:default:`, `:default-no-rowidalias:`) - cannot mix with writable

2. **Multiple databases**: When multiple databases are declared, all tests run against each database.

### Examples

```sql
# Writable file - both memory and temp allowed
@database :memory:
@database :temp:

# Readonly file - only readonly paths allowed
@database testing/testing.db readonly
@database testing/testing_small.db readonly

# Default databases - pre-generated with fake data
@database :default:

# Default database without rowid alias
@database :default-no-rowidalias:
```

## Setup Blocks

Named setup blocks define SQL that can be composed and applied to tests.

### Syntax

```
setup <name> {
    <sql-statements>
}
```

Block contents also support a small macro preprocessor for generated SQL and
expectations:

```sql
test expr-depth {
    SELECT 1{{repeat:expr_depth_limit-1: OR 1}};
}
expect error {
    Expression tree is too large \(maximum depth {{expr_depth_limit}}\)
}
```

- `{{expr_depth_limit}}` expands to `turso_parser::MAX_EXPR_DEPTH`
- `{{repeat:<count-expr>:<text>}}` repeats `<text>` `count-expr` times
- `count-expr` may be an integer literal or `expr_depth_limit` with `+N` / `-N`

### Rules

1. Setup names must be unique within a file
2. Setup names must be valid identifiers (alphanumeric + underscore/hyphen, starting with letter)
3. Setup blocks are **only allowed in writable database files**
4. Readonly database files cannot have setup blocks

### Examples

```sql
setup users {
    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
    INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 25);
}

setup products {
    CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, price REAL);
    INSERT INTO products VALUES (1, 'Widget', 9.99);
}
```

### Setups for One Backend

Put `@backend <name>` before a setup block to run the setup only on that backend.

```sql
@backend postgres
setup auth_functions {
    CREATE SCHEMA auth;
    CREATE FUNCTION auth.uid() RETURNS uuid LANGUAGE sql STABLE AS $$ SELECT NULL::uuid $$;
}
```

## File-Level Directives

These directives apply to all tests and snapshots in the file.

### Syntax

```
@skip-file "reason"
@skip-file-if <condition> "reason"
@requires-file <capability> "reason"
@verify-materialized-views
```

### Directives

| Directive | Description |
|-----------|-------------|
| `@skip-file "reason"` | Skip all tests in the file unconditionally |
| `@skip-file-if <condition> "reason"` | Skip all tests conditionally (e.g., `mvcc`) |
| `@requires-file <capability> "reason"` | Require capability for all tests (e.g., `trigger`) |
| `@verify-materialized-views` | On the native Rust backend, compare every live materialized view with a fresh evaluation of its stored defining SELECT after each successful test statement. |

`@verify-materialized-views` compares typed result multisets, so row order is
ignored while duplicate counts, NULL, integer/real distinctions, blobs, and
the column count of an empty result remain significant. Materialized views are
discovered from `sqlite_schema`; definitions are not repeated in the test.
Backends that expose only rendered text continue to run the ordinary expected
output but cannot perform this additional typed check.

### Example

```sql
@database :memory:
@skip-file-if mvcc "MVCC not supported for this file"
@requires-file trigger "all tests need trigger support"
@verify-materialized-views

test example {
    SELECT 1;
}
expect {
    1
}
```

## Test Cases

### Basic Syntax

```
test <name> {
    <sql>
}
expect {
    <expected-output>
}
```

### Test Decorators

Decorators appear before the `test` keyword:

| Decorator | Description |
|-----------|-------------|
| `@setup <name>` | Apply a named setup before the test (can be repeated) |
| `@skip "reason"` | Skip this test unconditionally with the given reason |
| `@skip-if <condition> "reason"` | Skip this test conditionally based on runtime configuration |
| `@backend <name>` | Only run this test on the specified backend (`rust`, `cli`, `js`, `sqlite`, `tursopg`, `postgres`) |
| `@requires <capability> "reason"` | Only run if the backend supports the capability |
| `@compat-gap "<kind>:<object>"` | Mark a known difference from PostgreSQL (see [Compatibility Gaps](#compatibility-gaps)) |
| `@issue <N>` | Mark the reproducer of open GitHub issue N (see [Issue Tests](#issue-tests)) |
| `@wire [messages]` | The test block holds PostgreSQL wire-protocol messages (see [Wire Tests](#wire-tests)) |
| `@params <name>,...` | In a `@wire` test, show the ParameterStatus messages with these names |
| `@startup <key>=<value> ...` | In a `@wire` test, send these parameters in the StartupMessage of each connection |

#### Skip Conditions

The `@skip-if` decorator supports the following conditions:

| Condition | Description |
|-----------|-------------|
| `mvcc` | Skip when MVCC mode is enabled (`--mvcc` flag) |
| `sqlite` | Skip when running with the sqlite CLI backend or the `sqlite` backend |
| `postgres` | Skip when running against a real PostgreSQL server (`--backend postgres`). |
| `debug` | Skip when the test runner is a debug build. The Makefile builds `tursodb` with the same profile as the runner, so this also skips a debug build of `tursodb`. |

#### Capabilities

The `@requires` decorator supports the following capabilities:

| Capability | Description |
|------------|-------------|
| `trigger` | Backend supports `CREATE TRIGGER` |
| `strict` | Backend supports `STRICT` tables |
| `materialized_views` | Backend supports materialized views (experimental) |

### Expect Modifiers

The `expect` block can have modifiers:

| Modifier | Description |
|----------|-------------|
| (none) | Exact row-by-row match |
| `error` | Expect an error (optional pattern match) |
| `pattern` | Match output against regex pattern |
| `unordered` | Compare as sets (order doesn't matter) |
| `crash` | Expect Turso to crash (only in `expect @<backend>` of an issue test, see [Issue Tests](#issue-tests)) |
| `hang` | Expect Turso to hang (only in `expect @<backend>` of an issue test, see [Issue Tests](#issue-tests)) |

### Expected SQLSTATE

Put `@sqlstate <code>` on the line before an `expect error` block. The error must then have this SQLSTATE. The block can also give a pattern for the message. An empty block permits any message.

```sql
test missing-table {
    SELECT * FROM missing;
}
@sqlstate 42P01
expect error {
    relation "missing" does not exist
}
@sqlstate 42P01
expect @tursopg error {
    no such table: missing
}
```

Rules:

- A SQLSTATE has 5 characters. Each character is `0-9` or `A-Z`.
- `@sqlstate` applies only to the next `expect` block, and that block must be an `expect error` block. Put `@sqlstate` before each backend-specific block that must have the code.
- Only the errors of the `tursopg` and `postgres` backends have a SQLSTATE. On other backends, a test that requires a SQLSTATE fails with an error.

### Compatibility Gaps

A gap test records a known difference between tursopg and PostgreSQL 18. It is a normal test with a `@compat-gap "<kind>:<object>"` decorator. In a `@compat-gap` test, the default `expect` block is the reference engine's answer (PostgreSQL 18 for pg-sqltests, which the run on the `postgres` backend proves), and the `expect @<backend>` override is that backend's current wrong answer. Today the only such backend is `tursopg`:

```sql
@compat-gap "type:bool"
test like-returns-bool {
    SELECT 'ABC' LIKE 'abc', 'abc' LIKE 'a%';
}
# PostgreSQL 18's answer
expect {
    f|t
}
# tursopg's current answer (wrong)
expect @tursopg {
    0|1
}
```

On the `tursopg` and `tursopg-embedded` backends:

| tursopg output | Result |
|----------------|--------|
| matches the `expect @tursopg` block | pass: a known gap |
| matches the default block | fail: `gap fixed: remove @compat-gap and the expect @tursopg override` |
| anything else | fail |

An error matches the default block when it has the default block's SQLSTATE; on tursopg the PostgreSQL message does not count. An `expect @tursopg` error block may give the tursopg message, and the tursopg run compares it.

Both failure messages name the two answers, for example `known gap type:bool: tursopg returns 1|0, PostgreSQL returns f|t, recorded tursopg answer 0|1`. `sqltest gaps` lists every gap test with both answers.

On the `postgres` backend the test checks the default block, including the message of an error block. On any other backend a `@compat-gap` test fails with an error: gap tests are for the PostgreSQL frontend suites only.

#### Labels

A label is `<kind>:<object>`. The object is the PostgreSQL object that the fix changes, with its PostgreSQL catalog name. A test has one label.

| Kind | Object | Examples |
|------|--------|----------|
| `function` | `pg_proc.proname` | `function:age`, `function:to_char` |
| `type` | `pg_type.typname`; array types use the `_` name | `type:int4`, `type:timestamptz`, `type:_text` |
| `operator` | `<left typname> <oprname> <right typname>`, or `<oprname> <typname>` for a prefix operator | `operator:jsonb @> jsonb`, `operator:text ~~* text` |
| `cast` | `<source typname> -> <target typname>` | `cast:timestamptz -> date` |
| `syntax` | a statement or clause form | `syntax:on-conflict`, `syntax:catalog` |

A literal such as `'abc'::int4` tests the input of a type, so its label is `type:int4`.

#### Rules

The gap lints run when `run` or `check` gets `--compat-gaps`; `postgres/conformance/Makefile` passes it on every target, and `sqltest gaps` always runs them. Without the flag, a `@compat-gap` test is a parse error, so gap tests can only be in the suites whose commands pass it. With the flag, `sqltest check` and every run reject a file when:

- a `@compat-gap` test has no `expect @tursopg` block, or has an override for another backend;
- a `@compat-gap` test does not run on PostgreSQL: it has `@skip`, `@skip-if postgres`, `@backend`, or its file has `@skip-file` or `@skip-file-if postgres`;
- a `@compat-gap` test has `@requires`, or its file has `@requires-file`: the postgres and tursopg backends have no capabilities, so both skip the test and no run would check the gap that `sqltest gaps` counts;
- a `@compat-gap` test has an `expect pattern` block;
- an error block of a `@compat-gap` test has no `@sqlstate`;
- the two blocks of a `@compat-gap` test can match the same output under the comparison rules: an `expect unordered` block compares row sets, so repeated rows count once, and two error blocks with the same SQLSTATE match the same error, whatever their messages;
- a label has an unknown kind, or a `cast` label has no ` -> `;
- an `expect @tursopg` block without `@compat-gap` does more than change the error message: both the PostgreSQL block and the `@tursopg` block must be errors with the same `@sqlstate`. This rule does not apply to an `@issue` test, whose `expect @tursopg` block records the current wrong answer of an open issue (see [Issue Tests](#issue-tests)).

#### Classes

The runner derives a class from the two blocks:

| Class | PostgreSQL | tursopg |
|-------|------------|---------|
| `refused` | rows | an error with any SQLSTATE |
| `error-mismatch` | error | error with a different SQLSTATE |
| `accepts-invalid` | error | rows |
| `wrong` | everything else, for example different rows | |

#### Counts

A pretty-format run prints the gap counts after the summary: by kind, by class and by label. `sqltest gaps <paths>` prints only these tables, as Markdown, without running the tests. A test counts once, however many databases its file declares.

#### Removed Gap Tests

When tursopg gets a gap right, the test stays: the change removes only `@compat-gap` and the `expect @tursopg` block, and the test keeps checking the PostgreSQL answer. `sqltest gap-removals --base <dir> --head <dir>` compares the test files of two trees and fails for each gap test of the base tree that the head tree does not keep. The head tree keeps a gap test when a test with the same name, in any file, either is still a gap test, or is the same test without `@compat-gap` and the `expect @tursopg` block:

- its SQL and setups equal the base test's after trimming whitespace, and its default `expect` block equals the base test's as parsed: the parser removes the indentation of each row, except in an `expect raw` block. A setup may drop a `@backend postgres` line, so that every backend runs it: PostgreSQL then runs the same setups as before. Dropping another `@backend` line is a change;
- its `@skip`, `@skip-if`, `@backend` and `@requires` modifiers, and the file-level skip and requires directives of its file, equal the base test's;
- it has no `expect @tursopg` block, or an `expect @tursopg` error block with the default block's SQLSTATE that only changes the message.

A test may move to another file when it keeps its name. A deleted test and a renamed test count as removed. The command fails when `--base` or `--head` is not a directory, or when the base directory has no `.sqltest` files.

CI runs `make -C postgres/conformance check-gap-removals` on pull requests, with the target branch as the base tree. A change that must delete a gap test fails this check, and a reviewer decides whether it merges.

### Issue Tests

An issue test is the reproducer of an open GitHub issue. It is a normal test with an `@issue <N>` decorator, where N is the issue number. The default `expect` block is the correct answer: the SQLite answer, or the PostgreSQL 18 answer in a PostgreSQL frontend suite. An optional `expect @<backend>` block is the current wrong answer of Turso on that backend:

```sql
@issue 13235
test qualified-view-column {
    CREATE VIEW v1 AS SELECT 1 AS a;
    SELECT main.v1.a FROM main.v1;
}
# SQLite's answer
expect {
    1
}
# Turso's current answer (wrong)
expect @rust error {
    no such column: main.v1.a
}
```

On a backend that runs Turso (`rust`, `cli` with a tursodb binary, `js` and `tursopg`):

| Turso output | Result |
|--------------|--------|
| matches the default block | fail: `issue #N fixed: remove @issue and move the test to <suite>`, where the suite is `postgres/conformance/pg-sqltests/issues/` on `tursopg` and `sqlite/conformance/sqlite-sqltests/issues/` on the other backends |
| matches the `expect @<backend>` block | pass: the issue reproduces |
| no `expect @<backend>` block, and any other output, an error, a panic, or a crash or a timeout of the engine process | pass: the issue reproduces |
| has an `expect @<backend>` block and matches neither block | fail: the message names the output, the correct answer and the recorded answer |
| has an `expect @<backend> crash` or `expect @<backend> hang` block, and the SQL runs to the end with output that is not the default block | fail: `issue #N: expected a crash, rust returns ...` |
| has an `expect @<backend> crash` block, and Turso crashes | pass: the issue reproduces |
| has an `expect @<backend> hang` block, and Turso hangs | pass: the issue reproduces |
| has an `expect @<backend> crash` block and Turso hangs, or the opposite | fail: `issue #N: expected a crash, got a hang: ...` |

With `--isolate`, a crash or a timeout of the child process while the test runs counts the same way (see Isolated runs in [cli-usage.md](cli-usage.md)).

#### Crash and hang blocks

When the issue is that Turso crashes or hangs, write `expect @<backend> crash` or `expect @<backend> hang`. The block has no output, and it can have no braces:

```sql
@issue 14000
test crash-on-select {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}
expect @rust crash
```

A crash is a panic, an abort, a process that a signal kills, a process that stops before the file is complete, or a crash of the engine process of the `cli` and `js` backends. A hang is a timeout only. A timeout is not a crash.

A file that has a crash or hang block for the selected backend runs in its own child process, also without `--isolate`, so that the crash or the hang does not stop the run. The other files run in the runner process. When the run has no `--timeout`, the runner kills such a child after 30 seconds. A crash or a hang stops the child, so the tests that come after it in the same file fail with `did not run`. Put each crash or hang test in a file of its own.

The parser rejects a crash or hang block:

- in the default block (`expect crash`): the default block is the correct answer;
- for a reference engine (`expect @sqlite crash`, `expect @postgres crash`);
- in a test without `@issue`.

The pretty output shows `issue #N reproduces` after a pass. In the JSON output the outcome is `known_issue`, not `passed`. The summary counts it as passed.

On a reference engine (the `postgres` and `sqlite` backends, and the `cli` backend with a `sqlite3` binary) the test checks the default block like a normal test. It ignores each `expect @<backend>` block, also the block for its own backend, because these blocks hold Turso answers.

When a change fixes the issue, the test fails. The change then removes `@issue` and the override and moves the test to `sqlite/conformance/sqlite-sqltests/issues/` (or `postgres/conformance/pg-sqltests/issues/` for the PostgreSQL frontend), where it is a regression test.

The parser rejects `@issue` together with `@compat-gap`, a second `@issue`, `@issue` before a snapshot or a matrix, and an issue number that is not a positive integer. An issue test needs no command-line flag.

### Output Format

Expected output uses pipe-separated values for columns:

```
column1|column2|column3
value1|value2|value3
```

Single-column output omits the pipe:

```
value1
value2
```

### Complete Example

```sql
# Test with no setup
test select-constant {
    SELECT 42;
}
expect {
    42
}

# Test with single setup
@setup users
test select-users {
    SELECT id, name FROM users ORDER BY id;
}
expect {
    1|Alice
    2|Bob
}

# Test composing multiple setups
@setup users
@setup products
test select-join {
    SELECT u.name, p.name, p.price
    FROM users u, products p
    WHERE u.id = 1 LIMIT 1;
}
expect {
    Alice|Widget|9.99
}

# Test expecting error
test select-missing-table {
    SELECT * FROM nonexistent;
}
expect error {
    no such table
}

# Test with regex pattern
test select-random {
    SELECT random();
}
expect pattern {
    ^-?\d+$
}

# Test with unordered comparison
@setup users
test select-unordered {
    SELECT name FROM users;
}
expect unordered {
    Bob
    Alice
}

# Skipped test (unconditional)
@skip "known bug #123"
test select-buggy-feature {
    SELECT buggy();
}
expect {
    result
}

# Conditionally skipped test (only skipped in MVCC mode)
@skip-if mvcc "total_changes not supported in MVCC mode"
test total-changes {
    CREATE TABLE t (id INTEGER PRIMARY KEY);
    INSERT INTO t VALUES (1), (2), (3);
    SELECT total_changes();
}
expect {
    3
}

# Backend-specific test (only runs with CLI backend)
@backend cli
test cli-specific-feature {
    SELECT sqlite_version();
}
expect pattern {
    ^3\.\d+\.\d+$
}

# Backend-specific test (only runs with Rust backend)
@backend rust
test rust-specific-feature {
    SELECT 'rust-only';
}
expect {
    rust-only
}

# Test requiring a specific capability
@requires trigger "this test uses triggers"
test trigger-test {
    CREATE TABLE t (id INTEGER PRIMARY KEY);
    CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;
    INSERT INTO t VALUES (1);
    SELECT 'triggered';
}
expect {
    triggered
}
```

## Several Connections

A line `@conn NAME` in a test block runs the following statements on the connection
`NAME`. The runner opens that connection on the test's database when the test first names
it. The setups and the statements before the first `@conn` line run on the connection
`main`. Use `@conn main` to switch back to it.

```sql
@database :temp:

setup t {
    CREATE TABLE t(a INTEGER PRIMARY KEY);
    INSERT INTO t VALUES (1), (2);
}

@setup t
test reader-keeps-its-snapshot {
    BEGIN;
    SELECT count(*) FROM t;
    @conn writer
    INSERT INTO t VALUES (3);
    @conn main
    SELECT count(*) FROM t;
    COMMIT;
    SELECT count(*) FROM t;
}
expect {
    2
    2
    3
}
```

Rules:

- A file with a `@conn` test declares only `@database :temp:`, because the connections
  must share a database file.
- The rows of all statements form one result, as in any test. The first error ends the
  test; `expect error` matches it.
- The `rust`, `sqlite`, `postgres` and `tursopg` backends support `@conn`. On other
  backends a test with `@conn` ends with an error.
- `@verify-materialized-views` does not work with `@conn`.

## Reopening the Database

A line `@reopen` in a test block closes every connection and the database, then opens
the same database file again, as a process does when it stops and starts. Statements
after it run on new connections: uncommitted changes and TEMP tables are gone, and the
database rereads what it stored. A connection name continues after `@reopen`.

```sql
@database :temp:

test delete-after-restart {
    CREATE TABLE t(x);
    INSERT INTO t VALUES (1), (2), (3);
    PRAGMA wal_checkpoint(truncate);
    @reopen
    DELETE FROM t WHERE x = 2;
    SELECT x FROM t;
}
expect {
    0|0|0
    1
    3
}
```

`@reopen` has the same rules as `@conn`: the file declares only `@database :temp:`, and
only the `rust`, `sqlite`, `postgres` and `tursopg` backends support it. It is a clean
close. It does not model a crash, which loses the writes that are not yet synced. On
`tursopg`, a reopen stops the server with SIGINT and starts a new server on the same
file. On `postgres`, the database stays on the server: a reopen only closes the
connections.

## Wire Tests

A test with `@wire` sends PostgreSQL wire-protocol messages instead of SQL. Only the
`postgres` and `tursopg` backends run it; other backends skip it. Each line of the test
block is one frontend message. The runner adds the length of each message.

| Line | Message |
|------|---------|
| `Q <sql>` | Query. The SQL is the rest of the line. `Q` alone is an empty query. |
| `P <stmt> "<sql>" [oid ...]` | Parse, with the parameter type OIDs |
| `B <portal> <stmt> [rfmt=0\|1] [param ...]` | Bind. A param is `"text"`, `NULL` or `x"hex"` (binary format). `rfmt` is the format of all result columns. |
| `D S <name>`, `D P <name>` | Describe a statement or a portal |
| `E <portal> [maxrows]` | Execute |
| `C S <name>`, `C P <name>` | Close a statement or a portal |
| `S` | Sync |
| `d "<text>"`, `c`, `f "<message>"` | CopyData, CopyDone, CopyFail |
| `X <tag> <hex>` | Any message: one tag character and the body in hex |
| `@conn NAME` | Send the next messages on connection NAME |

A name is a word or a string; `""` is the unnamed statement or portal. Strings use
double quotes and the escapes `\\`, `\"`, `\n`, `\t`, `\r`, `\0` and `\xHH`.
Write `\{` and `\}` for braces, as in any test block.

After each `Q` and `S`, the runner reads messages up to ReadyForQuery. After a
CopyInResponse, it stops reading and sends the next `d`, `c` and `f` lines; after `c` or
`f` it reads up to ReadyForQuery. The last message of the test is `Q` or `S`, or a COPY
message after them. The runner opens each connection when the test first sends a message
on it. Each connection is a new session, also `main`, which ran the setups.

Each backend message gives one output line:

| Line | Message |
|------|---------|
| `T name:oid[/fmt] ...` | RowDescription. `/fmt` shows only a format that is not 0. |
| `D v\|v` | DataRow. NULL is empty. A binary value is `\x<hex>`. |
| `C <tag>` | CommandComplete |
| `Z I`, `Z T`, `Z E` | ReadyForQuery with the transaction status |
| `t oid ...` | ParameterDescription |
| `n`, `1`, `2`, `3`, `s`, `I` | NoData, ParseComplete, BindComplete, CloseComplete, PortalSuspended, EmptyQueryResponse |
| `E <sqlstate>`, `N <sqlstate>` | ErrorResponse, NoticeResponse |
| `S name=value` | ParameterStatus, only for a name in `@params` |
| `G`, `H` | CopyInResponse, CopyOutResponse |
| `d <text>`, `c` | CopyData (with escapes), CopyDone |
| `? <tag> <hex>` | Any other message |

`@wire messages` adds the message text after the SQLSTATE of `E` and `N`. The output
never shows BackendKeyData, because its key changes on each run. The output of a new
connection starts with the ParameterStatus messages of its startup that `@params`
names. When the server refuses the startup, its ErrorResponse is the last line.
`@startup` cannot set `database`, because each test has its own database.

```sql
@database :memory:

@wire
test bind-a-parameter {
    P "" "SELECT $1::int4 AS v" 23
    B "" "" "42"
    D P ""
    E ""
    S
}
expect {
    1
    2
    T v:23
    D 42
    C SELECT 1
    Z I
}
```

## Snapshot Cases

Snapshot tests capture the `EXPLAIN QUERY PLAN` and `EXPLAIN` (bytecode) output of a SQL query. They are used to detect changes in query execution plans over time.

> **Note:** Snapshot tests only run on the **Rust backend**. Other backends skip snapshot tests automatically.

### Basic Syntax

```
snapshot <name> {
    <sql>
}
```

Unlike regular tests, snapshot cases do not have an `expect` block. Instead, the expected output is stored in a `.snap` file that is automatically managed.

### Snapshot Decorators

Snapshots support all the same decorators as tests:

| Decorator | Description |
|-----------|-------------|
| `@setup <name>` | Apply a named setup before the snapshot (can be repeated) |
| `@skip "reason"` | Skip this snapshot unconditionally |
| `@skip-if <condition> "reason"` | Skip this snapshot conditionally |
| `@backend <name>` | Only run this snapshot on the specified backend (snapshots only run on `rust`) |
| `@requires <capability> "reason"` | Only run if the backend supports the capability |
| `@sqlite-reference` | Add SQLite's plan, bytecode, and an opcode diff to this snapshot |

`@sqlite-reference` runs the setup and query against the bundled SQLite library.
Use it only with `@database :memory:`. The runner rejects other database locations.
The snapshot then shows both engines' EXPLAIN output and the difference in opcode order.
Review this difference when the snapshot changes. The decorator also works with `snapshot-eqp`, but that form shows only the two query plans.

### Snapshot File Location

Snapshot files are stored in a `snapshots/` directory adjacent to the test file:

```
tests/
  my-tests.sqltest
  snapshots/
    my-tests__query-plan-name.snap
```

The naming convention is: `{test-file-stem}__{snapshot-name}.snap`

### Example

```sql
@database :memory:

setup schema {
    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
    CREATE INDEX idx_users_name ON users(name);
}

setup data {
    INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob');
}

# Snapshot captures EXPLAIN QUERY PLAN + EXPLAIN output
@setup schema
@setup data
snapshot query-plan-by-id {
    SELECT * FROM users WHERE id = 1;
}

@setup schema
@setup data
snapshot query-plan-by-name {
    SELECT * FROM users WHERE name = 'Alice';
}
```

For detailed information about working with snapshots (update modes, commands, CI integration), see [Snapshot Testing Guide](./snapshot-testing.md).

## Matrix Cases

A matrix case expands one SQL template over the cross-product of `@var`
decorators, generating an individual case per combination. Use it when the
same query shape must be pinned across many parameter combinations (frame
clauses, type affinities, collations) without writing each case by hand.

> **Note:** Like snapshots, matrix cases only run on the **Rust backend**
> and use the first `@database` declaration.

### Basic Syntax

```
@var <name> { <value> | <value> | ... }
@var <other> { ... }
matrix <name> {
    <sql template referencing $name and $other>
}
```

Each `@var` value may be any text (including the empty string, written as
an empty list entry). The template must reference every declared variable
as `$name`, contain exactly one SQL statement, and take no `expect` blocks.
Expansions are named `<matrix>[<slug>]...[<slug>]` with one slug per
variable in declaration order (lowercased, non-alphanumerics dashed,
empty values become `none`). A matrix may expand to at most 20,000 cases.

### Expected Results

Matrix cases have no stored expectations at all. Every expansion runs its
setups and statement against an in-process **bundled SQLite oracle**
(rusqlite) in addition to Turso, and the assertion is agreement: the same
rows in the same order, or both engines rejecting the statement (error
messages are not compared). A failure report shows a unified diff of the
two engines' rows.

Both engines' values are rendered through the same formatter (including
SQLite's `%!.15g` for reals), so the comparison is effectively typed —
incidental float-formatting differences cannot produce false failures.

The oracle's SQLite version is pinned by `Cargo.lock`; when SQLite's own
behavior changes across versions, updating the oracle is a deliberate,
reviewable dependency bump rather than silent drift.

### Example

```sql
@database :memory:

setup t {
    CREATE TABLE t(p INT, k INT);
    INSERT INTO t VALUES (1,1),(1,2),(2,3);
}

@setup t
@var mode { ROWS | GROUPS | RANGE }
@var end { CURRENT ROW | UNBOUNDED FOLLOWING }
matrix frame-sums {
    SELECT p, k, sum(k) OVER (PARTITION BY p ORDER BY k
        $mode BETWEEN UNBOUNDED PRECEDING AND $end)
    FROM t ORDER BY p, k;
}
```

This expands to six cases (`frame-sums[rows][current-row]`, ...), each
asserting that Turso and the bundled SQLite return identical rows.

## Grammar (EBNF-like)

```ebnf
file            = { file_directive | database_decl | setup_block | test_case | snapshot_case }

file_directive  = "@skip-file" STRING NEWLINE
                | "@skip-file-if" skip_condition STRING NEWLINE
                | "@requires-file" capability STRING NEWLINE

database_decl   = "@database" database_spec NEWLINE
database_spec   = ":memory:" | ":temp:" | ":default:" | ":default-no-rowidalias:" | PATH ["readonly"]

setup_block     = "setup" IDENTIFIER block
test_case       = { decorator } "test" IDENTIFIER block expect_item { expect_item }
snapshot_case   = { decorator } "snapshot" IDENTIFIER block

decorator       = "@setup" IDENTIFIER NEWLINE
                | "@skip" STRING NEWLINE
                | "@skip-if" skip_condition STRING NEWLINE
                | "@backend" IDENTIFIER NEWLINE
                | "@requires" capability STRING NEWLINE
                | "@compat-gap" STRING NEWLINE
                | "@issue" INTEGER NEWLINE

skip_condition  = "mvcc"
                | "sqlite"
                | "postgres"
                | "debug"

capability      = "trigger" | "strict" | "materialized_views"

expect_item     = [ "@sqlstate" SQLSTATE NEWLINE ] expect_block

expect_block    = "expect" [ "@" IDENTIFIER ] [expect_modifier] block

expect_modifier = "error" | "pattern" | "unordered"

block           = "{" { any_content } "}"

IDENTIFIER      = [a-zA-Z_][a-zA-Z0-9_-]*
STRING          = '"' { any_char } '"'
SQLSTATE        = [0-9A-Z]{5}
PATH            = [^\s]+
NEWLINE         = '\n'
```

## Validation Rules

### File-Level Validation

1. At least one `@database` declaration required
2. Cannot mix readonly and writable databases in the same file
3. Setup blocks not allowed in readonly database files
4. All referenced setup names must exist

### Test-Level Validation

1. Test names must be unique within a file
2. Setup names in `@setup` decorators must reference defined setups
3. SQL must end with semicolon
4. A test takes at most one `@compat-gap` decorator; see [Compatibility Gaps](#compatibility-gaps) for its rules
5. A test takes at most one `@issue` decorator, and not together with `@compat-gap`; see [Issue Tests](#issue-tests)

### Snapshot-Level Validation

1. Snapshot names must be unique within a file
2. Snapshot names must not conflict with test names
3. Setup names in `@setup` decorators must reference defined setups
4. SQL must contain exactly one statement (semicolons in strings and comments are ignored)

## Execution Model

### Parallel Execution

All tests are isolated and run in parallel:

```
For each @database:
    For each test (in parallel):
        1. Create fresh database connection
        2. Execute composed setups in order
        3. Execute test SQL
        4. Compare result with expectation
        5. Close connection
```

### Setup Composition

When a test has multiple `@setup` decorators, they are executed in order:

```sql
@setup users      # Executed first
@setup products   # Executed second
@setup orders     # Executed third
test my-test {
    ...
}
```

## Special Values

| Value | Representation |
|-------|----------------|
| NULL | `NULL` (literal string) |
| Empty string | (empty between pipes, e.g., `a||b`) |
| BLOB | Hex representation or raw bytes |

## Comments

Lines starting with `#` are comments:

```sql
# This is a comment
@database :memory:

# Another comment
test example {
    SELECT 1;
}
expect {
    1
}
```

## File Extension

Test files should use the `.sqltest` extension.

---

## Implementation Notes

### Lexer

The lexer uses the [Logos](https://docs.rs/logos) crate (v0.16) for tokenization. Key implementation details:

- **Block content extraction**: When `{` is encountered, a custom callback extracts all content until the matching `}`, handling nested braces. This allows arbitrary SQL and expected output without special escaping.

- **Tokens**: The lexer produces these token types:
  - Keywords: `@database`, `@setup`, `@skip`, `@skip-if`, `@skip-file`, `@skip-file-if`, `@requires`, `@requires-file`, `@backend`, `@sqlstate`, `setup`, `test`, `expect`, `snapshot`
  - Modifiers: `error`, `pattern`, `unordered`, `readonly`, `raw`
  - Skip conditions: `mvcc`, `sqlite`
  - Capabilities: `trigger`, `strict`, `materialized_views`
  - Database types: `:memory:`, `:temp:`, `:default:`, `:default-no-rowidalias:`
  - Block content: `{...}` (content between braces)
  - Identifiers, strings, paths, comments, newlines

### Parser

The parser is a simple recursive descent parser that:

1. Tokenizes the input using Logos
2. Parses top-level constructs (databases, setups, tests)
3. Validates the resulting AST against the rules

### AST Types

```rust
// Core types in src/parser/ast.rs
pub struct TestFile {
    pub databases: Vec<DatabaseConfig>,
    pub setups: HashMap<String, String>,
    pub tests: Vec<TestCase>,
    pub snapshots: Vec<SnapshotCase>,
    pub global_skip: Option<Skip>,        // @skip-file / @skip-file-if
    pub global_requires: Vec<Requirement>, // @requires-file
}

pub struct TestCase {
    pub name: String,
    pub sql: String,
    pub expectations: Expectations,
    pub modifiers: CaseModifiers,
}

pub struct SnapshotCase {
    pub name: String,
    pub sql: String,
    pub modifiers: CaseModifiers,
}

pub struct CaseModifiers {
    pub setups: Vec<SetupRef>,
    pub skip: Option<Skip>,
    pub backend: Option<Backend>,
    pub requires: Vec<Requirement>,
}

pub struct Skip {
    pub reason: String,
    pub condition: Option<SkipCondition>,
}

pub enum SkipCondition {
    Mvcc,  // Skip when MVCC mode is enabled
    Sqlite, // Skip when running against sqlite CLI backend
}

pub enum Capability {
    Trigger,           // CREATE TRIGGER support
    Strict,            // STRICT tables support
    MaterializedViews, // Materialized views (experimental)
}

pub struct Requirement {
    pub capability: Capability,
    pub reason: String,
}

pub enum Backend {
    Rust,
    Cli,
    Js,
}

pub enum Expectation {
    Exact(Vec<String>),
    Pattern(String),
    Unordered(Vec<String>),
    Error { sqlstate: Option<String>, pattern: Option<String> },
}
```

### Validation

The parser validates:

1. At least one `@database` declaration exists
2. Readonly and writable databases are not mixed
3. Setup blocks are not present in readonly database files
4. All `@setup` references point to defined setups
5. Test names are unique within a file
