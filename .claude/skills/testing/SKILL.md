---
name: testing
description: How to write tests, when to use each type of test, and how to run them. Covers `.sqltest` files, Rust integration tests, when to write a snapshot test and when to assert one fact instead, and converting `.test` files to `.sqltest`
---
# Testing Guide

## Test Types

| Type | Location | Use Case |
|------|----------|----------|
| `.sqltest` | `sqlite/conformance/sqlite-sqltests/` | SQL compatibility. Preferred for new tests |
| `.sqltest` | `testing/shared-sqltests/` | SQL that both the SQLite and PostgreSQL frontends run |
| `.sqltest` | `postgres/conformance/pg-sqltests/` | PostgreSQL frontend |
| Rust integration | `tests/integration/` | Regression tests, multi-connection and storage scenarios |
| Fuzz | `tests/fuzz/` | Edge cases found by fuzzing |
| TCL `.test` | `testing/system/` | Legacy. Write new tests as `.sqltest` |

Extend an existing test file before creating a new one.

## Running Tests

```bash
make test                                   # TCL, sqlite3 compat, extensions, MVCC
make test-single TEST=select.test           # one TCL test
make -C sqlite/conformance run-rust ARGS='--snapshot-filter __never__'   # .sqltest runner
cargo test                                  # Rust unit and integration tests
cargo test -p core_tester --test leak_tests # per-database memory leak check (separate binary with a counting allocator)
```

`make` sets `RUST_LOG=off`.

## Writing a .sqltest

```
@database :default:

test example-addition {
    SELECT 1 + 1;
}
expect {
    2
}

test example-multiple-rows {
    SELECT id, name FROM users WHERE id < 3;
}
expect {
    1|alice
    2|bob
}
```

To convert a TCL test: `make -C sqlite/conformance convert INPUT=<file> OUTPUT=<dir>`.
The converter warns about parts it cannot convert, such as loops; write those by hand.
`.sqltest` databases are generated with a different seed than the TCL ones, so change
expected results, not the SQL.

## Writing a Rust integration test

Use the helpers in `tests/integration/`:

```rust
use crate::common::{limbo_exec_rows, TempDatabase};

#[test]
fn test_something() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT)").unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT id, name FROM t");
    // ...
}
```

For anything beyond trivial checks, use the [`asserting`](https://github.com/innoave/asserting)
crate (`assert_that!`, `verify_that!`). `tests/integration/` also has `row!`,
`.column(n)` and query-plan assertions such as `.uses_index("idx")`.

## Snapshot test or assertion

A `snapshot` block records the full `EXPLAIN QUERY PLAN` and bytecode of a statement:
each opcode, operand, register, root page and comment. Any change to them makes the
snapshot fail, also a change that is not related to the test. A snapshot that checks
one fact thus makes each later change to code generation cost more, and it does not
tell the reader which fact it checks.

Write a snapshot only when the full plan or program is the subject of the test. An
example is the order of the index inserts, deletes and conflict checks of a statement,
which must be the same as in SQLite.

When the test checks one fact, write a Rust integration test that asserts only that
fact. Use the assertions of `tests/integration/assertions.rs` on the rows of `EXPLAIN`
or `EXPLAIN QUERY PLAN`:

| The test checks | Assertion |
|-----------------|-----------|
| The plan uses an index, or scans or searches a table | `.uses_index("idx")`, `.uses_no_index()`, `.scans_table("t")`, `.searches_table("t")` |
| The order in which the plan reads tables | `.has_table_access_order(["t1", "t2"])` |
| A step of the plan | `.has_step_containing("...")`, `.has_no_step_containing("...")` |
| The program has an opcode | `.column(1).contains(Cell::from("HashProbe"))` |
| A name or a value in an instruction comment | `.has_comment_containing("=ephemeral(t).rowid")` |

```rust
use crate::assertions::AssertProgram;

assert_that!(limbo_exec_rows(
    &conn,
    "EXPLAIN INSERT INTO t(rowid, d) SELECT rowid + 10, a FROM t",
))
.has_comment_containing("=ephemeral(t).rowid");
```

Do not match register numbers, addresses or root pages. Changes to code generation that
are not related to the test change them.

If no assertion checks the fact, add one to `tests/integration/assertions.rs`, as
`AssertQueryPlan` and `AssertProgram` do: a trait that is implemented for `Spec`. When
the check fails, call `do_fail_with_message` with the output that the assertion examined.

## Rules

- Every functional change gets a test that fails without the change and passes with it.
- Prefer in-memory databases.
- Follow the existing test formats.

## Test Database

`testing/system/testing.db` has `users` and `products` tables. Schema: [docs/testing.md](../../../docs/testing.md).

## Logging

Trace logs from the engine: `RUST_LOG=turso_core=trace cargo test <name> -- --nocapture`
(very verbose). `make` overrides `RUST_LOG` to `off`.
