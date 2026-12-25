# Reproducers of open issues

Each file `<N>.sqltest` reproduces the open GitHub issue #N. Each test in the file has
the `@issue N` decorator. The default `expect` block is the answer of SQLite. On Turso, a
test passes while the issue reproduces, and fails with "issue #N fixed" when Turso gives
the answer of SQLite. `testing/sqltest/docs/dsl-spec.md` (Issue Tests) gives the rules.

Run all reproducers:

```bash
make -C sqlite/conformance run-issue-repros
make -C sqlite/conformance run-issue-repros MVCC=1
```

Check one new reproducer (SQLite gives the expected answers and Turso reproduces the
issue):

```bash
scripts/issue-repro-check.sh N
```

When a pull request fixes issue #N, remove the `@issue N` lines and move the file to
`sqlite/conformance/sqlite-sqltests/issues/`. The test is then a regression test.

When an issue reproduces only without MVCC, add `@skip-if mvcc "<reason>"` to its tests.
