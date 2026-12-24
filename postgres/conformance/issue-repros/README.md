# Reproducers of open PostgreSQL frontend issues

Each file `<N>.sqltest` reproduces the open GitHub issue #N about the PostgreSQL frontend.
Each test in the file has the `@issue N` decorator. The default `expect` block is the
answer of PostgreSQL 18. Each `expect error` block has a `@sqlstate` line, because an
error block matches by SQLSTATE. On tursopg, a test passes while the issue reproduces,
and fails with "issue #N fixed" when tursopg gives the answer of PostgreSQL.
`testing/sqltest/docs/dsl-spec.md` (Issue Tests) gives the rules.

Run all reproducers (PostgreSQL comes from `PG_DSN` or from Docker, see
`with-postgres.sh`):

```bash
make -C postgres/conformance run-issue-repros
```

When a pull request fixes issue #N, remove the `@issue N` lines and move the file to
`postgres/conformance/pg-sqltests/issues/`. The test is then a regression test.
