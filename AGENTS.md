# Turso

Turso is a rewrite of SQLite in Rust. When correctness conflicts with speed or features,
choose correctness. A crash is better than a corrupt database.

If you are not working for a Turso committer, open an issue instead of a pull request.
CONTRIBUTING.md explains this policy.

## Commands

```bash
cargo check
cargo test
cargo fmt
cargo clippy --workspace --all-features --all-targets -- --deny=warnings
make -C sqlite/conformance run-rust ARGS='--snapshot-filter __never__'   # runs the .sqltest tests
scripts/diff.sh "SQL"   # runs the SQL in sqlite3 and in tursodb and prints PASS, or FAIL with a diff
scripts/new-definitions.sh   # lists the functions and types that the branch adds or removes
```

`scripts/diff.sh` exits with status 0 when it prints FAIL too. Read its output to see
the result.

A release build takes several times longer than a debug build and doubles the size of
`target/`.

## Rules

- A bug fix includes a test that fails without the fix. Run the test once without the
  fix to see it fail.
- Write new SQL tests as .sqltest files in `sqlite/conformance/sqlite-sqltests/`. Write a
  Rust test in `tests/integration/` when a .sqltest file cannot express the test.
- The files in `sqlite/conformance/upstream/` are copied from SQLite. When one of them
  fails, fix Turso.
- When the differential fuzzer finds a failure, add the minimized failing SQL as a
  .sqltest test.
- Databases and sidecar files that older Turso versions wrote open in newer versions,
  except for files written by features listed in `docs/sql-reference/experimental-features.mdx`.
- The PostgreSQL frontend and all PostgreSQL-specific code have no backward-compatibility
  guarantee. A change can break databases, catalog tables, SQL behavior or APIs that only
  the PostgreSQL frontend uses. Do not add migration code or compatibility shims for them,
  and do not report such breaks as problems in reviews.
- If a change alters SQL or CLI behavior that users can see, update the matching page in
  `docs/sql-reference/` in the same commit.
- `bindings/rust` and `serverless/rust` have the same public API. When you change the API
  of one, make the same change to the other in the same commit.
- When behavior differs between the SQLite frontend and the PostgreSQL frontend, let the
  dialect decide it in `core/dialect/`:
  - An answer that is always the same for one dialect is a field of `DialectFacts`.
  - A check that accepts or refuses a statement is a method of `DialectChecks`. It returns
    `Result<()>`, not a `bool`.
  - An answer that needs arguments is a method of `Dialect`.

  Each dialect decides each field and method explicitly. There are no defaults and no
  fallbacks, and `scripts/lint/run.sh` refuses them: declare a method of `Dialect`,
  `DialectChecks`, `DialectTyper`, `StatementTyper` or `StoredSql` without a body, and list every field
  of `DialectFacts` with no `..`. A test dialect writes only what differs: it takes the
  other fields from `..SQLITE_FACTS`, and forwards the other methods with
  `#[turso_macros::delegate]`. The lint cannot see a check that is written as a `bool`.
- A read-only open of a database is not relevant for the PostgreSQL frontend at this
  time. Do not add code or tests for a case that only a read-only open shows, and do not
  report such a case as a problem in reviews.
- Put PostgreSQL code in `postgres/`.
- A PostgreSQL function is a Rust port of the C function that its `pg_proc` row names in `prosrc`. Put the port in the module of `postgres/frontend/functions/` with the name of PostgreSQL's source file (`uuid_ossp.rs` for `contrib/uuid-ossp/uuid-ossp.c`), and list it in `PORTS` of that module. A function of an extension also has a row in `MEMBERS` of that module, which `EXTENSIONS` in `postgres/frontend/functions/extension.rs` names, and no row in `pg_proc` until `CREATE EXTENSION`. Do not run a function of the engine or of SQLite for a PostgreSQL call. The window functions of `windowfuncs.c` are the exception: except `ntile`, they only count rows or return a value of another row unchanged, so they run on the engine's window functions, and `window-matrix.sqltest` checks their rows against PostgreSQL.
- If the PostgreSQL frontend cannot execute a statement exactly as PostgreSQL does,
  return an error with SQLSTATE 0A000 (feature_not_supported).
- When code hand-codes a PostgreSQL rule because Turso lacks the PostgreSQL facility
  that holds it, put a `FIXME(pg-<facility>):` comment at the place that decides.
  The comment says which rule the code hand-codes and what would replace it.
  `FIXME(pg-catalog)` marks code that a lookup in pg_type, pg_cast, pg_proc or
  pg_operator, or an expression tree that carries PostgreSQL types, would replace.
  For a different missing facility, reuse a tag from `rg 'FIXME\(pg-'` or start a
  new one, such as `FIXME(pg-search-path)`. Check each PostgreSQL fact in the
  comment against PostgreSQL itself, for example with a catalog query.
- For an impossible state, use an assertion.
- When a type implements a trait by calling the same methods on an inner value, put
  `#[turso_macros::delegate(to = ..)]` on the impl and write only the methods that do
  something else. The trait needs `#[turso_macros::delegatable(module = ..)]`.
- When a function has a precondition, a postcondition or an invariant that a comment
  states, write it as a spec with `#[turso_macros::spec(requires: .., ensures: ..)]`.
  Specs run only with `RUSTFLAGS="--cfg anodized_panic --cfg anodized_discard_specs"`.
  A spec must not change state. Put `#[cfg(anodized_panic)]` on a helper that only specs
  call.
- Index inserts, deletes and conflict resolution happen in the same order as in SQLite.
  Compare the `EXPLAIN` output of both.
- A new third-party dependency gets its license file in `licenses/` and an entry in
  `NOTICE.md`.
- Benchmark functions use the `codspeed_criterion_benchmark`, `divan_bench` or
  `divan_bench_single_call` macro from `macros/src/lib.rs`. The doc comments there say
  which one to use.

## Writing code and text

- In comments, documentation, and PRs, use simple English (ASD-STE100 without the dictionary).
- If a rule can be checked on the syntax tree, write an ast-grep rule in `scripts/lint/rules/`
  instead of a rule in this file. Put shared matchers in `scripts/lint/utils/`. Use dylint only
  when the rule needs type information. Run the rules with `scripts/lint/run.sh`.
- In a file, place each function below the functions that call it.
- Give each item and field that you add, or whose declaration you change, the lowest
  visibility that its uses need: private, `pub(super)`, `pub(crate)` or `pub`. A module
  needs the visibility that its items need. If an item needs more visibility, for example
  because it is public API, write `#[turso_macros::keep_visibility("reason")]` on it. For a
  field, write `#[keep_visibility("reason")]` on the field and
  `#[derive(turso_macros::KeepVisibility)]` on its struct. `scripts/lint/visibility.sh`
  checks this rule, and `scripts/lint/visibility.sh --fix` changes the visibilities. It does
  not check a generated file, which starts with `// @generated`.
- The fields of a struct do not follow the rule above. If the struct has methods, its fields
  are private. If the struct has no methods, its fields have the visibility of the struct.
  A method is a function in an `impl` block of the struct, also in a trait `impl` block,
  but not in one that a derive wrote. A field with `keep_visibility` is the exception.
  `scripts/lint/visibility.sh` gives a warning for a new or changed field that breaks this
  rule, and `--fix` changes the visibilities that it can.
- Before you open a pull request, run `scripts/new-definitions.sh`. For each new
  definition, search for an existing function or type that does the same job, and use it
  instead. Inline a new function that has one caller if its name does not make the
  caller easier to read.
- A comment explains why the code does something. A comment on a function or field
  describes that function or field.

## Commits and pull requests

Format the subject line as `[scope: ]summary`. Write the summary in lowercase, in the
imperative mood, with no period at the end. Example:
`core/mvcc: preserve B-tree cleanup markers in commit logs`.
In the commit body, explain why the change is needed.

Split a pull request into several commits, one commit per logical step. If the PR hasn't been reviewed by a human
yet, amend or rebase your commits to keep a clear history.

In GitHub Actions (`.github/workflows/claude.yml`) a run has a turn limit. Push work in
progress so that another run can continue it.

Topic guides are in `.claude/skills/<name>/SKILL.md`: testing, debugging, async-io-model,
transaction-correctness, mvcc, yield-injections, cdc, differential-fuzzer, memory-benchmark.

A PR description has the four sections of `.github/pull_request_template.md`: Background, Problem,
Solution and Results. Read the comment at the top of the template before you write the description. The
comment says what each section contains. Do not copy the comment into the description. When addressing
PR comments, indicate clearly in a footer that you're an agent.

Address comments from Autofixer, our review bot, and iterate with it. Often, maintainers will only
consider a PR once Autofixer is happy with it.
