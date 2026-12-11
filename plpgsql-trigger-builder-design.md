# Trigger body builder: the agreed design

The user and the main session agreed on this design in a review of
tursodatabase/turso#13595 (step 2). It replaces the API that #13595 and
#13597 have today. Follow it exactly. When the code shows that a part cannot
work as written, stop and report the problem; do not invent another design.

## Work plan (three PRs, in this order)

1. **Abort-behavior PR** (new, base `main`): the `may_abort` flag of
   `ProgramBuilder` can only go up. Details in "Part 1".
2. **Step 2, tursodatabase/turso#13595** (branch
   `claude/plpgsql-02-trigger-body-builder`, rewritten on top of PR 1): the
   builder, `TriggerFactory`, compiling each body on first need. Details in
   "Part 2".
3. **Step 3, tursodatabase/turso#13597** (branch
   `claude/plpgsql-03-dialect-trigger-bodies`, rewritten on top of step 2):
   each dialect compiles the bodies of its own triggers. Details in "Part 3".

The user allows rebasing and force-pushing all these branches.

## Part 1: abort behavior (`ProgramBuilder`)

Facts on main today (read the code to confirm the line numbers):

- `ProgramBuilderFlags::new` (core/vdbe/builder.rs) starts `may_abort` at
  true. `ProgramBuilder::set_may_abort(bool)` writes it.
- `ProgramBuilder::may_abort()` returns the flag OR two monotonic marks:
  `emitted_function_call` (any `Insn::Function` or `Insn::TypeConversion`) and
  `emitted_abort` (halts that raise ABORT, `FkRestrict`, and
  `mark_may_abort()`).
- `build` decides the statement journal:
  `needs_stmt_subtransactions = txn Write && is_multi_write && may_abort()`.
- `core/translate/stmt_journal.rs`: INSERT and UPDATE call
  `set_may_abort(analysis_result)`; DELETE calls `set_may_abort(false)` when it
  cannot abort. Every other write statement keeps the default true.
- `core/translate/trigger_exec.rs` (main): before each command of a trigger
  body, the loop calls `set_may_abort(false)` (test_assign value) or
  `set_may_abort(!is_select)`, and after it ORs `may_abort()` into the body's
  flag. Then the call that fires the body marks the parent.

The design:

- "Can abort" is a fact about the whole program. A part of the program can
  only report "this code can abort". No part can say "the program cannot
  abort". So: the flag starts at false, and only reports raise it. There is
  no setter, no reset, and no default to choose.
- `mark_may_abort()` is the only way to report. Most reports need no call:
  instructions that can raise ABORT record it in `emit_insn`, as today.
- `set_may_abort` goes away, and so does the reset in the trigger loop.
- The INSERT, UPDATE and DELETE analysis in `stmt_journal.rs` only marks:
  it calls `mark_may_abort()` where it finds a case that can abort. (Moving
  each case to the code that compiles that part can come later.)
- **No journal decision may change.** Today every program where the
  INSERT/UPDATE/DELETE analysis does not run keeps `true`. So every write
  statement without that analysis must report "can abort" explicitly (for
  example at the place that dispatches statement kinds: `translate_inner`,
  and the PRAGMA path of `translate`, which does not call `translate_inner`).
  Audit the INSERT, UPDATE and DELETE paths that return before their analysis
  (virtual tables, materialized views, ...): today they keep `true`, so they
  must mark.
  A SELECT must not mark: a SELECT in a trigger body counts only its
  function calls and halts, as the trigger loop does today. A top-level
  SELECT never gets a journal, because it is read-only.
- `AbortBehavior` replaces the bool for a subprogram:

  ```rust
  /// Whether compiled code can raise an error that undoes its statement (ABORT).
  #[must_use]
  pub(crate) enum AbortBehavior {
      /// No instruction of the code can raise ABORT.
      CannotAbort,
      /// An instruction of the code can raise ABORT. A statement that writes
      /// more than one row then needs a statement journal.
      CanAbort,
  }
  ```

  The end of a subprogram gives its `AbortBehavior`, and the call that fires
  the subprogram records it in the caller (marks the caller on `CanAbort`).
  Nobody reads a bool and marks by hand. Step 2 moves this into
  `CompiledTriggerBody` and `emit_trigger_call`; in PR 1, keep it minimal but
  in the same spirit for the trigger subprograms of main.
- **Tests first.** Before the change, add tests that pin the journal decision
  of each kind of write statement: INSERT (one row, several rows, with and
  without constraints, OR IGNORE/REPLACE, UPSERT, RETURNING), UPDATE, DELETE,
  statements with triggers (bodies that can and cannot abort), foreign keys,
  and the other write statements (CREATE INDEX, ALTER TABLE, ...). Find how
  existing tests observe the decision (for example `tests/integration/stmt_journal.rs`);
  if nothing can observe it, add the smallest test-only way to read it. The
  tests must pass on main before the change and after it.

## Part 2: the builder API (step 2)

```rust
// ===== What a dialect sees (public) =====

pub trait Dialect {
    /// Writes the body of `trigger` into `builder`: the subprogram that runs
    /// each time the trigger fires for a row.
    fn compile_trigger_body(&self, trigger: &Trigger, builder: &mut TriggerBodyBuilder<'_>) -> Result<()>;
}

/// Writes the body of one trigger into a subprogram. Each `append_` call adds
/// code after the code that is already there, so the order of the calls is
/// the order in which the body runs.
pub struct TriggerBodyBuilder<'a> { /* private */ }

impl TriggerBodyBuilder<'_> {
    /// Appends `statement`, compiled as core compiles it at the top level.
    /// `NEW.c` and `OLD.c` in any part of it read the columns of the rows of
    /// the trigger. Rows that it returns are discarded. After a statement that
    /// changes rows, the body resets the count of changed rows, so that the
    /// firing statement does not count them. Fails for a statement that cannot
    /// run inside another statement, such as BEGIN or COMMIT.
    pub fn append_statement(&mut self, statement: Box<ast::Stmt>) -> Result<()>;

    /// Appends an assignment of `value` to the column `column` of the NEW row:
    /// the row that the firing statement writes. The value is converted to the
    /// type of the column, and a later read of the column, in this body or
    /// after it, reads the new value. Fails if the trigger has no NEW row that
    /// it can change (an AFTER trigger, or a DELETE trigger), or if the table
    /// has no column `column`.
    pub fn append_new_row_assignment(&mut self, column: &ast::Name, value: ast::Expr) -> Result<()>;

    /// The conflict resolution that the statements of the body take in place
    /// of their own, if any. An UPSERT that updates a row sets it.
    pub fn conflict_override(&self) -> Option<ast::ResolveType>;

    /// The attached database of the trigger, or None for a trigger in the
    /// main or the temp database.
    pub fn trigger_database(&self) -> Option<&ast::Name>;

    // Later, each one with the PL/pgSQL change that needs it (do NOT add now):
    //   append_if(condition, then, otherwise)
    //   append_return(row)                  // RETURN NEW, OLD or NULL
    //   append_raise(sqlstate, message)
    //   an operation that stores the rows of a statement in variables (INTO)
}

// ===== Inside core (pub(crate)) =====

/// A statement that fires triggers.
pub(crate) struct FiringStatement<'a> {
    pub table: &'a BTreeTable,
    pub event: FiringEvent<'a>,
    /// The conflict resolution that the statements of the bodies take, if any.
    pub conflict_override: Option<ast::ResolveType>,
}

pub(crate) enum FiringEvent<'a> {
    Insert,
    /// `set_columns` selects the `UPDATE OF` triggers.
    Update { set_columns: &'a [ast::Name] },
    Delete,
}

impl Resolver<'_> {
    /// The trigger factory of the top-level statement. The statements inside
    /// a trigger body use the same factory, because they use the same resolver.
    pub(crate) fn triggers(&mut self) -> TriggerFactory<'_>;
}

/// Makes the firing triggers of one top-level statement. It is the only code
/// that compiles a trigger body. It compiles each body the first time the
/// statement needs it, and gives back the same body after that. The bodies
/// are keyed by the trigger and the conflict override.
pub(crate) struct TriggerFactory<'r> { /* borrows the resolver, which keeps the bodies */ }

impl TriggerFactory<'_> {
    /// The triggers of `statement` that fire at `time`, each with its
    /// compiled body. A body that asks for itself while it is compiled gets
    /// safe facts: every column, and `CanAbort`.
    pub(crate) fn of(&mut self, statement: &FiringStatement<'_>, time: TriggerTime) -> Result<FiringTriggers>;
}

/// The triggers that a statement fires at one time, BEFORE or AFTER, in the
/// order in which they fire, each with its compiled body.
pub(crate) struct FiringTriggers { /* the triggers, and the combined facts */ }

impl FiringTriggers {
    /// The columns of NEW that these triggers can assign. The statement takes
    /// them as changed, like the columns of its SET clause.
    pub(crate) fn assigned_columns(&self) -> &ColumnMask;
    /// The columns of NEW and OLD that these triggers read.
    pub(crate) fn read_columns(&self) -> &RowReads;
    /// The triggers, in the order in which they fire.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &FiringTrigger>;
}

/// A trigger that a statement fires, with its compiled body. Only
/// `TriggerFactory` makes one, so a firing trigger always has a body.
#[derive(Clone)]
pub(crate) struct FiringTrigger { /* the trigger and Arc<CompiledTriggerBody> */ }

impl FiringTrigger {
    /// The WHEN condition, which the firing statement compiles itself.
    pub(crate) fn when(&self) -> Option<&ast::Expr>;
}

/// A compiled trigger body and what it does. Only `TriggerBodyBuilder::build`
/// makes one.
struct CompiledTriggerBody {
    program: Arc<PreparedProgram>,
    reads: RowReads,   // the columns of NEW and OLD that the body reads: its inputs
    writes: ColumnMask, // the columns of NEW that the body assigns: its outputs
    abort: AbortBehavior,
}

impl TriggerBodyBuilder<'_> {
    /// Ends the body. Visible only to the module of `TriggerFactory`.
    fn build(self) -> CompiledTriggerBody;
}

impl ProgramBuilder {
    /// Emits the call that fires `trigger` for the rows in `rows`, and
    /// records the `AbortBehavior` of its body in this program. This is the
    /// only way to fire a trigger.
    pub(crate) fn emit_trigger_call(&mut self, trigger: &FiringTrigger, rows: &TriggerRowRegisters);

    /// Records that code in this program can raise ABORT, for code that is
    /// not one instruction that records it itself. Nothing can undo it.
    pub(crate) fn mark_may_abort(&mut self);
}
```

Typical calls:

```rust
let before = resolver.triggers().of(&statement, TriggerTime::Before)?;
let changed = set_columns.union(before.assigned_columns());
```

Decisions behind it (do not reopen them):

- Names: `TriggerBodyBuilder` (not `TriggerBody`: it does not hold a body,
  it builds one), `append_` for every operation that adds code,
  `append_statement` (not `run`), `append_new_row_assignment` (not
  `write_new`), `build` (not `finish`), `CompiledTriggerBody`,
  `TriggerFactory` with `of`, `FiringStatement`, `FiringEvent`,
  `FiringTriggers`, `FiringTrigger`, `AbortBehavior` with `CannotAbort` and
  `CanAbort`. The user chose or accepted these names.
- `conflict_override()` and `trigger_database()` stay builder methods. (All
  identifier resolution moves to the dialects later.)
- No `BodyStatement` type and no list of statement kinds in core. Which
  statements a body can contain is a rule of each dialect (the SQLite parser
  refuses WITH before INSERT/UPDATE/DELETE and RETURNING in a trigger;
  PL/pgSQL has its own rules). Core compiles what it can compile at the top
  level. It only refuses a statement that cannot run inside another statement
  (transaction statements), with an error, not a panic.
- The rewrite of NEW and OLD into parameters must cover every expression of
  any statement, including WITH, RETURNING and subqueries. Core already has a
  read-only walker for that: `visit_stmt` in `core/util.rs`. The rewrite can
  use a mutable form of it. This removes the spec on `run`.
- The `Box` in `append_statement` stays: the compilation of nested triggers
  recurses through this call.
- One lifetime on `TriggerBodyBuilder`, not three.
- Facts of a body come only from the compiled body. A statement compiles the
  body of a trigger the first time it needs a fact about it or needs to call
  it, as SQLite does (`getRowTrigger` / `sqlite3TriggerColmask` /
  `TriggerPrg.aColmask` in `src/trigger.c`, clone at /home/user/sqlite). The
  body reads NEW and OLD by column, and the call maps those columns to the
  registers of the firing statement.
- `Dialect::columns_written_by_trigger` and the assertion that compares it
  with the assignments go away (step 3 added them; step 2 must not need them).
  INSERT, UPDATE and UPSERT take the assigned columns only from
  `FiringTriggers::assigned_columns()`.
- The check of assigned columns in CREATE TRIGGER (`validate_trigger_assignments`
  or its equivalent) is removed. Errors come from the body's compilation.
- Assignments in AFTER triggers: later (PostgreSQL changes only the function's
  copy of NEW). For now `append_new_row_assignment` fails for AFTER and DELETE
  triggers. Add a test for this.
- The bytecode snapshots in `sqlite/conformance/sqlite-sqltests/trigger-bytecode.sqltest`
  (and the 6 older snapshots with trigger subprograms) must not change. If one
  changes, explain why in the PR.
- A trigger that fires itself: the nested call reuses the body being
  compiled; check it against the tests for trigger depth and recursion.
- The stack: the compilation of nested triggers recurses through
  `TriggerFactory::of` -> dialect -> `append_statement` -> `translate_inner`.
  A chain of 300 nested triggers in a debug build must not need more stack
  than on main (`scripts/stack/min-stack.sh`, `scripts/stack/frame-sizes.sh`;
  use `#[inline(never)]` helpers and boxes as #13595 does today). CI's
  trigger-depth-limits test runs in release.
- In step 2, the loop over the commands of a trigger stays in core and uses
  the builder (with main's `Dialect::trigger_assign_function` for the
  test_assign marker). Step 3 moves the loop into the dialects.

## Part 3: step 3

- `Dialect::compile_trigger_body(&self, trigger: &Trigger, builder: &mut TriggerBodyBuilder<'_>) -> Result<()>`,
  implemented in every dialect (no default; see the rules of CLAUDE.md for
  `Dialect`).
- `Dialect::trigger_assign_function` goes away.
- SQLite dialect (`sqlite/frontend/trigger_body.rs`): converts each command
  into a statement with the SQLite rules (conflict override, database of the
  trigger) and calls `append_statement`.
- PostgreSQL dialect (`postgres/frontend/trigger_body.rs`): maps the test_assign
  marker to `append_new_row_assignment`; any other command runs as in a SQLite
  trigger (the parser of tursopg falls back to the parser of core).
- The test dialect in `tests/integration/trigger_assign.rs` follows.
- No `columns_written_by_trigger`, no assertion, no
  `write_to_unlisted_column_panics` test.

## Rules for all three PRs

- Read and follow `/home/user/turso/CLAUDE.md` (in your worktree:
  `CLAUDE.md`). Important: simple English (ASD-STE100) in comments, commit
  messages, PR descriptions and comments; specs for stated preconditions;
  assertions for impossible states; place each function below its callers;
  a bug fix comes with a test that fails without the fix.
- Commit subject: `scope: summary` in lowercase, imperative, no period. The
  body explains why. One commit per logical step. End every commit message
  with these two lines:

  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01SLcVSLJCVLdZqHzn41gJ2Y
  ```

- Never write a model name anywhere in commits, PRs or comments.
- PR description: the four sections of `.github/pull_request_template.md`
  (Background, Problem, Solution, Results; read its comment, do not copy it).
  End the description with:

  ```
  🤖 Generated with [Claude Code](https://claude.com/claude-code)

  https://claude.ai/code/session_01SLcVSLJCVLdZqHzn41gJ2Y
  ```

- Every GitHub comment ends with a line "I am an agent." and then this footer:

  ```

  ---
  _Generated by [Claude Code](https://claude.ai/code)_
  ```

- Use `gh api` (REST) only; `gh pr` and GraphQL are refused. Open PRs as
  drafts. After you open a PR, add the label `autofixer: review-requested`.
- Before you push: `cargo fmt`, `cargo clippy` on the crates you changed with
  `--all-features --all-targets -- --deny=warnings`, clippy of `turso_core`
  with specs (`RUSTFLAGS="--cfg anodized_panic --cfg anodized_discard_specs"`,
  `--target-dir target-anodized`), `scripts/lint/gen-funnel-rules.sh --check`
  and `scripts/lint/run.sh`, the trigger sqltests
  (`sqlite/conformance/sqlite-sqltests/*trigger*.sqltest`, rust backend, also
  with `--mvcc`), `cargo test -p core_tester --test integration_tests trigger`,
  and for PostgreSQL changes `make -C postgres/conformance run-embedded`.
- Disk is small (about 8 GB free). Use `CARGO_INCREMENTAL=0`, and delete
  `target/debug/incremental` when the disk is low.
- Never use bare `git stash`: other worktrees share the stash.
