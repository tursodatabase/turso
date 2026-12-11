# Lean proofs for the WAL commit core

These proofs are about `CommitCore` in `protocols/src/wal_commit.rs`. Aeneas translates the Rust code to Lean.

`Trusted/Props.lean` states these properties for each run that a shell gives valid effect results, and `Proofs/Theorems.lean` proves them:

1. `durability_order`: with `sync_full`, the core does not publish frames or the commit before a successful WAL sync.
2. `sync_failed_no_sync`: with `sync_full`, after a failed sync the core does not sync again and does not publish.
3. `err_fails`: an error result of an effect other than `Checkpoint` makes the run end with `Failed`.
4. `append_no_commit`: append mode does not call `publish_commit` and ends only with `Done Appended`.
5. `release_on_done`: with `release_locks`, a run that ends with `Done` calls `release_locks`.
6. `effect_bound`: a run emits 8 effects or fewer.

To make the Lean files again after a change to the Rust code, run `protocols/lean/extract.sh`. It needs `charon` and `aeneas` in `PATH`.

The directories of `TursoProtocols/`:

| Directory | Trusted | Who writes it | What to review |
|---|---|---|---|
| `Extracted/` | yes | `extract.sh` (Aeneas) | nothing; do not edit, run `extract.sh` again |
| `Trusted/` | yes | people | each leaf against the Rust code that it cites; `Props.lean` states the results |
| `Proofs/` | no | people or agents | nothing; Lean checks it |
| `Check.lean` | no | people | nothing per property; it finds each `Props` definition itself |
| `Search/` | no | people or agents | nothing for the proofs; `lake exe wal_search` runs the bounded search |

To check the proofs, run `lake build` in `protocols/lean`. The build fails unless each `Prop` definition in `Props.lean` has a proof that uses only `propext`, `Classical.choice` and `Quot.sound` (`Check.lean`, CI: `.github/workflows/lean-proofs.yml`).

The files in `Trusted/` cite Rust code as `path:line` or `path:start-end`. The path starts at the repository root, and each citation has its own path. `rust-cites.lock` keeps a hash of the cited lines of each citation. `cargo test -p turso_protocols --test cites` (`protocols/tests/cites.rs`, CI: `.github/workflows/rust.yml`) fails if a cited file or line does not exist, if a citation is not in the lockfile, if the lockfile has a citation that no Lean file uses, or if the cited lines changed. After a change to the Rust code, run `BLESS_CITES=1 cargo test -p turso_protocols --test cites`. It moves each citation to the lines that have the locked hash and updates the `.lean` files and the lockfile. It also adds new citations and prints their lines; read these lines before you commit. If the locked lines are not in the file, or are in the file more than one time, the test fails: read the Rust code, correct the comment and the range, and run it again. `lake build` also makes sure that the lines of each `leaf`, `@[rust]` and `(rust := ...)` citation contain its symbol.
