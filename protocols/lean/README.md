# Lean proofs for the protocol cores

The crate `turso_protocols` (`protocols/src`) holds the decisions of Turso protocols as pure Rust functions. `core/` calls them. Charon and Aeneas translate the crate to Lean, and the files here prove properties of models that use the translated functions.

To make the Lean files again after a change to the Rust code, run `protocols/lean/extract.sh`. It needs `charon` and `aeneas` in `PATH` (`source ~/src/aeneas-env.sh` on a machine that has them).

The directories of `TursoProtocols/`:

| Directory | Trusted | Who writes it | What to review |
|---|---|---|---|
| `Extracted/` | yes | `extract.sh` (Aeneas) | nothing; do not edit, run `extract.sh` again |
| `Trusted/` | yes | people | each model step and leaf against the Rust code that it cites; the `*Props.lean` files state the results |
| `Proofs/` | no | people or agents | nothing; Lean checks it |
| `*Check.lean` | no | people | nothing per property; it finds each `Props` definition itself |

A model in `Trusted/` must take the protocol logic from `Extracted/`. For the exclusive transaction, the Rust function `mvcc_exclusive::step` is the whole state machine, and `Trusted/MvccExclModel.lean` only schedules it and gives the environment that it reads (the map of transactions). Hand-written Lean is only for these parts (scheduling, locks, atomics, I/O), and each part cites the Rust code that it models. Each model looks at one part of the protocol only. Its module doc has a section "Scope" that says what the model leaves out and what it trusts; its proofs are true only for that part. Untrusted relations in `Proofs/` (such as `MvccExclSpec.lean`) can make the proofs easier, but a proof must show that the trusted model refines them.

To check the proofs, run `lake build` in `protocols/lean`. The build fails unless each `Prop` definition in a `*Props` namespace has a proof that uses only `propext`, `Classical.choice` and `Quot.sound` (`CheckLib.lean`, CI: `.github/workflows/lean-proofs.yml`).

The files in `Trusted/` cite Rust code as `path:line` or `path:start-end`. The path starts at the repository root, and each citation has its own path. `rust-cites.lock` keeps a hash of the cited lines of each citation. `cargo test -p turso_protocols --test cites` (`protocols/tests/cites.rs`) fails if a cited file or line does not exist, if a citation is not in the lockfile, if the lockfile has a citation that no Lean file uses, or if the cited lines changed. After a change to the Rust code, run `BLESS_CITES=1 cargo test -p turso_protocols --test cites`. It moves each citation to the lines that have the locked hash and updates the `.lean` files and the lockfile. It also adds new citations and prints their lines; read these lines before you commit. If the locked lines are not in the file, or are in the file more than one time, the test fails: read the Rust code, correct the comment and the range, and run it again. `lake build` also makes sure that the lines of each `leaf`, `@[rust]` and `(rust := ...)` citation contain its symbol.
