import Lake
open Lake DSL

require aeneas from git "https://github.com/AeneasVerif/aeneas" @ "7d2dc3990a5947c7769da8ef5e16c028fc49b592" / "backends/lean"

package turso_protocols

@[default_target] lean_lib TursoProtocols where
  roots := #[`TursoProtocols.Extracted.Types, `TursoProtocols.Extracted.Funs,
    `TursoProtocols.Trusted.Dsl, `TursoProtocols.Trusted.DslTest, `TursoProtocols.CheckLib,
    `TursoProtocols.Trusted.MvccModel, `TursoProtocols.Trusted.MvccExclModel, `TursoProtocols.Trusted.MvccExclProps,
    `TursoProtocols.Proofs.MvccExclSpec, `TursoProtocols.Proofs.MvccExclBase,
    `TursoProtocols.Proofs.MvccExclSteps, `TursoProtocols.Proofs.MvccExcl, `TursoProtocols.Proofs.MvccExclRefine,
    `TursoProtocols.Proofs.MvccExclLock, `TursoProtocols.Proofs.MvccExclBusy,
    `TursoProtocols.MvccExclCheck]
