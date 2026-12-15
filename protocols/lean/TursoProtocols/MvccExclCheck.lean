import TursoProtocols.Proofs.MvccExclRefine
import TursoProtocols.CheckLib

/-! # The check of the top theorems of the exclusive transaction model

`lake build` runs this file. `CheckLib.lean` says what the checks are. -/

run_cmd TursoProtocols.Check.checkProps `TursoProtocols.MvccExclProps
run_cmd TursoProtocols.Check.checkCites
