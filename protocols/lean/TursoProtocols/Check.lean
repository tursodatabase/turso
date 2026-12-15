import TursoProtocols.Proofs.Top
import TursoProtocols.CheckLib

/-! # The check of the top theorems of the WAL model

`lake build` runs this file. `CheckLib.lean` says what the checks are. -/

run_cmd TursoProtocols.Check.checkProps `TursoProtocols.Props
run_cmd TursoProtocols.Check.checkCites
