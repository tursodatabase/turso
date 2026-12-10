import TursoProtocols.Proofs.Mvcc.Theorems
import TursoProtocols.Proofs.Mvcc.TxnTheorems
import TursoProtocols.Proofs.Mvcc.SysTheorems
import TursoProtocols.Proofs.Mvcc.SysNoPanicAll
import TursoProtocols.Proofs.Mvcc.Dur
import TursoProtocols.CheckLib

/-! # The check of the top theorems of the MVCC visibility model

`lake build` runs this file. It does not import the WAL model, so the citation
check sees only the citations of the MVCC tree. `CheckLib.lean` says what the
checks are. -/

run_cmd TursoProtocols.Check.checkProps `TursoProtocols.MvccProps
run_cmd TursoProtocols.Check.checkProps `TursoProtocols.MvccTxnProps
run_cmd TursoProtocols.Check.checkProps `TursoProtocols.MvccSysProps
run_cmd TursoProtocols.Check.checkProps `TursoProtocols.MvccDurProps
run_cmd TursoProtocols.Check.checkCites
