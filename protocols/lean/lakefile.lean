import Lake
open Lake DSL

require aeneas from git "https://github.com/AeneasVerif/aeneas" @ "7d2dc3990a5947c7769da8ef5e16c028fc49b592" / "backends/lean"

package turso_protocols

@[default_target] lean_lib TursoProtocols where
  roots := #[`TursoProtocols.Extracted.Types, `TursoProtocols.Extracted.Funs,
    `TursoProtocols.Trusted.External, `TursoProtocols.Trusted.Dsl, `TursoProtocols.Trusted.DslTest, `TursoProtocols.Trusted.State, `TursoProtocols.Trusted.Leaves,
    `TursoProtocols.Trusted.Model, `TursoProtocols.Trusted.Props,
    `TursoProtocols.Trusted.CommitEnv, `TursoProtocols.Proofs.Steps, `TursoProtocols.Proofs.Theorems,
    `TursoProtocols.Proofs.System.RecoveryScan, `TursoProtocols.Proofs.System.Durability,
    `TursoProtocols.Proofs.System.EndToEnd, `TursoProtocols.Proofs.System.EndToEnd.Readers,
    `TursoProtocols.Proofs.System.EndToEnd.View, `TursoProtocols.Proofs.System.Witness,
    `TursoProtocols.Proofs.System.WitnessTrunc, `TursoProtocols.Proofs.System.WitnessR0,
    `TursoProtocols.Proofs.System.WitnessErr, `TursoProtocols.Proofs.System.EndToEnd.RestartComplete, `TursoProtocols.Proofs.System.EndToEnd.Cache, `TursoProtocols.Proofs.System.EndToEnd.CacheStep, `TursoProtocols.Proofs.System.EndToEnd.CacheCore, `TursoProtocols.Proofs.System.EndToEnd.CacheFind,
    `TursoProtocols.Proofs.System.WitnessRestart, `TursoProtocols.Proofs.System.WitnessSpill, `TursoProtocols.Proofs.System.WitnessSavepoint, `TursoProtocols.Proofs.System.WitnessRollback, `TursoProtocols.Proofs.System.WitnessCache, `TursoProtocols.Proofs.System.EndToEnd.Rollback,
    `TursoProtocols.Proofs.CommitRefines, `TursoProtocols.Proofs.System.EndToEnd.NoPanic,
    `TursoProtocols.Proofs.System.EndToEnd.NoPanicRd, `TursoProtocols.Proofs.System.EndToEnd.NoPanicOk, `TursoProtocols.Proofs.System.EndToEnd.NoPanicTop, `TursoProtocols.Proofs.System.EndToEnd.NoPanicNP, `TursoProtocols.Proofs.System.EndToEnd.NoPanicCk, `TursoProtocols.Proofs.System.EndToEnd.Savepoint, `TursoProtocols.Proofs.Top, `TursoProtocols.CheckLib, `TursoProtocols.Check,
    `TursoProtocols.Trusted.MvccModel, `TursoProtocols.Trusted.MvccProps,
    `TursoProtocols.Proofs.Mvcc.Theorems,
    `TursoProtocols.Trusted.MvccTxnModel, `TursoProtocols.Trusted.MvccTxnProps,
    `TursoProtocols.Proofs.Mvcc.TxnTheorems,
    `TursoProtocols.Trusted.MvccSysModel, `TursoProtocols.Trusted.MvccSysProps, `TursoProtocols.Proofs.Mvcc.SysSpec, `TursoProtocols.Proofs.Mvcc.SysInv, `TursoProtocols.Proofs.Mvcc.SysSpecEq, `TursoProtocols.Proofs.Mvcc.SysChain, `TursoProtocols.Proofs.Mvcc.SysFcw, `TursoProtocols.Proofs.Mvcc.SysRead, `TursoProtocols.Proofs.Mvcc.SysGc, `TursoProtocols.Proofs.Mvcc.SysNoPanicCore, `TursoProtocols.Proofs.Mvcc.SysNoPanic, `TursoProtocols.Proofs.Mvcc.SysTheorems, `TursoProtocols.Proofs.Mvcc.SysNoPanicScan, `TursoProtocols.Proofs.Mvcc.SysNoPanicAll,
    `TursoProtocols.Trusted.MvccDurModel, `TursoProtocols.Trusted.MvccDurProps, `TursoProtocols.Proofs.Mvcc.DurLock, `TursoProtocols.Proofs.Mvcc.DurWords, `TursoProtocols.Proofs.Mvcc.DurImage, `TursoProtocols.Proofs.Mvcc.DurInv, `TursoProtocols.Proofs.Mvcc.DurSteps, `TursoProtocols.Proofs.Mvcc.Dur, `TursoProtocols.MvccCheck]

/-- Bounded search over the system model: `lake exe wal_search [config-name-part]`. -/
lean_exe wal_search where
  root := `TursoProtocols.Search.Main
