import TursoProtocols.Extracted.Funs

/-! # The state of MVCC

The system that the models of MVCC share: the shared state and the state of
each transaction, as the extracted Rust types give them. This file has no
steps. A model of one part of MVCC, such as `MvccExclModel.lean`, gives the
steps and says what part it looks at. -/

namespace TursoProtocols.Mvcc
open Aeneas Aeneas.Std Result turso_protocols

deriving instance DecidableEq for mvcc.Phase

/-- The system: the shared state and the transactions. -/
structure Sys where
  /-- The shared state of MVCC, as `mvcc::Shared` gives it. -/
  shared : mvcc.Shared
  /-- `tx txId` is the state of the transaction `txId`. -/
  tx : U64 → mvcc.Tx

/-- The start: no transaction began. -/
def init : Sys :=
  ⟨mvcc.INITIAL_SHARED, fun _ => mvcc.INITIAL_TX⟩

/-- The transaction `y` is in the map `txs`. -/
def Sys.inMap (s : Sys) (y : U64) : Prop :=
  (s.tx y).phase ≠ .NotStarted ∧ (s.tx y).phase ≠ .Removed

instance (s : Sys) (y : U64) : Decidable (s.inMap y) := by
  unfold Sys.inMap; infer_instance

/-- What the scan reads in the map for the entry `y`. -/
def Sys.mapEntry (s : Sys) (y : U64) : Option mvcc.TransactionState :=
  if s.inMap y then some (s.tx y).state else none

/-- `s` after a step of `txId`, when `step` gives the shared state `newShared`
and the transaction `newTx`. -/
def Sys.after (s : Sys) (txId : U64) (newShared : mvcc.Shared)
    (newTx : mvcc.Tx) : Sys where
  shared := newShared
  tx := Function.update s.tx txId newTx

end TursoProtocols.Mvcc
