import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl

/-! # The MVCC visibility shell

The core `protocols/src/mvcc_visibility.rs` decides. The shell in
`core/mvcc/database/mod.rs` reads the begin and end fields of a row version,
looks up the state of a transaction in two maps, and runs the verdict. This
file models only that shell. It does not import the WAL model. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.Mvcc

/-- The begin or end field of a row version when it is set. -/
@[rust "core/mvcc/database/mod.rs:1132-1137 TxTimestampOrID"]
inductive Field where
  | ts (t : U64)
  | tx (id : U64)

/-- A row version: its begin field and its end field. `none` is an unset field. -/
structure RowVersion where
  begin : Option Field
  «end» : Option Field

/-- The two maps of transaction states that the shell reads: the live
transactions and the cache of finalized states. `core_tx_state` copies each
state to the core without a change, so the tables hold core states. -/
@[rust "core/mvcc/database/mod.rs:4865-4868 finalized_tx_states" "core/mvcc/database/mod.rs:11863-11871 core_tx_state"]
structure Table where
  live : U64 → Option mvcc_visibility.TxState
  fin : U64 → Option mvcc_visibility.TxState

/-- The mark that the visibility checks give to the core: the state from the
live map, else from the finalized cache, else `Gone`. -/
leaf markOf (rust := "core/mvcc/database/mod.rs:11786-11805 visibility_mark")
    (t : Table) : Option Field → mvcc_visibility.Mark
  | none => .Unset
  | some (.ts c) => .Ts c
  | some (.tx id) => .Tx id <|
      match t.live id with
      | some s => .Live s
      | none => match t.fin id with
        | some s => .Finalized s
        | none => .Gone

/-- The mark that the write-write check gives to the core. `lookup_tx_state`
takes the state from the live map, else from the finalized cache, and the
shell gives both as `Live`. -/
leaf wwMarkOf (rust := "core/mvcc/database/mod.rs:11372-11397 is_write_write_conflict" "core/mvcc/database/mod.rs:11725-11733 lookup_tx_state")
    (t : Table) : Option Field → mvcc_visibility.Mark
  | none => .Unset
  | some (.ts c) => .Ts c
  | some (.tx id) => .Tx id <|
      match t.live id with
      | some s => .Live s
      | none => match t.fin id with
        | some s => .Live s
        | none => .Gone

/-- The decision of `run_verdict`. An impossible verdict panics, so the shell
reads nothing. -/
leaf grants (rust := "core/mvcc/database/mod.rs:11808-11838 run_verdict") :
    mvcc_visibility.Verdict → Bool
  | .Visible => true
  | .VisibleWithDependency _ => true
  | _ => false

/-- `is_visible_to`: the begin field lets the reader see the version, and then
the end field lets it see the version. The shell checks the end field only
after a visible begin field. -/
leaf visibleTo (rust := "core/mvcc/database/mod.rs:11547-11555 is_visible_to")
    (t : Table) (r : mvcc_visibility.Reader) (rv : RowVersion) : Prop :=
  (∃ v, mvcc_visibility.begin_visible r (markOf t rv.begin) rv.end.isNone = ok v ∧
    grants v = true) ∧
  (∃ v, mvcc_visibility.end_visible r (markOf t rv.end) = ok v ∧ grants v = true)

/-- `is_write_write_conflict`: the decision of the core on the end field. -/
leaf conflict (rust := "core/mvcc/database/mod.rs:11372-11397 is_write_write_conflict")
    (t : Table) (w : mvcc_visibility.Reader) (rv : RowVersion) : Result Bool :=
  mvcc_visibility.write_write_conflict w (wwMarkOf t rv.end)

/-! ## Words of the properties

These definitions are not models of Rust code. The properties use them. -/

/-- The state of the transaction `id`, as the shell finds it. -/
def stateOf (t : Table) (id : U64) : Option mvcc_visibility.TxState :=
  match t.live id with
  | some s => some s
  | none => t.fin id

/-- The timestamp at which the write in a field took effect or takes effect:
the commit timestamp, or the end timestamp of a transaction that prepares. -/
def writeTs (t : Table) : Option Field → Option U64
  | some (.ts c) => some c
  | some (.tx id) => match stateOf t id with
    | some (.Committed c) => some c
    | some (.Preparing c) => some c
    | _ => none
  | none => none

end TursoProtocols.Mvcc
