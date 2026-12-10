import TursoProtocols.Trusted.MvccModel

/-! # The properties of the MVCC visibility core

`MvccCheck.lean` fails the build unless each `Prop` definition in the namespace
`TursoProtocols.MvccProps` has a proof that uses only `propext`,
`Classical.choice` and `Quot.sound`. A reader is the transaction with the ID
`r.tx_id` and the snapshot timestamp `r.begin_ts`. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.Mvcc

namespace TursoProtocols.MvccProps

/-- Snapshot isolation for inserts: a reader sees a row version only if the
writer of the version committed or prepares at a timestamp before the snapshot
of the reader, or the version is the uncommitted and not deleted write of the
reader itself. -/
property snapshot_read (t : Table) (r : mvcc_visibility.Reader) (rv : RowVersion)
  requires
    visibleTo t r rv
  ensures
    (∃ c, writeTs t rv.begin = some c ∧ c < r.begin_ts) ∨
      (rv.begin = some (.tx r.tx_id) ∧ stateOf t r.tx_id = some .Active ∧ rv.end = none)

/-- Snapshot isolation for deletes: a reader does not see a row version that a
transaction deleted or replaced at a timestamp before the snapshot of the
reader, or prepares to delete at such a timestamp. -/
property snapshot_delete (t : Table) (r : mvcc_visibility.Reader) (rv : RowVersion) (c : U64)
  requires
    visibleTo t r rv
    writeTs t rv.end = some c
  ensures
    r.begin_ts < c

/-- First writer wins: an active writer can update or delete a row version only
if no other transaction holds the version. The end field is unset, the writer
holds it, an aborted transaction held it, or a deletion committed it before the
snapshot of the writer. -/
property first_writer_wins (t : Table) (w : mvcc_visibility.Reader) (rv : RowVersion)
  requires
    stateOf t w.tx_id = some .Active
    conflict t w rv = ok false
  ensures
    ∀ c, writeTs t rv.end = some c → c ≤ w.begin_ts
    ∀ id, rv.end = some (.tx id) → id ≠ w.tx_id →
      stateOf t id = some .Aborted ∨ stateOf t id = some .Terminated

/-- The assumptions of the properties are not always false: a reader can see a
version that a committed transaction wrote and update it, and another writer
can conflict on a version. -/
property nonvacuous
  ensures
    ∃ t r rv, visibleTo t r rv ∧ stateOf t r.tx_id = some .Active ∧
      conflict t r rv = ok false ∧ (∃ c, writeTs t rv.begin = some c)
    ∃ t w rv, conflict t w rv = ok true

end TursoProtocols.MvccProps
