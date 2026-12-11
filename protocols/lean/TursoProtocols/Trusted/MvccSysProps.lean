import TursoProtocols.Trusted.MvccSysModel

/-! # The properties of the MVCC version store

`MvccCheck.lean` fails the build unless each `Prop` definition in the namespace
`TursoProtocols.MvccSysProps` has a proof that uses only `propext`,
`Classical.choice` and `Quot.sound`. Together the properties give snapshot
isolation for the histories of each key. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys

/-! ## Words of the properties

These definitions are not models of Rust code. They are outside the namespace
of the properties, because `checkProps` accepts only `Prop` definitions there. -/

namespace TursoProtocols.MvccSys

/-- The timestamp at which the write in a field took effect: a timestamp, or
the commit timestamp of the transaction that the field names. A field of a
transaction that did not commit has none. -/
def resolve (s : Sys) : Option Mvcc.Field → Option U64
  | some (.ts c) => some c
  | some (.tx w) => match (s.tx w).state with
    | .Committed c => some c
    | _ => none
  | none => none

/-- The committed version `v` is live in the snapshot at `b`: its writer
committed before `b`, and no transaction that committed before `b` deleted
it. -/
def liveAt (s : Sys) (b : U64) (v : Ver) : Prop :=
  (∃ c, resolve s v.begin = some c ∧ c < b) ∧ (∀ e, resolve s v.end = some e → b < e)

/-- The end of the lifetime of a version: the timestamp at which its delete
took effect, or `u64::MAX`. -/
def lifeEnd (s : Sys) (v : Ver) : Nat :=
  match resolve s v.end with
  | some e => e.val
  | none => U64.max

/-- `version_chain_well_formed` (core/mvcc/database/mod.rs:11205-11233), with
the IDs of committed transactions read as their commit timestamps, in a form
that compares two versions at a time: each lifetime has begin ≤ end, and two
non-empty lifetimes do not overlap. The Rust check does not know the end of a
lifetime that ends with an ID: between the commit of the deleter and its
rewrite, a newer version can commit inside that lifetime. So the Rust check
only requires that such a lifetime begins after the lifetimes before it. -/
def chainWellFormed (s : Sys) (c : List Ver) : Prop :=
  (∀ v ∈ c, ∀ b, resolve s v.begin = some b → b.val ≤ lifeEnd s v) ∧
  (∀ (i j : Nat) (vi vj : Ver) (bi bj : U64), i ≠ j → c[i]? = some vi → c[j]? = some vj →
    resolve s vi.begin = some bi → resolve s vj.begin = some bj →
    bi.val < lifeEnd s vi → bj.val < lifeEnd s vj →
    lifeEnd s vi ≤ bj.val ∨ lifeEnd s vj ≤ bi.val)

end TursoProtocols.MvccSys

namespace TursoProtocols.MvccSysProps

/-! ## Properties -/

/-- A read sees the snapshot at the begin timestamp of the reader. When the
reader committed, and did not write the key before the read: a found version is
live at the begin timestamp in each later state, and when the read found no
version, no version is live at that timestamp. After the reader commits, the
garbage collection can drop the found version, so the found version is in the
chain or in the versions that the garbage collection dropped. -/
property read_sees_snapshot (ids : List U64) (s : Sys) (x : U64) (k : Nat) (r : Option Nat)
    (c : U64)
  requires
    Reach ids s
    Ev.read x k r false ∈ s.log
    (s.tx x).state = .Committed c
  ensures
    ∀ i, r = some i → ∃ v ∈ s.chain k ++ s.dropped k, v.id = i ∧ liveAt s (s.tx x).begin v
    r = none → ∀ v ∈ s.chain k, ¬ liveAt s (s.tx x).begin v

/-- First committer wins: two transactions that wrote the same key and
committed do not overlap. One committed before the other began. -/
property first_committer_wins (ids : List U64) (s : Sys) (x y ex ey : U64) (k : Nat)
  requires
    Reach ids s
    x ≠ y
    (s.tx x).state = .Committed ex
    (s.tx y).state = .Committed ey
    k ∈ (s.tx x).ws
    k ∈ (s.tx y).ws
  ensures
    ex < (s.tx y).begin ∨ ey < (s.tx x).begin

/-- No two timestamps are equal: the begin timestamps of two transactions, a
begin and an end timestamp, and the end timestamps of two transactions. So the
`EqualTimestamps` verdicts of the cores do not occur. -/
property timestamps_unique (ids : List U64) (s : Sys) (x y : U64)
  requires
    Reach ids s
    s.pc x ≠ .init
    s.pc y ≠ .init
  ensures
    x ≠ y → (s.tx x).begin ≠ (s.tx y).begin
    ∀ e, (s.tx x).end_ts = some e → (s.tx y).begin ≠ e
    x ≠ y → ∀ e, (s.tx x).end_ts = some e → (s.tx y).end_ts ≠ some e

/-- Each chain is well formed in each state. -/
property chain_well_formed (ids : List U64) (s : Sys)
  requires
    Reach ids s
  ensures
    ∀ k, chainWellFormed s (s.chain k)

/-- The garbage collection does not drop a version that an open transaction
can see: no dropped version is live at the begin timestamp of a live
transaction that is active or preparing. -/
property gc_safe (ids : List U64) (s : Sys) (k : Nat) (v : Ver) (x : U64)
  requires
    Reach ids s
    v ∈ s.dropped k
    s.live x = true
    (s.tx x).state = .Active ∨ ∃ e, (s.tx x).state = .Preparing e
  ensures
    ¬ liveAt s (s.tx x).begin v

/-- Each transaction ID in a begin or end field of a chain has a state that a
visibility check can read: the transaction is live, or the cache of finalized
states has its entry. So the prune of the cache does not remove a state that a
chain needs. -/
property marks_resolvable (ids : List U64) (s : Sys) (k : Nat) (v : Ver) (t : U64)
  requires
    Reach ids s
    v ∈ s.chain k
    v.begin = some (.tx t) ∨ v.end = some (.tx t)
  ensures
    s.live t = true ∨ s.fin t ≠ none

/-- A speculative read does not let a commit through alone: when a committed
transaction read a version of `a` before `a` committed, `a` is committed too. -/
property speculative_commit (ids : List U64) (s : Sys) (x a : U64) (e : U64)
  requires
    Reach ids s
    s.deps x a = true
    (s.tx x).state = .Committed e
  ensures
    ∃ c, (s.tx a).state = .Committed c

/-- An exclusive transaction runs alone among the writers: when `x` held
`exclusive_tx` at its prepare and committed, each other committed transaction
with writes committed before `x` began or after `x` committed. -/
property exclusive_serial (ids : List U64) (s : Sys) (x y ex ey : U64)
  requires
    Reach ids s
    x ≠ y
    x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX
    s.exclPrep x = true
    (s.tx x).state = .Committed ex
    (s.tx y).state = .Committed ey
    (s.tx y).ws ≠ []
  ensures
    ey < (s.tx x).begin ∨ ex < ey

/-- No step panics. No transaction is at `panicked`, and the garbage
collection is not at `panicked`. So each `panic!`, failed assertion and
`Impossible` verdict of the shell and of the cores cannot occur, the
`EqualTimestamps` verdicts included. -/
property no_panic (ids : List U64) (s : Sys)
  requires
    Reach ids s
  ensures
    ∀ x, s.pc x ≠ .panicked
    s.gc ≠ .panicked

/-- The garbage collection can drop a version: 1 inserts the key 0 and
commits, 2 deletes the version of 1, inserts a new version and commits, and
then the garbage collection drops the version of 1. -/
property nonvacuous_gc
  ensures
    ∃ s, Reach [1#u64, 2#u64] s ∧ ∃ v, v ∈ s.dropped 0

/-- The assumptions are not always false. With the transactions 1 and 2 and
the key 0: 1 inserts and commits, and then 2 reads the version of 1 and
commits. In a second run 1 and 2 both insert, 1 commits, and the conflict check
of 2 finds a conflict. -/
property nonvacuous
  ensures
    ∃ s, Reach [1#u64, 2#u64] s ∧ Ev.read 2#u64 0 (some 0) false ∈ s.log ∧
      (∃ c, (s.tx 2#u64).state = .Committed c) ∧
      (∃ v ∈ s.chain 0, liveAt s (s.tx 2#u64).begin v)
    ∃ s, Reach [1#u64, 2#u64] s ∧ (∃ c, (s.tx 1#u64).state = .Committed c) ∧
      Ev.conflict 2#u64 ∈ s.log

/-- The assumptions of `exclusive_serial` are not always false: 1 takes
`exclusive_tx`, inserts the key 0 and commits, and then 2 inserts the key 1
and commits. -/
property nonvacuous_exclusive
  ensures
    ∃ s, Reach [1#u64, 2#u64] s ∧ s.exclPrep 1#u64 = true ∧
      (∃ c, (s.tx 1#u64).state = .Committed c) ∧
      (∃ c, (s.tx 2#u64).state = .Committed c) ∧ (s.tx 2#u64).ws ≠ []

end TursoProtocols.MvccSysProps
