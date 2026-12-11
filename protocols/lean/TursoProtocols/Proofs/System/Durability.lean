import TursoProtocols.Trusted.Model
import TursoProtocols.Proofs.System.RecoveryScan
import Mathlib.Logic.Relation
import TursoProtocols.Proofs.Steps

/-! # Durability of the system model with the WAL fsync gate

`recover_shape`: when the WAL has the shape `WalShape` (committed transactions
`P`, then the frames `X` of one transaction), a crash and `recover` give
`applyTxs zeros P` or `applyTxs zeros (P ++ [F])`.

`fsync_ok_durable`: with `serialSync := true`, in every state that `succs`
reaches from `init`, a WAL fsync that reports success makes each frame below
its end durable. Not proved: that each reachable state has the shape
`WalShape` (the steps of the core and of the checkpoint). -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System

/-- The extracted `wal_sync.on_submit` refuses a WAL fsync exactly when
`sync_failed` is set. -/
@[simp] theorem syncRefused_eq (b : Bool) : syncRefused b = b := by
  cases b <;> rfl

/-- The extracted `wal_sync.on_complete` sets `sync_failed` exactly for a failed
WAL fsync. -/
@[simp] theorem syncMarks_eq (ok : Bool) : syncMarks ok = !ok := by
  cases ok <;> rfl

end TursoProtocols.System

namespace TursoProtocols.System.Durability
open TursoProtocols.System

instance : LawfulBEq FSt where
  eq_of_beq {a b} h := by cases a <;> cases b <;> first | rfl | exact absurd h (by decide)
  rfl {a} := by cases a <;> rfl

/-! ## Frame contents and the database -/

theorem applyC_append (a b : List Cnt) (d) : applyC (a ++ b) d = applyC b (applyC a d) := by
  simp [applyC, List.foldl_append]

theorem applyC_cons (x : Cnt) (l d) : applyC (x :: l) d = applyC l (d.set x.1 x.2.1) := rfl

theorem applyC_set (l : List Cnt) : ∀ (d : List Nat) (p v : Nat),
    applyC l (d.set p v) = if p ∈ l.map (·.1) then applyC l d else (applyC l d).set p v := by
  induction l with
  | nil => intro d p v; simp [applyC]
  | cons x l ih =>
    intro d p v
    rw [applyC_cons, applyC_cons]
    by_cases hx : x.1 = p
    · subst hx; simp [List.set_set]
    · rw [List.set_comm _ _ (Ne.symm hx), ih]
      simp only [List.map_cons, List.mem_cons, Ne.symm hx, false_or]

/-- A run of sets whose pages all appear in `l` has no effect under `applyC l`. -/
theorem applyC_absorb (l : List Cnt) : ∀ (a : List Cnt) (d : List Nat),
    (∀ x ∈ a, x.1 ∈ l.map (·.1)) → applyC l (applyC a d) = applyC l d := by
  intro a
  induction a with
  | nil => intro d _; rfl
  | cons x a ih =>
    intro d h
    rw [applyC_cons, ih _ (fun y hy => h y (by simp [hy])), applyC_set, if_pos (h x List.mem_cons_self)]

theorem applyC_take (l : List Cnt) (k : Nat) (d) : applyC l (applyC (l.take k) d) = applyC l d :=
  applyC_absorb l _ d fun x hx => List.mem_map_of_mem (List.mem_of_mem_take hx)

theorem applyC_take_le (l : List Cnt) {j k : Nat} (h : j ≤ k) (d) :
    applyC (l.take k) (applyC (l.take j) d) = applyC (l.take k) d := by
  have : l.take j = (l.take k).take j := by rw [List.take_take, Nat.min_eq_left h]
  rw [this, applyC_take]

/-- The frames that `writeFrames` writes for `ps` with value `v`. -/
def seg (ps : List Nat) (v : Nat) (c : Bool) : List Cnt :=
  (List.range ps.length).map fun j => (ps.getD j 0, v, c && j + 1 == ps.length)

def segS (t : Tx) : List Cnt := seg t.spill t.id false
def segC (t : Tx) : List Cnt := seg t.pages t.id true
def segs (t : Tx) : List Cnt := segS t ++ segC t
def flat (P : List Tx) : List Cnt := P.flatMap segs

theorem seg_length (ps v c) : (seg ps v c).length = ps.length := by simp [seg]

theorem applyC_seg (ps : List Nat) (v c d) :
    applyC (seg ps v c) d = ps.foldl (fun d p => d.set p v) d := by
  have : (seg ps v c).map (fun x => x.1) = ps := by
    apply List.ext_getElem <;> simp [seg]
    intro i h; simp [List.getElem?_eq_getElem h]
  rw [applyC]
  conv_rhs => rw [← this]
  rw [List.foldl_map]
  apply List.foldl_ext
  intro d x hx
  simp [seg] at hx
  obtain ⟨j, _, rfl⟩ := hx
  rfl

theorem applyC_flat (P : List Tx) : ∀ d, applyC (flat P) d = applyTxs d P := by
  induction P with
  | nil => intro d; rfl
  | cons t P ih =>
    intro d
    have : flat (t :: P) = segs t ++ flat P := by simp [flat]
    rw [this, applyC_append, ih, segs, applyC_append, segS, segC, applyC_seg, applyC_seg]
    simp [applyTxs, Tx.writes, List.foldl_append]

theorem seg_nocommit (ps v) : ∀ x ∈ seg ps v false, x.2.2 = false := by
  intro x hx; simp [seg] at hx; obtain ⟨j, _, rfl⟩ := hx; rfl

theorem seg_last (ps : List Nat) (v) (h : ps ≠ []) :
    ∃ a x, seg ps v true = a ++ [x] ∧ (∀ y ∈ a, y.2.2 = false) ∧ x.2.2 = true := by
  obtain ⟨k, hk⟩ : ∃ k, ps.length = k + 1 := ⟨ps.length - 1, by
    have := List.length_pos_of_ne_nil h; omega⟩
  refine ⟨(List.range k).map fun j => (ps.getD j 0, v, true && j + 1 == ps.length),
    (ps.getD k 0, v, true && k + 1 == ps.length), ?_, ?_, ?_⟩
  · simp only [seg, hk, List.range_succ, List.map_append, List.map_cons, List.map_nil]
  · intro y hy; simp at hy; obtain ⟨j, hj, rfl⟩ := hy; simp; omega
  · simp [hk]

/-! ## The commit cut of recovery -/

def cutC (l : List Cnt) : Nat := (l.zipIdx.filter (·.1.2.2)).foldl (fun _ x => x.2 + 1) 0

theorem foldl_last {α} (g : α → Nat) : ∀ (l : List α) (z : Nat),
    l.foldl (fun _ x => g x) z = match l.getLast? with | none => z | some x => g x := by
  intro l
  induction l with
  | nil => intro z; rfl
  | cons a l ih =>
    intro z
    simp only [List.foldl_cons, ih]
    cases l with
    | nil => simp
    | cons b l => simp [List.getLast?_cons]

theorem cutC_append_nocommit (a b : List Cnt) (h : ∀ x ∈ b, x.2.2 = false) :
    cutC (a ++ b) = cutC a := by
  have : (b.zipIdx (0 + a.length)).filter (·.1.2.2) = [] := by
    rw [List.filter_eq_nil_iff]
    intro y hy
    have := List.fst_mem_of_mem_zipIdx hy
    simp [h _ this]
  simp only [cutC, List.zipIdx_append, List.filter_append, List.foldl_append]
  rw [this]; rfl

theorem cutC_commit_last (a : List Cnt) (x : Cnt) (hx : x.2.2 = true) :
    cutC (a ++ [x]) = a.length + 1 := by
  simp only [cutC, List.zipIdx_append, List.filter_append, List.foldl_append]
  simp [List.zipIdx, hx]

/-- A list whose last element is a commit, or the empty list. -/
def endsCommit (l : List Cnt) : Prop := l = [] ∨ ∃ a x, l = a ++ [x] ∧ x.2.2 = true

theorem cutC_ends (l : List Cnt) (h : endsCommit l) : cutC l = l.length := by
  rcases h with rfl | ⟨a, x, rfl, hx⟩
  · rfl
  · rw [cutC_commit_last _ _ hx]; simp

theorem endsCommit_segs (t : Tx) (h : t.pages ≠ []) : endsCommit (segs t) := by
  obtain ⟨a, x, he, _, hx⟩ := seg_last t.pages t.id h
  exact .inr ⟨segS t ++ a, x, by simp [segs, segC, he], hx⟩

theorem endsCommit_append (a b : List Cnt) (hb : b ≠ []) (h : endsCommit b) : endsCommit (a ++ b) := by
  rcases h with rfl | ⟨c, x, rfl, hx⟩
  · exact absurd rfl hb
  · exact .inr ⟨a ++ c, x, by simp, hx⟩

theorem endsCommit_flat (P : List Tx) (h : ∀ t ∈ P, t.pages ≠ []) : endsCommit (flat P) := by
  induction P using List.reverseRecOn with
  | nil => exact .inl rfl
  | append_singleton P t _ =>
    have ht := h t (by simp)
    simp only [flat, List.flatMap_append, List.flatMap_cons, List.flatMap_nil, List.append_nil]
    apply endsCommit_append _ _ (by simp [segs, segC, seg, ht]) (endsCommit_segs t ht)

/-- The take of `segs t` before its end has no commit frame. -/
theorem segs_take_nocommit (t : Tx) (h : t.pages ≠ []) (k : Nat) (hk : k < (segs t).length) :
    ∀ x ∈ (segs t).take k, x.2.2 = false := by
  obtain ⟨a, x, he, ha, _⟩ := seg_last t.pages t.id h
  have hs : segs t = (segS t ++ a) ++ [x] := by simp [segs, segC, he]
  rw [hs] at hk ⊢
  simp only [List.length_append, List.length_singleton] at hk
  rw [List.take_append_of_le_length (by simp only [List.length_append]; omega)]
  intro y hy
  have := List.mem_of_mem_take hy
  simp only [List.mem_append] at this
  rcases this with hy | hy
  · exact seg_nocommit _ _ _ hy
  · exact ha _ hy

/-! ## The chain of recovery -/

/-- The longest prefix of durable frames of `w` whose `prev` chain matches, when
the frame before `w` has `seq = p`: the frames that pass the checksum leaf
`verdicts` before the first one that fails. -/
def recoverValid : List Frame → Nat → List Frame
  | [], _ => []
  | f :: fs, prev => if f.st == .durable && f.prev == prev then f :: recoverValid fs f.seq else []

def lastSeq (p : Nat) (l : List Frame) : Nat := (l.getLast?.map (·.seq)).getD p

/-- The `prev` chain of `l` matches when the frame before `l` has `seq = p`. -/
def linked : Nat → List Frame → Prop
  | _, [] => True
  | p, f :: fs => f.prev = p ∧ linked f.seq fs

theorem lastSeq_cons (p : Nat) (f : Frame) (l) : lastSeq p (f :: l) = lastSeq f.seq l := by
  cases l with
  | nil => simp [lastSeq]
  | cons g l => simp [lastSeq, List.getLast?_cons]

theorem linked_append : ∀ (p : Nat) (a b : List Frame),
    linked p (a ++ b) ↔ linked p a ∧ linked (lastSeq p a) b := by
  intro p a
  induction a generalizing p with
  | nil => intro b; simp [linked, lastSeq]
  | cons f a ih => intro b; simp [linked, ih, lastSeq_cons, and_assoc]

theorem valid_append : ∀ (p : Nat) (a b : List Frame), linked p a → (∀ f ∈ a, f.st = .durable) →
    recoverValid (a ++ b) p = a ++ recoverValid b (lastSeq p a) := by
  intro p a
  induction a generalizing p with
  | nil => intro b _ _; simp [lastSeq]
  | cons f a ih =>
    intro b hl hd
    simp only [linked] at hl
    simp only [List.cons_append, recoverValid, hd f (by simp), hl.1, lastSeq_cons]
    simp [ih _ b hl.2 (fun g hg => hd g (by simp [hg]))]

theorem valid_prefix : ∀ (w : List Frame) (p : Nat), recoverValid w p <+: w := by
  intro w
  induction w with
  | nil => intro p; simp [recoverValid]
  | cons f w ih =>
    intro p
    simp only [recoverValid]
    split
    · exact List.prefix_cons_inj f |>.mpr (ih _)
    · exact List.nil_prefix

theorem valid_break : ∀ (p : Nat) (a : List Frame) (g : Frame) (b : List Frame),
    g.prev ≠ lastSeq p a → (recoverValid (a ++ g :: b) p).length ≤ a.length := by
  intro p a
  induction a generalizing p with
  | nil => intro g b hg; simp [recoverValid, lastSeq] at hg ⊢; intro _ h; exact absurd h hg
  | cons f a ih =>
    intro g b hg
    rw [lastSeq_cons] at hg
    simp only [List.cons_append, recoverValid]
    split
    · simpa using ih _ g b hg
    · simp

/-! ## Static recovery lemma -/

/-- The WAL part of the invariant that recovery needs. `P` are the published
transactions, `X` the frames after them that the chain still links. -/
structure WalShape (w : List Frame) (M L : Nat) (P : List Tx) (X : List Cnt) : Prop where
  shape : (w.take L).map cnt = flat P ++ X
  lenP : (flat P).length = M
  lenX : M + X.length = L
  le : L ≤ w.length
  link : linked 0 (w.take L)
  brk : ∀ g b, w.drop L = g :: b → g.prev ≠ lastSeq 0 (w.take L)
  dur : ∀ f ∈ w.take M, f.st = .durable

/-- The commit cut of `l` from frame number `n` with the last commit `c`. -/
def cutFrom : List Cnt → Nat → Nat → Nat
  | [], _, c => c
  | x :: xs, n, c => cutFrom xs (n + 1) (if x.2.2 then n else c)

theorem cutC_cutFrom : ∀ (l : List Cnt) (k z : Nat),
    ((l.zipIdx k).filter (·.1.2.2)).foldl (fun _ x => x.2 + 1) z = cutFrom l (k + 1) z := by
  intro l
  induction l with
  | nil => intro k z; rfl
  | cons x xs ih =>
    intro k z
    by_cases h : x.2.2 = true <;> simp [h, ih, cutFrom]

theorem cutFrom_le : ∀ (l : List Cnt) (n c : Nat), c + 1 ≤ n → cutFrom l n c + 1 ≤ n + l.length := by
  intro l
  induction l with
  | nil => intro n c h; simpa [cutFrom] using h
  | cons x xs ih =>
    intro n c h
    have := ih (n + 1) (if x.2.2 then n else c) (by split <;> omega)
    simp only [cutFrom, List.length_cons]; omega

theorem verdict_page (n : Nat) : u32 (min (n + 1) 4294967295) ≠ 0#u32 := by
  intro h
  have h2 : (BitVec.ofNat 32 (min (n + 1) 4294967295)).toNat = 0 :=
    congrArg (fun x : Std.U32 => x.bv.toNat) h
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)] at h2
  omega

theorem verdicts_length : ∀ (w : List Frame) (p : Nat), (verdicts w p).length = w.length := by
  intro w
  induction w with
  | nil => intro p; rfl
  | cons f w ih => intro p; simp [verdicts, ih]

theorem scanNat_verdicts : ∀ (w : List Frame) (p n c : Nat),
    RecoveryScan.scanNat (verdicts w p) n c = cutFrom ((recoverValid w p).map cnt) n c := by
  intro w
  induction w with
  | nil => intro p n c; rfl
  | cons f w ih =>
    intro p n c
    by_cases hv : (f.st == .durable && f.prev == p) = true
    · cases hc : f.commit <;>
        simp [verdicts, recoverValid, RecoveryScan.scanNat, verdict_page, hv, hc, ih, cutFrom, cnt]
    · simp only [Bool.not_eq_true] at hv
      simp [verdicts, recoverValid, RecoveryScan.scanNat, verdict_page, hv, cutFrom]

theorem usize_max_ge : 2^32 - 1 ≤ Usize.max := by
  rcases Usize.bounds_eq with h | h <;> rw [h] <;> simp [U32.max_eq, U64.max_eq]

/-- On a WAL of fewer than 2^32 frames, recovery with the extracted scan applies
the valid prefix cut at its last commit frame. -/
theorem recover_eq (s : Sys) (hb : s.wal.length < 2^32) : recover s =
    applyC (((recoverValid s.wal 0).map cnt).take (cutC ((recoverValid s.wal 0).map cnt))) s.dbDur := by
  have hl := verdicts_length s.wal 0
  have hmax : (verdicts s.wal 0).length ≤ Usize.max := by have := usize_max_ge; omega
  obtain ⟨m, hm, hmv⟩ := RecoveryScan.scan_val _ hmax (by omega)
  simp only [recover]
  simp only [hmax, ↓reduceDIte, hm, Result.match.ok]
  have hcut : m.val = cutC ((recoverValid s.wal 0).map cnt) := by
    rw [hmv, scanNat_verdicts, cutC, cutC_cutFrom]
  have hk := cutFrom_le ((recoverValid s.wal 0).map cnt) 1 0 (by omega)
  rw [← cutC_cutFrom, ← cutC] at hk
  have htk : s.wal.take (cutC ((recoverValid s.wal 0).map cnt)) =
      (recoverValid s.wal 0).take (cutC ((recoverValid s.wal 0).map cnt)) := by
    obtain ⟨t, ht⟩ := valid_prefix s.wal 0
    generalize recoverValid s.wal 0 = v at ht hk ⊢
    rw [← ht, List.take_append_of_le_length (by simp at hk; omega)]
  rw [hcut, htk]
  simp only [applyC, ← List.map_take, List.foldl_map, cnt]

theorem flat_snoc (P : List Tx) (F : Tx) : flat (P ++ [F]) = flat P ++ segs F := by simp [flat]

theorem recover_shape (s : Sys) (M L : Nat) (P : List Tx) (X : List Cnt)
    (h : WalShape s.wal M L P X) (hP : ∀ t ∈ P, t.pages ≠ [])
    (hX : (∀ x ∈ X, x.2.2 = false) ∨ ∃ F, X = segs F ∧ F.pages ≠ [])
    (nb : Nat) (hnb : nb ≤ M) (z : List Nat) (hdb : s.dbDur = applyC ((s.wal.map cnt).take nb) z)
    (hb : s.wal.length < 2^32) :
    recover s = applyTxs z P ∨ ∃ F, X = segs F ∧ recover s = applyTxs z (P ++ [F]) := by
  rw [recover_eq s hb, hdb]
  have hML : M ≤ L := by have := h.lenX; omega
  have eL : s.wal.take L = s.wal.take M ++ (s.wal.take L).drop M := by
    conv_lhs => rw [← List.take_append_drop M (s.wal.take L)]
    rw [List.take_take, Nat.min_eq_left hML]
  have hlink := h.link
  rw [eL, linked_append] at hlink
  have hv := valid_append 0 (s.wal.take M) (s.wal.drop M) hlink.1 h.dur
  rw [List.take_append_drop] at hv
  have hge : M ≤ (recoverValid s.wal 0).length := by
    rw [hv]; simp; have := h.le; omega
  have hle : (recoverValid s.wal 0).length ≤ L := by
    by_cases hL : L < s.wal.length
    · have e := List.take_append_drop L s.wal
      rw [List.drop_eq_getElem_cons hL] at e
      have hb := valid_break 0 (s.wal.take L) s.wal[L] (s.wal.drop (L + 1)) (h.brk _ _ (List.drop_eq_getElem_cons hL))
      rw [e] at hb
      simpa [Nat.min_eq_left (Nat.le_of_lt hL)] using hb
    · have := (valid_prefix s.wal 0).length_le; have := h.le; omega
  have hpre : recoverValid s.wal 0 = s.wal.take (recoverValid s.wal 0).length :=
    List.prefix_iff_eq_take.mp (valid_prefix s.wal 0)
  generalize hvv : (recoverValid s.wal 0).length = v at hpre hge hle
  obtain ⟨k, rfl⟩ : ∃ k, v = M + k := ⟨v - M, by omega⟩
  have hW : (s.wal.map cnt).take L = flat P ++ X := by rw [← List.map_take]; exact h.shape
  have hpm : (recoverValid s.wal 0).map cnt = flat P ++ X.take k := by
    rw [hpre, List.map_take, ← Nat.min_eq_left hle, ← List.take_take, hW, List.take_append,
      List.take_of_length_le (by rw [h.lenP]; omega), h.lenP, Nat.add_sub_cancel_left]
  have hWM : (s.wal.map cnt).take M = flat P := by
    rw [← Nat.min_eq_left hML, ← List.take_take, hW, List.take_left' h.lenP]
  rw [hpm]
  have hfl := endsCommit_flat P hP
  by_cases hnc : ∀ x ∈ X.take k, x.2.2 = false
  · left
    rw [cutC_append_nocommit _ _ hnc, cutC_ends _ hfl, List.take_left' rfl]
    rw [← Nat.min_eq_left hnb, ← List.take_take, hWM, applyC_take, applyC_flat]
  · rcases hX with hX | ⟨F, rfl, hF⟩
    · exact absurd (fun x hx => hX x (List.mem_of_mem_take hx)) hnc
    · right
      refine ⟨F, rfl, ?_⟩
      have hk : k = (segs F).length := by
        have := h.lenX
        by_contra hne
        exact hnc (segs_take_nocommit F hF k (by omega))
      rw [hk, List.take_length, ← flat_snoc, cutC_ends _ (endsCommit_flat _ (by
        intro t ht; simp at ht; rcases ht with ht | rfl; exact hP t ht; exact hF)),
        List.take_length, flat_snoc, ← hW,
        ← Nat.min_eq_left (show nb ≤ L by omega), ← List.take_take, applyC_take, hW, ← flat_snoc,
        applyC_flat]

/-- `s'` keeps the WAL, the in-flight fsyncs and the pending kernel error of
`s`, and keeps `sync_failed` when it is set. -/
def Keeps (s s' : Sys) : Prop :=
  s'.wal = s.wal ∧ s'.ops = s.ops ∧ s'.errPending = s.errPending ∧
    (s.syncFailed = true → s'.syncFailed = true)

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq
  Sys.updConn Keeps

theorem step_once_keeps {c : CommitCore} {s : Sys} {o c' s'}
    (h : CommitCore.step_once System.inst c s = ok (o, c', s')) : Keeps s s' := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp_all

/-- Some frame of the WAL is lost: a crash now loses it. -/
def Lost (s : Sys) : Prop := ∃ f ∈ s.wal, f.st = .lost

/-- The gate invariant: when a frame is lost, a WAL fsync must report an error.
Either `sync_failed` is set, or the kernel holds the error, or an in-flight
fsync carries it. -/
def GateInv (s : Sys) : Prop :=
  Lost s → s.syncFailed = true ∨ s.errPending = true ∨ ∃ op ∈ s.ops, op.res = some false

/-- `s'` loses no frame that `s` keeps, keeps the kernel error, keeps
`sync_failed` when it is set, and keeps each in-flight fsync. -/
def Mono (s s' : Sys) : Prop :=
  (Lost s' → Lost s) ∧ s'.errPending = s.errPending ∧
    (s.syncFailed = true → s'.syncFailed = true) ∧ ∀ op ∈ s.ops, op ∈ s'.ops

theorem Mono.refl (s : Sys) : Mono s s := ⟨id, rfl, id, fun _ h => h⟩

theorem Mono.trans {a b c : Sys} (h1 : Mono a b) (h2 : Mono b c) : Mono a c :=
  ⟨h1.1 ∘ h2.1, h2.2.1.trans h1.2.1, h2.2.2.1 ∘ h1.2.2.1, fun op h => h2.2.2.2 op (h1.2.2.2 op h)⟩

theorem Mono.gate {s s' : Sys} (h : Mono s s') (hg : GateInv s) : GateInv s' := by
  intro hl
  rcases hg (h.1 hl) with h1 | h1 | ⟨op, hop, h1⟩
  · exact Or.inl (h.2.2.1 h1)
  · exact Or.inr (Or.inl (h.2.1.trans h1))
  · exact Or.inr (Or.inr ⟨op, h.2.2.2 op hop, h1⟩)

theorem Keeps.mono {s s' : Sys} (h : Keeps s s') : Mono s s' := by
  obtain ⟨h1, h2, h3, h4⟩ := h
  exact ⟨by simp [Lost, h1], h3, h4, by simp [h2]⟩

theorem updConn_mono (s : Sys) (i f) : Mono s (s.updConn i f) := Mono.refl s

theorem ckptEnd_mono (s : Sys) (i ret ok) : Mono s (ckptEnd s i ret ok) := Mono.refl s

/-- `rollbackCache` changes only the frame cache. -/
theorem rollbackCache_eq (s : Sys) (m : Nat) : rollbackCache s m =
    { s with cache := (rollbackCache s m).cache, cacheHw := (rollbackCache s m).cacheHw } := by
  unfold rollbackCache; split <;> rfl

theorem rollbackTx_eq (s : Sys) (i : Nat) (msg : String) : rollbackTx s i msg =
    (.core i msg,
      { s with writer := none, cache := (rollbackCache s s.maxFrame.val).cache,
               cacheHw := (rollbackCache s s.maxFrame.val).cacheHw }.updConn i fun k =>
      { k with job := .idle, script := k.script.drop 1, localMax := s.maxFrame }) := by
  have h : rollbackTx s i msg = (.core i msg, { rollbackCache s s.maxFrame.val with writer := none }.updConn i
      fun k => { k with job := .idle, script := k.script.drop 1, localMax := s.maxFrame }) := by
    simp [rollbackTx, wal_rollback.plan]
  rw [h, rollbackCache_eq s s.maxFrame.val]

/-- `rollbackSavepoint` changes only the connections and the frame cache. -/
theorem rollbackSavepoint_frame (s : Sys) (i : Nat) (tx : Tx) (sv : Std.U64 × Std.U32) :
    ∃ cs ca ch, (rollbackSavepoint s i tx sv).2 = { s with conns := cs, cache := ca, cacheHw := ch } := by
  unfold rollbackSavepoint
  split
  · exact ⟨s.conns, s.cache, s.cacheHw, rfl⟩
  · split
    · rw [rollbackCache_eq]; exact ⟨_, _, _, rfl⟩
    · exact ⟨s.conns, s.cache, s.cacheHw, rfl⟩

@[simp] theorem rollbackSavepoint_rdrs (s : Sys) (i tx sv) : (rollbackSavepoint s i tx sv).2.rdrs = s.rdrs := by
  obtain ⟨_, _, _, e⟩ := rollbackSavepoint_frame s i tx sv; rw [e]

@[simp] theorem rollbackSavepoint_dbDur (s : Sys) (i tx sv) : (rollbackSavepoint s i tx sv).2.dbDur = s.dbDur := by
  obtain ⟨_, _, _, e⟩ := rollbackSavepoint_frame s i tx sv; rw [e]

@[simp] theorem rollbackSavepoint_dbVol (s : Sys) (i tx sv) : (rollbackSavepoint s i tx sv).2.dbVol = s.dbVol := by
  obtain ⟨_, _, _, e⟩ := rollbackSavepoint_frame s i tx sv; rw [e]

@[simp] theorem rollbackSavepoint_nbackfill (s : Sys) (i tx sv) :
    (rollbackSavepoint s i tx sv).2.nbackfill = s.nbackfill := by
  obtain ⟨_, _, _, e⟩ := rollbackSavepoint_frame s i tx sv; rw [e]

/-- The frames that a `WriteFrames` effect adds to the cache change only the cache. -/
theorem cacheFold_eq (pages : List Nat) (a : Nat) (l : List Nat) (s : Sys) :
    ∃ c h, l.foldl (fun s j => cacheFrame s (pages.getD j 0) (a + j)) s =
      { s with cache := c, cacheHw := h } := by
  induction l generalizing s with
  | nil => exact ⟨s.cache, s.cacheHw, rfl⟩
  | cons j l ih =>
    obtain ⟨c, h, e⟩ := ih (cacheFrame s (pages.getD j 0) (a + j))
    exact ⟨c, h, by rw [List.foldl_cons, e]; rfl⟩

/-- A fold of `cacheFrame` leaves every field but the cache as it was. -/
theorem cacheFold_proj {α : Type} (f : Sys → α) (hf : ∀ s c h, f { s with cache := c, cacheHw := h } = f s)
    (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    f (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s) = f s := by
  induction l generalizing s with
  | nil => rfl
  | cons j l ih => rw [List.foldl_cons, ih]; exact hf s _ _

@[simp] theorem cacheFold_conns (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).conns = s.conns :=
  cacheFold_proj Sys.conns (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_wal (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).wal = s.wal :=
  cacheFold_proj Sys.wal (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_seq (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).seq = s.seq :=
  cacheFold_proj Sys.seq (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_ops (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).ops = s.ops :=
  cacheFold_proj Sys.ops (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_errPending (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).errPending = s.errPending :=
  cacheFold_proj Sys.errPending (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_errs (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).errs = s.errs :=
  cacheFold_proj Sys.errs (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_dbDur (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).dbDur = s.dbDur :=
  cacheFold_proj Sys.dbDur (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_dbVol (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).dbVol = s.dbVol :=
  cacheFold_proj Sys.dbVol (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_maxFrame (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).maxFrame = s.maxFrame :=
  cacheFold_proj Sys.maxFrame (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_nbackfill (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).nbackfill = s.nbackfill :=
  cacheFold_proj Sys.nbackfill (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_syncFailed (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).syncFailed = s.syncFailed :=
  cacheFold_proj Sys.syncFailed (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_writer (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).writer = s.writer :=
  cacheFold_proj Sys.writer (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_ckptLock (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).ckptLock = s.ckptLock :=
  cacheFold_proj Sys.ckptLock (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_ckW (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).ckW = s.ckW :=
  cacheFold_proj Sys.ckW (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_marks (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).marks = s.marks :=
  cacheFold_proj Sys.marks (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_slotW (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).slotW = s.slotW :=
  cacheFold_proj Sys.slotW (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_ckpts (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).ckpts = s.ckpts :=
  cacheFold_proj Sys.ckpts (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_cur (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).cur = s.cur :=
  cacheFold_proj Sys.cur (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_written (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).written = s.written :=
  cacheFold_proj Sys.written (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_acked (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).acked = s.acked :=
  cacheFold_proj Sys.acked (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_slotR (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).slotR = s.slotR :=
  cacheFold_proj Sys.slotR (fun _ _ _ => rfl) pg a l s
@[simp] theorem cacheFold_rdrs (pg : Nat → Nat) (a : Nat) (l : List Nat) (s : Sys) :
    (l.foldl (fun s j => cacheFrame s (pg j) (a + j)) s).rdrs = s.rdrs :=
  cacheFold_proj Sys.rdrs (fun _ _ _ => rfl) pg a l s

@[simp] theorem rollbackCache_cache (s : Sys) (m : Nat) :
    (rollbackCache s m).cache = if s.cacheHw ≤ m then s.cache else s.cache.filter (·.2 ≤ m) := by
  unfold rollbackCache; split <;> simp_all

@[simp] theorem rollbackCache_cacheHw (s : Sys) (m : Nat) :
    (rollbackCache s m).cacheHw = if s.cacheHw ≤ m then s.cacheHw else m := by
  unfold rollbackCache; split <;> simp_all

/-- The frame cache after a `WriteFrames` effect adds the frames `pages` from position `a`. -/
def cacheFrames (s : Sys) (a : Nat) (pages : List Nat) : Sys :=
  (List.range pages.length).foldl (fun s j => cacheFrame s (pages.getD j 0) (a + j)) s

theorem cacheFrames_eq (s : Sys) (a : Nat) (pages : List Nat) : cacheFrames s a pages =
    { s with cache := (cacheFrames s a pages).cache, cacheHw := (cacheFrames s a pages).cacheHw } := by
  obtain ⟨c, h, e⟩ := cacheFold_eq pages a (List.range pages.length) s
  unfold cacheFrames; rw [e]

theorem rollbackTx_mono (s : Sys) (i msg) : Mono s (rollbackTx s i msg).2 := by
  rw [rollbackTx_eq]; exact Mono.refl s

theorem rollbackSavepoint_mono (s : Sys) (i tx sv) : Mono s (rollbackSavepoint s i tx sv).2 := by
  unfold rollbackSavepoint
  split
  · exact Mono.refl s
  · split
    · dsimp only; rw [rollbackCache_eq]; exact Mono.refl s
    · exact Mono.refl s

theorem writeFrames_mono (s : Sys) (first pages v commit) :
    Mono s (writeFrames s first pages v commit) := by
  unfold writeFrames
  suffices ∀ (l : List Nat) (t : Sys), (∀ f ∈ t.wal, f.st = .volatile ∨ f ∈ s.wal) →
      t.ops = s.ops → t.errPending = s.errPending → t.syncFailed = s.syncFailed →
      Mono s (l.foldl (fun s j =>
        let pos := first + j
        let prev := if pos ≤ 1 then 0 else (s.wal.getD (pos - 2) writeFrames.default).seq
        let f : Frame := { page := pages.getD j 0, val := v, commit := commit && j + 1 == pages.length,
                           seq := s.seq + 1, prev, st := .volatile }
        let wal := if pos - 1 < s.wal.length then s.wal.set (pos - 1) f else s.wal ++ [f]
        { s with wal, seq := s.seq + 1 }) t) from
    this _ s (fun f h => Or.inr h) rfl rfl rfl
  intro l
  induction l with
  | nil =>
    intro t hw ho he hs
    refine ⟨?_, he, fun h => hs ▸ h, by simp [ho]⟩
    rintro ⟨f, hf, hl⟩
    rcases hw f hf with h | h
    · simp [h] at hl
    · exact ⟨f, h, hl⟩
  | cons j l ih =>
    intro t hw ho he hs
    rw [List.foldl_cons]
    refine ih _ ?_ ho he hs
    intro f hf
    simp only at hf
    split at hf
    · rcases List.mem_or_eq_of_mem_set hf with h | h
      · exact hw f h
      · exact Or.inl (h ▸ rfl)
    · rcases List.mem_append.1 hf with h | h
      · exact hw f h
      · simp at h; exact Or.inl (h ▸ rfl)

theorem submitSync_mono {s s' : Sys} {i} (h : submitSync s i = some s') : Mono s s' := by
  unfold submitSync at h
  split at h
  · simp at h
  · simp at h; subst h; exact ⟨by simp [Lost], rfl, id, fun op h => List.mem_append_left _ h⟩

theorem ckptStart_mono (s : Sys) (i m ret) : Mono s (ckptStart s i m ret) := Mono.refl s

theorem setCk_mono (s : Sys) (k : CkSh) : Mono s (s.setCk k) := Mono.refl s

theorem wckEffect_mono (s : Sys) (i c ret e) : Mono s (wckEffect s i c ret e) := by
  unfold wckEffect
  cases e with
  | PrepareBackfill => exact Mono.refl s
  | SyncWal =>
    dsimp only
    split
    · exact Mono.refl s
    · rename_i h; exact (submitSync_mono h).trans (Mono.refl _)
  | Backfill => exact Mono.refl s

theorem wipe_mono (s t : Sys) (h1 : t.wal = []) (h2 : t.errPending = s.errPending)
    (h3 : t.syncFailed = s.syncFailed) (h4 : t.ops = s.ops) : Mono s t :=
  ⟨by simp [Lost, h1], h2, fun h => h3 ▸ h, by simp [h4]⟩

theorem wckStep_mono (o : Opts) (s : Sys) (i c ret) : Mono s (wckStep o s i c ret).2 := by
  unfold wckStep
  split
  · exact Mono.refl s
  · exact (setCk_mono s _).trans (wckEffect_mono _ _ _ _ _)
  · dsimp only
    repeat' split
    all_goals first | exact Mono.refl s | exact wipe_mono _ _ rfl rfl rfl rfl
  · exact Mono.refl s
  · exact Mono.refl s

theorem pckStep_mono (s : Sys) (i c ret) : ∀ x ∈ pckStep s i c ret, Mono s x.2 := by
  intro x hx
  unfold pckStep at hx
  split at hx
  · simp at hx; subst hx; exact Mono.refl s
  · simp only [List.mem_append, List.mem_singleton] at hx
    rcases hx with hx | hx
    · subst hx; exact Mono.refl s
    · split at hx
      · obtain ⟨m, -, rfl⟩ := List.mem_map.1 hx; exact Mono.refl s
      · simp at hx
  · split at hx
    · simp only [List.mem_append, List.mem_singleton] at hx
      rcases hx with rfl | rfl
      · exact ⟨id, rfl, id, fun _ h => h⟩
      · exact wipe_mono _ _ rfl rfl rfl rfl
    · simp only [List.mem_append, List.mem_singleton] at hx
      rcases hx with hx | hx
      · subst hx; exact wipe_mono _ _ rfl rfl rfl rfl
      · split at hx
        · simp only [List.mem_append, List.mem_singleton] at hx
          rcases hx with rfl | rfl
          · exact ⟨id, rfl, fun _ => rfl, fun _ h => h⟩
          · exact ⟨fun ⟨_, hf, _⟩ => by simp [ckptEnd, Sys.setCk, Sys.updConn] at hf, rfl,
              fun _ => rfl, fun _ h => h⟩
        · simp at hx
  · simp at hx; subst hx; exact Mono.refl s
  · simp at hx; subst hx; exact Mono.refl s
  · simp at hx; subst hx; exact Mono.refl s
  · simp at hx; subst hx; exact Mono.refl s

theorem effect_mono (s : Sys) (i tx sp c e) : Mono s (effect s i tx sp c e) := by
  unfold effect
  cases e with
  | WriteFrames r _ =>
    dsimp only
    generalize (if sp then (if (s.conn i).svp.isSome then tx.undone else tx.spill) else tx.pages) = P
    obtain ⟨c0, h0, e⟩ := cacheFold_eq P r.first.bv.toNat (List.range P.length)
      (writeFrames s r.first.bv.toNat P tx.id (!sp))
    rw [e]
    refine (writeFrames_mono s r.first.bv.toNat P tx.id (!sp)).trans ?_
    split <;> refine ⟨?_, ?_, ?_, ?_⟩ <;> simp_all [Lost, Sys.updConn]
  | SyncWal =>
    dsimp only
    split
    · exact Mono.refl s
    · rename_i h; exact (submitSync_mono h).trans (Mono.refl _)
  | Checkpoint => exact ckptStart_mono s i _ _
  | _ => exact Mono.refl s

theorem coreStep_mono (o : Opts) (s : Sys) (i tx sp c) : Mono s (coreStep o s i tx sp c).2 := by
  unfold coreStep
  have hk : ∀ {o c' s'}, CommitCore.step_once System.inst c { s with cur := i } = ok (o, c', s') →
      Mono s s' := fun h => (step_once_keeps h).mono
  split
  · rename_i h; exact (hk (Result.match.isOk.1 h)).trans (Mono.refl _)
  · rename_i h; exact (hk (Result.match.isOk.1 h)).trans (effect_mono _ _ _ _ _ _)
  · rename_i h
    split
    · split
      · exact (hk (Result.match.isOk.1 h)).trans (rollbackSavepoint_mono _ _ _ _)
      · split
        · exact (hk (Result.match.isOk.1 h)).trans (rollbackTx_mono _ _ _)
        · split
          · exact (hk (Result.match.isOk.1 h)).trans (Mono.refl _)
          · exact (hk (Result.match.isOk.1 h)).trans (Mono.refl _)
    · exact (hk (Result.match.isOk.1 h)).trans ⟨by simp [Lost], rfl, id, by simp⟩
  · rename_i h; exact (hk (Result.match.isOk.1 h)).trans (rollbackTx_mono _ _ _)
  · exact Mono.refl s

theorem gate_of_sf {s : Sys} (h : s.syncFailed = true) : GateInv s := fun _ => Or.inl h

theorem lost_makeDurable {w : List Frame} {upto : Nat} (h : ∃ f ∈ makeDurable w upto, f.st = .lost) :
    ∃ f ∈ w, f.st = .lost := by
  obtain ⟨f, hf, hl⟩ := h
  rw [makeDurable, List.mem_mapIdx] at hf
  obtain ⟨i, h, rfl⟩ := hf
  refine ⟨w[i], List.getElem_mem h, ?_⟩
  split at hl
  · simp at hl
  · exact hl

theorem gate_erase {s s' : Sys} {j : Nat} {d : Op} (hg : GateInv s) (hr : (s.ops.getD j d).res = some true)
    (hw : s'.wal = s.wal) (he : s'.errPending = s.errPending) (hs : s'.syncFailed = s.syncFailed)
    (ho : s'.ops = s.ops.eraseIdx j) : GateInv s' := by
  intro hl
  rw [Lost, hw] at hl
  rcases hg hl with h | h | ⟨op, hop, h⟩
  · exact Or.inl (hs ▸ h)
  · exact Or.inr (Or.inl (he ▸ h))
  · refine Or.inr (Or.inr ⟨op, ?_, h⟩)
    rw [ho, List.mem_eraseIdx_iff_getElem]
    obtain ⟨i, hi, rfl⟩ := List.mem_iff_getElem.1 hop
    refine ⟨i, hi, ?_, rfl⟩
    rintro rfl
    simp [hi] at hr
    rw [hr] at h
    simp at h

/-- A reader step changes no part of the state that `Mono` reads. -/
theorem rdrSuccs_mono {s : Sys} {x : Label × Sys} (hx : x ∈ rdrSuccs s) :
    Mono s x.2 ∧ ∀ j, x.1 ≠ .kcheck j := by
  unfold rdrSuccs at hx
  simp only [List.mem_flatMap, List.mem_range] at hx
  obtain ⟨r, -, hx⟩ := hx
  split at hx
  · split at hx
    · simp at hx
    · simp only [List.mem_singleton] at hx; subst hx
      exact ⟨⟨id, rfl, id, fun _ h => h⟩, by simp⟩
  · simp only [List.mem_singleton] at hx; subst hx
    unfold rbeginStep
    dsimp only
    split <;> exact ⟨⟨id, rfl, id, fun _ h => h⟩, by simp⟩
  · simp only [List.mem_singleton] at hx; subst hx
    exact ⟨⟨id, rfl, id, fun _ h => h⟩, by simp⟩

theorem succs_gate (s : Sys) (hg : GateInv s) : ∀ x ∈ succs gateOpts s, GateInv x.2 := by
  intro x hx
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  rotate_left 2
  · exact (rdrSuccs_mono hx).1.gate hg
  · suffices Mono s x.2 from this.gate hg
    split at hx
    · simp only [List.mem_append] at hx
      rcases hx with hx | hx
      · split at hx
        · split at hx
          · simp at hx; subst hx; exact Mono.refl s
          · simp at hx
        · simp at hx
      · split at hx
        · simp only [List.mem_map] at hx
          obtain ⟨m, -, rfl⟩ := hx
          exact ckptStart_mono _ _ _ _
        · simp at hx
    · simp at hx; subst hx; exact coreStep_mono _ _ _ _ _ _
    · simp at hx
    · simp at hx
    · simp at hx; subst hx; exact wckStep_mono _ _ _ _ _
    · exact pckStep_mono _ _ _ _ x hx
  · generalize hop : s.ops.getD j ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · rename_i hres
      simp only [List.mem_append] at hx
      rcases hx with hx | hx
      · split at hx
        · simp at hx; subst hx; exact fun _ => Or.inr (Or.inl rfl)
        · simp at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp [hgf, hsf] at hx
            subst hx; dsimp only
            split <;> (try split) <;> exact gate_of_sf (by simp [ckptEnd, Sys.updConn])
          · by_cases hep : s.errPending = true
            · simp [hgf, hsf, hep] at hx
              subst hx
              exact fun _ => Or.inr (Or.inr ⟨_, List.mem_set hj _, rfl⟩)
            · simp [hgf, hsf, hep] at hx
              subst hx
              intro hl
              rcases hg (lost_makeDurable hl) with h | h | ⟨op', hop', h⟩
              · exact absurd h hsf
              · exact absurd h hep
              · have := List.all_eq_true.1 hgf op' hop'
                simp [h] at this
        · simp [hgf] at hx
    · rename_i b hres
      cases b
      · simp at hx; subst hx; dsimp only
        split <;> exact gate_of_sf (by simp [ckptEnd, Sys.updConn])
      · simp at hx; subst hx; dsimp only
        have hr : (s.ops.getD j ⟨0, 0, none⟩).res = some true := hop ▸ hres
        split <;> exact gate_erase hg hr (by simp [ckptEnd, Sys.updConn])
          (by simp [ckptEnd, Sys.updConn]) (by simp [ckptEnd, Sys.updConn]) (by simp [ckptEnd, Sys.updConn])

theorem gate_reach {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat} {s : Sys}
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts reads) s) : GateInv s := by
  induction h with
  | refl => rintro ⟨f, hf, _⟩; simp [init] at hf
  | tail _ hn ih => obtain ⟨l, hl⟩ := hn; exact succs_gate _ ih _ hl

theorem coreStep_label (o : Opts) (s : Sys) (i tx sp c j) : (coreStep o s i tx sp c).1 ≠ .kcheck j := by
  unfold coreStep rollbackTx rollbackSavepoint
  split <;> (try split) <;> (try split) <;> (try split) <;> (try split) <;> (try split) <;> simp

theorem wckStep_label (o : Opts) (s : Sys) (i c ret j) : (wckStep o s i c ret).1 ≠ .kcheck j := by
  unfold wckStep
  split <;> simp

theorem pckStep_label (s : Sys) (i c ret j s') : (Label.kcheck j, s') ∉ pckStep s i c ret := by
  unfold pckStep
  split <;> (try split) <;> simp

theorem kcheck_durable {s s' : Sys} {j : Nat} (hg : GateInv s) (hx : (Label.kcheck j, s') ∈ succs gateOpts s)
    (hok : (s'.ops.getD j ⟨0, 0, none⟩).res = some true) :
    ∀ i (h : i < s'.wal.length), i < (s.ops.getD j ⟨0, 0, none⟩).upto → s'.wal[i].st = .durable := by
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j', hj', hx⟩) | hx
  rotate_left 2
  · exact absurd rfl ((rdrSuccs_mono hx).2 j)
  · exfalso
    split at hx
    · simp only [List.mem_append] at hx
      rcases hx with hx | hx
      · split at hx
        · split at hx <;> simp at hx
        · simp at hx
      · split at hx <;> simp at hx
    · simp only [List.mem_singleton] at hx
      exact coreStep_label _ _ _ _ _ _ j (congrArg Prod.fst hx).symm
    · simp at hx
    · simp at hx
    · simp only [List.mem_singleton] at hx
      exact wckStep_label _ _ _ _ _ j (congrArg Prod.fst hx).symm
    · exact pckStep_label _ _ _ _ j _ hx
  · generalize hop : s.ops.getD j' ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · simp only [List.mem_append] at hx
      rcases hx with hx | hx
      · split at hx <;> simp at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp [hgf, hsf] at hx
          · by_cases hep : s.errPending = true
            · simp [hgf, hsf, hep] at hx
              obtain ⟨rfl, rfl⟩ := hx
              simp [hj'] at hok
            · simp [hgf, hsf, hep] at hx
              obtain ⟨rfl, rfl⟩ := hx
              intro i hi hu
              have hn : ¬ ∃ f ∈ s.wal, f.st = .lost := by
                intro hl
                rcases hg hl with h | h | ⟨op', hop', h⟩
                · exact hsf h
                · exact hep h
                · have := List.all_eq_true.1 hgf op' hop'
                  simp [h] at this
              simp only [makeDurable, List.getElem_mapIdx]
              have hi' : i < s.wal.length := by simpa [makeDurable] using hi
              have hnl : s.wal[i].st ≠ .lost := fun h => hn ⟨_, List.getElem_mem hi', h⟩
              rw [hop] at hu
              split
              · rfl
              · rename_i hc
                cases hs : s.wal[i].st <;> simp_all
        · simp [hgf] at hx
    · simp at hx

/-- With the WAL fsync gate, in every reachable state, a WAL fsync that reports
success makes each frame below its end durable. Without the gate, Turso can
report success for a frame that an earlier failed fsync lost. -/
theorem fsync_ok_durable {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s s' : Sys} {j : Nat}
    (hr : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts reads) s)
    (hx : (Label.kcheck j, s') ∈ succs gateOpts s)
    (hok : (s'.ops.getD j ⟨0, 0, none⟩).res = some true) :
    ∀ i (h : i < s'.wal.length), i < (s.ops.getD j ⟨0, 0, none⟩).upto → s'.wal[i].st = .durable :=
  kcheck_durable (gate_reach hr) hx hok

end TursoProtocols.System.Durability
