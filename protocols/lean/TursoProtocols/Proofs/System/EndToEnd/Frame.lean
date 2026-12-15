import TursoProtocols.Proofs.System.EndToEnd.Base

/-! # Congruence of the invariant `G`

Lemmas that move `G` to a state that changes only parts that `G` does not
read, or only the job of one connection. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem conn_upd_self (s : Sys) (i : Nat) (f : Conn → Conn) (h : i < s.conns.length) :
    (s.updConn i f).conn i = f (s.conn i) := by
  simp [Sys.conn, Sys.updConn, setAt, List.getD_eq_getElem?_getD, List.getElem?_modify, h]

theorem conn_upd_ne (s : Sys) (i j : Nat) (f : Conn → Conn) (h : j ≠ i) :
    (s.updConn i f).conn j = s.conn j := by
  simp [Sys.conn, Sys.updConn, setAt, List.getD_eq_getElem?_getD, List.getElem?_modify, Ne.symm h]

theorem length_upd (s : Sys) (i : Nat) (f : Conn → Conn) :
    (s.updConn i f).conns.length = s.conns.length := by
  simp [Sys.updConn, setAt]

theorem upd_upd (s : Sys) (i : Nat) (f g : Conn → Conn) :
    (s.updConn i f).updConn i g = s.updConn i (g ∘ f) := by
  simp only [Sys.updConn, setAt]
  congr 1
  apply List.ext_getElem?
  intro j
  simp only [List.getElem?_modify, Function.comp_apply]
  cases s.conns[j]? <;> split <;> rfl

/-! ## Frames that change only their state -/

/-- `f'` is `f` with another state, and it is durable when `f` is. -/
def SameF (f f' : Frame) : Prop := f' = { f with st := f'.st } ∧ (f.st = .durable → f'.st = .durable)

theorem SameF.prev {f f' : Frame} (h : SameF f f') : f'.prev = f.prev := by
  have := congrArg Frame.prev h.1; exact this
theorem SameF.seq {f f' : Frame} (h : SameF f f') : f'.seq = f.seq := by
  have := congrArg Frame.seq h.1; exact this
theorem SameF.cnt {f f' : Frame} (h : SameF f f') : cnt f' = cnt f := by
  have := congrArg System.cnt h.1; exact this

theorem sameF_refl (w : List Frame) : List.Forall₂ SameF w w :=
  List.forall₂_same.2 fun _ _ => ⟨rfl, id⟩

theorem linked_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    ∀ {p : Nat}, linked p w → linked p w' := by
  induction h with
  | nil => exact id
  | cons hf _ ih =>
    intro p hl
    refine ⟨hf.prev.trans hl.1, ?_⟩
    rw [hf.seq]; exact ih hl.2

theorem cnt_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') : w'.map cnt = w.map cnt := by
  induction h with
  | nil => rfl
  | cons hf _ ih => simp only [List.map_cons, hf.cnt, ih]

theorem dur_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    (∀ f ∈ w, f.st = .durable) → ∀ f ∈ w', f.st = .durable := by
  induction h with
  | nil => simp
  | cons hf _ ih =>
    intro hd f hm
    simp only [List.mem_cons] at hm hd
    rcases hm with rfl | hm
    · exact hf.2 (hd _ (.inl rfl))
    · exact ih (fun g hg => hd g (.inr hg)) f hm

/-- A fact about the links and sequence numbers of the frames stays. -/
theorem seq_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') {p : Nat → Nat → Prop} :
    (∀ f ∈ w, p f.prev f.seq) → ∀ f ∈ w', p f.prev f.seq := by
  induction h with
  | nil => simp
  | cons hf _ ih =>
    intro hd f hm
    simp only [List.mem_cons] at hm hd
    rcases hm with rfl | hm
    · rw [hf.prev, hf.seq]; exact hd _ (.inl rfl)
    · exact ih (fun g hg => hd g (.inr hg)) f hm

theorem seqs_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    w'.map (·.seq) = w.map (·.seq) := by
  induction h with
  | nil => rfl
  | cons hf _ ih => simp only [List.map_cons, hf.seq, ih]

theorem sc_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    w'.map (fun f => (f.seq, f.commit)) = w.map (fun f => (f.seq, f.commit)) := by
  induction h with
  | nil => rfl
  | @cons a b _ _ hf _ ih =>
    have hc : b.commit = a.commit := by rw [hf.1]
    simp only [List.map_cons, hf.seq, hc, ih]

theorem stale_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') {g : Nat} {X : List (Nat × Bool)} :
    (∀ f ∈ w, Stale g X f) → ∀ f ∈ w', Stale g X f := by
  induction h with
  | nil => simp
  | cons hf _ ih =>
    intro hd f hm
    simp only [List.mem_cons] at hm hd
    rcases hm with rfl | hm
    · have hc : f.commit = _ := congrArg Frame.commit hf.1
      unfold Stale; rw [hf.seq, hc]; exact hd _ (.inl rfl)
    · exact ih (fun g hg => hd g (.inr hg)) f hm

theorem Norm.congr {s s' : Sys} {B g P X W} (h : Norm s B g P X W)
    (hw : List.Forall₂ SameF s.wal s'.wal) (hwr : s'.written = s.written) : Norm s' B g P X W := by
  obtain ⟨A, J, he, hc, hk, hA, hJ, hwt⟩ := h
  rw [he] at hw
  have h1 := List.forall₂_take A.length hw
  have h2 := List.forall₂_drop A.length hw
  have e1 : (A ++ J).take A.length = A := by simp
  have e2 : (A ++ J).drop A.length = J := by simp
  rw [e1] at h1
  rw [e2] at h2
  have e3 : ((s'.wal.take A.length).drop (flat P).length).map (fun f => (f.seq, f.commit)) =
      (A.drop (flat P).length).map (fun f => (f.seq, f.commit)) := by
    rw [List.map_drop, List.map_drop, sc_sameF h1]
  refine ⟨_, _, (List.take_append_drop _ _).symm, (cnt_sameF h1).trans hc, linked_sameF h1 hk,
    seq_sameF h1 (p := fun _ q => g < q) hA, ?_, hwr.trans hwt⟩
  rw [e3]
  exact stale_sameF h2 hJ

theorem NormIf.congr {s s' : Sys} {B g P X W} (h : NormIf s B g P X W)
    (hw : List.Forall₂ SameF s.wal s'.wal) (hwr : s'.written = s.written)
    (hsf : s.syncFailed = true → s'.syncFailed = true) : NormIf s' B g P X W := by
  intro hs
  refine (h ?_).congr hw hwr
  cases h' : s.syncFailed
  · rfl
  · rw [hsf h'] at hs; exact absurd hs (by decide)

theorem Run.congr {s s' : Sys} {i tx Q L X0} (h : Run s i tx Q L X0)
    (hsv : (s'.conn i).svp = (s.conn i).svp) (hgn : s'.gen = s.gen) (hm : mf s' = mf s)
    (hlen : s.wal.length ≤ s'.wal.length) : Run s' i tx Q L X0 := by
  rcases h with ⟨a, b, c, d⟩ | ⟨m, a, b, c, d, e, f, k⟩
  · exact .inl ⟨hsv.trans a, b, c.trans hm.symm, d⟩
  · exact .inr ⟨m, by rw [hsv, hgn]; exact a, b, by rw [hm]; exact c, le_trans d hlen, e, f, k⟩

theorem Run.nc0 {s : Sys} {i tx Q L X0} (h : Run s i tx Q L X0) : ∀ x ∈ X0, x.2.2 = false := by
  rcases h with ⟨-, -, -, rfl⟩ | ⟨-, -, -, -, -, -, rfl, -⟩
  · simp
  · exact seg_nocommit _ _

theorem Run.nc {s : Sys} {i tx Q L X0} (h : Run s i tx Q L X0) :
    ∀ x ∈ X0 ++ seg Q tx.id false, x.2.2 = false := fun x hx =>
  (List.mem_append.1 hx).elim (h.nc0 x) (seg_nocommit _ _ x)

theorem WSt.congr {s s' : Sys} {B g P i tx sp c b} (h : WSt s B g P i tx sp c b)
    (hl : lmx s' i = lmx s i) (hm : mf s' = mf s) (hw : List.Forall₂ SameF s.wal s'.wal)
    (hd : allDur s → allDur s')
    (hwr : s'.written = s.written) (hsf : s.syncFailed = true → s'.syncFailed = true)
    (hsv : (s'.conn i).svp = (s.conn i).svp) (hgn : s'.gen = s.gen) :
    WSt s' B g P i tx sp c b := by
  have hlen : s'.wal.length = s.wal.length := hw.length_eq.symm
  have hN : ∀ {X W}, Norm s B g P X W → Norm s' B g P X W := fun h => h.congr hw hwr
  have hNI : ∀ {X W}, NormIf s B g P X W → NormIf s' B g P X W := fun h => h.congr hw hwr hsf
  have hR : ∀ {Q L X0}, Run s i tx Q L X0 → Run s' i tx Q L X0 := fun h => h.congr hsv hgn hm hlen.ge
  cases h with
  | s1 a b c d => exact .s1 a (hl.trans b) (hNI c) (hR d)
  | s2 a b c d => exact .s2 a (hl.trans b) (hNI c) (hR d)
  | s3 a b c d => exact .s3 a (hl.trans b) (hNI c) (hR d)
  | s4 a b c d => exact .s4 a (hl.trans b) (hNI c) (hR d)
  | s5 r a b c d e f => exact .s5 r a (hl.trans b) c (by rw [hlen]; exact d) (hNI e) (hR f)
  | s6 r a b c d e f => exact .s6 r a (hl.trans b) c (by rw [hlen]; exact d) (hNI e) (hR f)
  | s7 r a b c d e => exact .s7 r a (hl.trans b) (by rw [hlen]; exact c) (hNI d) (hR e)
  | s8 r a b c d e => exact .s8 r a (hl.trans b) (by rw [hlen]; exact c) (hNI d) (hR e)
  | _ => constructor <;> first | assumption | exact hN ‹_› | exact hNI ‹_› | exact hd ‹_› | exact hsf ‹_› | (simp only [hl, hm, hlen]; assumption)

theorem RetOk.congr {B P B' P' : List Tx} {ret} (h : RetOk B P ret)
    (hP : ∀ t ∈ B ++ P, t ∈ B' ++ P') : RetOk B' P' ret := by
  rcases h with h | ⟨tx, rg, pg, ht, rfl⟩
  · exact .inl h
  · exact .inr ⟨tx, rg, pg, hP _ ht, rfl⟩

theorem NJ.congr {B P B' P' : List Tx} {J : Job} (h : NJ B P J)
    (hP : ∀ t ∈ B ++ P, t ∈ B' ++ P') : NJ B' P' J := by
  cases J with
  | idle => trivial
  | core tx sp c w => exact ⟨hP _ h.1, h.2⟩
  | wck c w ret => exact RetOk.congr (B := B) (P := P) h hP
  | pck c ret => exact RetOk.congr (B := B) (P := P) h hP

theorem OpsOk.congr {s s' : Sys} (h : OpsOk s) (ho : s'.ops = s.ops) (hw : s'.writer = s.writer)
    (hj : ∀ op ∈ s.ops, (s'.conn op.owner).job = (s.conn op.owner).job)
    (hn : s'.conns.length = s.conns.length)
    (hl : s'.wal.length = s.wal.length) (hd : allDur s → allDur s') : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  refine ⟨by rw [ho]; exact h1, fun op hop => ?_⟩
  rw [ho] at hop
  obtain ⟨a, b⟩ := h2 op hop
  refine ⟨hn ▸ a, ?_⟩
  rw [hw, hj op hop, hl]
  rcases b with ⟨b1, b2, b3, b4⟩ | ⟨b1, b2⟩
  · exact .inl ⟨b1, b2, b3, fun h => hd (b4 h)⟩
  · exact .inr ⟨b1, b2⟩

/-- No in-flight fsync belongs to a connection that does not wait for one. -/
theorem OpsOk.not_owner {s : Sys} {i : Nat} (h : OpsOk s)
    (h1 : ∀ tx c, (s.conn i).job ≠ .core tx false c true)
    (h2 : ∀ c ret, (s.conn i).job ≠ .wck c true ret) : ∀ op ∈ s.ops, op.owner ≠ i := by
  intro op hop he
  subst he
  rcases (h.2 op hop).2 with ⟨_, ⟨tx, c, hj⟩, _⟩ | ⟨_, c, ret, hj⟩
  · exact h1 tx c hj
  · exact h2 c ret hj

theorem TI.congr {sc} {s s' : Sys} {B g P} (h : TI sc s B g P) (hw : s'.wal = s.wal)
    (hwr : s.written <+: s'.written) : TI sc s' B g P := by
  obtain ⟨L, Y, B1, Q, a, b, c, d, e, f, q, y⟩ := h
  refine ⟨L, Y, B1, Q, a, hw ▸ b, hw ▸ c, hw ▸ d, hw ▸ e, ?_, hw ▸ q, ?_⟩
  · simp only [hw]; exact f
  · rcases y with y | ⟨F, h1, h2, h3⟩
    · exact .inl y
    · exact .inr ⟨F, h1, h2, h3.trans hwr⟩

theorem Guard.congr {s s' : Sys} (h : Guard s) (hn : s'.conns.length = s.conns.length)
    (hg : ∀ j, guardOf (s'.conn j).job = guardOf (s.conn j).job)
    (hr : ∀ j, restartOf (s'.conn j).job = restartOf (s.conn j).job)
    (hl : s'.ckptLock = s.ckptLock) (hc : s'.ckW = s.ckW) (hwr : s.ckW = true → s'.writer = s.writer)
    (hsl : s'.slotW = s.slotW) (hml : s'.marks.length = s.marks.length := by rfl)
    (hsr : s'.slotR.length = s.slotR.length := by rfl) : Guard s' where
  lock := by rw [hl, h.lock, hn]; simp only [hg]
  one := fun i hi i' hi' a b => h.one i (hn ▸ hi) i' (hn ▸ hi') (hg i ▸ a) (hg i' ▸ b)
  rst := fun i hi a => hg i ▸ h.rst i (hn ▸ hi) (hr i ▸ a)
  slots := fun n hn' => by
    rw [hsl]
    refine h.slots n ?_
    rcases hn' with hn' | hn'
    · exact .inl hn'
    · exact .inr fun i hi => hr i ▸ hn' i (hn ▸ hi)
  ckw := fun a => by rw [hl, hwr (hc ▸ a)]; exact h.ckw (hc ▸ a)
  len := by rw [hsl, hml]; exact h.len
  rd := by rw [hsr]; exact h.rd
  rsl := fun i hi a => by rw [hsl]; exact h.rsl i (hn ▸ hi) (hr i ▸ a)

/-- `G` holds after a change of the parts of the state that it does not read. -/
theorem G_frame {sc z} {s s' : Sys} {B g P} (hG : G sc z s B g P)
    (h : { s' with errPending := s.errPending, errs := s.errs,
                   ckpts := s.ckpts, cur := s.cur, cache := s.cache, cacheHw := s.cacheHw } = s) :
    G sc z s' B g P := by
  cases s; cases s'
  simp only [Sys.mk.injEq] at h
  obtain ⟨rfl, rfl, rfl, rfl, -, -, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, -, -, rfl, rfl,
    rfl, rfl, -, -, rfl⟩ := h
  exact { hG with
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl (sameF_refl _) id rfl id rfl rfl⟩
    guard := hG.guard.congr rfl (fun _ => rfl) (fun _ => rfl) rfl rfl (fun _ => rfl) rfl }

theorem mem_take_mono {α} {l : List α} {a b : Nat} {x : α} (h : a ≤ b) (hx : x ∈ l.take a) :
    x ∈ l.take b := by
  rw [show l.take a = (l.take b).take a by rw [List.take_take, Nat.min_eq_left h]] at hx
  exact List.mem_of_mem_take hx

theorem CkJ.congr {s s' : Sys} {k j : Nat} {J : Job} (h : CkJ s k j J)
    (hnb : s'.nbackfill = s.nbackfill) (hm : s'.maxFrame = s.maxFrame) (hc : s'.ckW = s.ckW)
    (hmk : s'.marks = s.marks := by rfl) (hsr : s'.slotR = s.slotR := by rfl) :
    CkJ s' k j J := by
  cases J <;> simp only [CkJ, WckInv, PckInv, TgtLe, mf, hnb, hm, hc, hmk, hsr] at h ⊢ <;> exact h

theorem conn_upd_job (s : Sys) (i j : Nat) (f : Conn → Conn) (hi : i < s.conns.length)
    (h : j = i → (f (s.conn i)).job = (s.conn i).job) : ((s.updConn i f).conn j).job = (s.conn j).job := by
  by_cases hji : j = i
  · subst hji; rw [conn_upd_self s j f hi]; exact h rfl
  · rw [conn_upd_ne s i j f hji]

/-- `G` holds after a change of the job (and script) of a connection that
does not hold the write lock and owns no in-flight fsync, when the guard and the
checkpoint facts stay. -/
theorem G_upd {sc z} {s : Sys} {B g P} {i : Nat} {f : Conn → Conn} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : NJ B P (f (s.conn i)).job)
    (hck : ∀ k j, CkJ s k j (s.conn i).job → CkJ s k j (f (s.conn i)).job)
    (hg : guardOf (f (s.conn i)).job = guardOf (s.conn i).job)
    (hr : restartOf (f (s.conn i)).job = restartOf (s.conn i).job)
    (hpb : PostBf (f (s.conn i)).job → PostBf (s.conn i).job := by intro h; simp_all [PostBf]) :
    G sc z (s.updConn i f) B g P := by
  have hc : ∀ j, j ≠ i → (s.updConn i f).conn j = s.conn j := fun j h => conn_upd_ne s i j f h
  have hci : (s.updConn i f).conn i = f (s.conn i) := conn_upd_self s i f hi
  have hl := length_upd s i f
  have hgj : ∀ j, guardOf ((s.updConn i f).conn j).job = guardOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · subst hji; rw [hci]; exact hg
    · rw [hc j hji]
  have hrj : ∀ j, restartOf ((s.updConn i f).conn j).job = restartOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · subst hji; rw [hci]; exact hr
    · rw [hc j hji]
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  refine { hG with
    db := ⟨k, j, d1, d2, d3, d4, fun n hn hp => ?_, fun n hn => ?_⟩
    wnew := fun w hw' => by
      have hwi : w ≠ i := by rintro rfl; exact hw hw'
      show ∀ x ∈ List.take (wtop (Sys.conn _ w)) s.wal, g < x.seq
      rw [hc w hwi]; exact hG.wnew w hw'
    scr := ?_
    wtr := ?_
    oth := ?_
    ops := ?_
    guard := hG.guard.congr hl hgj hrj rfl rfl (fun _ => rfl) rfl }
  · rw [hl] at hn
    by_cases hni : n = i
    · subst hni; rw [hci] at hp; exact d5 n hn (hpb hp)
    · rw [hc n hni] at hp; exact d5 n hn hp
  · rw [hl] at hn
    by_cases hni : n = i
    · subst hni; show CkJ s k j _; rw [hci]; exact hck k j (d6 n hn)
    · show CkJ s k j _; rw [hc n hni]; exact d6 n hn
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; rw [hci] at ht; exact hG.scr j hj t (hs t ht)
    · rw [hc j hji] at ht; exact hG.scr j hj t ht
  · intro w hw'
    have hwi : w ≠ i := by rintro rfl; exact hw hw'
    obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
    refine ⟨hl ▸ a, tx, sp, c, b, by rw [hc w hwi]; exact h1, h2, h3.congr ?_ rfl (sameF_refl _) id rfl id (by show (Sys.conn _ w).svp = _; rw [hc w hwi]) rfl⟩
    show (Sys.conn _ w).localMax.val = _
    rw [hc w hwi]
  · intro j hj hwj
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; show NJ B P _; rw [hci]; exact hJ
    · show NJ B P _; rw [hc j hji]; exact hG.oth j hj hwj
  · exact hG.ops.congr rfl rfl (fun op hop => by rw [hc _ (hown op hop)]) hl rfl id

end TursoProtocols.System.EndToEnd
