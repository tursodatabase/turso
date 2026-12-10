import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.EndToEnd.View
import TursoProtocols.Proofs.Theorems
import TursoProtocols.Proofs.System.Witness
import TursoProtocols.Proofs.System.WitnessTrunc
import TursoProtocols.Proofs.System.WitnessR0
import TursoProtocols.Proofs.System.WitnessErr
import TursoProtocols.Proofs.System.EndToEnd.RestartComplete
import TursoProtocols.Proofs.System.WitnessRestart
import TursoProtocols.Proofs.System.WitnessSpill
import TursoProtocols.Proofs.System.WitnessSavepoint
import TursoProtocols.Proofs.System.WitnessRollback
import TursoProtocols.Proofs.System.EndToEnd.Rollback
import TursoProtocols.Proofs.System.EndToEnd.CacheFind
import TursoProtocols.Proofs.System.WitnessCache
import TursoProtocols.Proofs.CommitRefines
import TursoProtocols.Proofs.System.EndToEnd.NoPanicTop
import TursoProtocols.Proofs.System.EndToEnd.NoPanicNP
import TursoProtocols.Proofs.System.EndToEnd.NoPanicCk
import TursoProtocols.Proofs.System.EndToEnd.Savepoint

/-! # The proofs of the properties in `Trusted/Props.lean`

Each theorem here proves one `Props` definition with the theorem of the same
name in `Proofs/System/`. The files `WitnessTrunc.lean`, `WitnessR0.lean`,
`WitnessErr.lean` and `EndToEnd/RestartComplete.lean` hold their own
`*_holds` theorems; this file imports them so that `Check.lean` sees them. -/

namespace TursoProtocols.Proofs
open TursoProtocols.System TursoProtocols.System.Durability TursoProtocols.System.EndToEnd

theorem durable_reach_holds : Props.DurableReach :=
  fun _ _ _ _ _ _ hgd h hb => durable_reach hgd h hb

theorem rollback_hidden_holds : Props.RollbackHidden :=
  fun _ _ _ _ _ _ _ hgd h ht hs hu => rollback_hidden hgd h ht hs hu

theorem cache_find_wal_holds : Props.CacheFindWal :=
  fun _ _ _ _ _ _ _ _ _ hgd h hhi => cache_find_wal hgd h hhi

theorem fsync_ok_durable_holds : Props.FsyncOkDurable :=
  fun _ _ _ _ _ _ _ _ hr hx hok => fsync_ok_durable hr hx hok

theorem restart_safe_holds : Props.RestartSafe :=
  fun _ _ _ _ _ _ _ hgd h hx => restart_safe hgd h hx

theorem reader_safe_holds : Props.ReaderSafe :=
  fun _ _ _ _ _ _ _ _ _ _ hgd h hst hk => reader_safe hgd h hst hk

theorem reader0_safe_holds : Props.Reader0Safe :=
  fun _ _ _ _ _ _ _ _ _ hgd h hst => reader0_safe hgd h hst

theorem reader_pinned_holds : Props.ReaderPinned :=
  fun _ _ _ _ _ _ _ _ _ _ _ hgd h hx hst hst' => reader_pinned hgd h hx hst hst'

theorem view_stable_holds : Props.ViewStable :=
  fun _ _ _ _ _ _ _ _ _ _ _ hgd h hst hk hseg => view_stable hgd h hst hk hseg

theorem view0_stable_holds : Props.View0Stable :=
  fun _ _ _ _ _ _ _ _ _ _ hgd h hst hseg => view0_stable hgd h hst hseg

theorem truncate_no_fsync_in_flight_holds : Props.TruncateNoFsyncInFlight :=
  fun _ _ _ _ _ _ _ _ _ _ _ hgd h hj he => truncate_no_fsync hgd h hj he

theorem durability_order_holds : Props.DurabilityOrder :=
  fun _ _ _ _ _ _ _ hv hm hs hnew hl h => durability_order hv hm hs hnew hl h

theorem sync_failed_no_sync_holds : Props.SyncFailedNoSync :=
  fun _ _ _ _ _ _ _ hv hm hs hf hnew hl h => sync_failed_no_sync hv hm hs hf hnew hl h

theorem err_fails_holds : Props.ErrFails :=
  fun _ _ _ _ _ _ _ hv hnew hl h he => err_fails hv hnew hl h he

theorem append_no_commit_holds : Props.AppendNoCommit :=
  fun _ _ _ _ _ _ _ hv hm hnew hl h => append_no_commit hv hm hnew hl h

theorem release_on_done_holds : Props.ReleaseOnDone :=
  fun _ _ _ _ _ _ _ o hv hr hnew hl h ho => release_on_done hv hr hnew hl h o ho

theorem effect_bound_holds : Props.EffectBound :=
  fun _ _ _ _ _ _ _ hv hnew hl h => effect_bound hv hnew hl h

theorem good_scripts_exist_holds : Props.GoodScriptsExist :=
  ⟨[[⟨1, [], [0], false, []⟩]], by unfold GoodScripts; decide⟩

theorem valid_env_exists_holds : Props.ValidEnvExists :=
  ⟨fun _ e => match e with
    | .ReadDbSize => .DbSize (Aeneas.Std.U32.ofNat 1)
    | .LoadDirtyPages => .Pages (Aeneas.Std.U32.ofNat 0)
    | _ => .Ok,
   fun _ e => by cases e <;> rfl⟩

theorem ack_reachable_holds : Props.AckReachable := by
  obtain ⟨s, h, hp⟩ := Witness.wit_a
  exact ⟨_, _, _, _, _, s, by unfold GoodScripts; decide, h, hp⟩

theorem reader0_commit_reachable_holds : Props.Reader0CommitReachable := by
  obtain ⟨s, s', h, ha, hr, hp⟩ := Witness.wit_c
  exact ⟨_, _, _, _, _, s, s', 0, 0, 0, by unfold GoodScripts; decide, h, ha, hr, hp⟩

theorem reader_ckpt_reachable_holds : Props.ReaderCkptReachable := by
  obtain ⟨s, s', h, ha, hr, hw, hn⟩ := Witness.wit_d
  exact ⟨_, _, _, _, _, s, s', 0, 1, 1, 1, by unfold GoodScripts; decide, h, ha, by decide, hr, hw, hn⟩

end TursoProtocols.Proofs
