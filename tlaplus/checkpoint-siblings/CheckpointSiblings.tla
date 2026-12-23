------------------------- MODULE CheckpointSiblings -------------------------
(*
   `^\textbf{\large Turso Blocking Checkpoint Sibling Read Specification}^'

   This specification models one B-tree balance inside a blocking MVCC
   checkpoint, from the first sibling read to the point where all siblings
   are in memory. It shows that the checkpoint can loop forever.

   `^\textbf{Three pieces of code}^' take part:

   1. The balance state `^{\tt NonRootPickSiblings}^' in
      `^{\tt core/storage/btree.rs}^' reads up to three sibling pages, from
      right to left. It waits for the reads only after the last one. If a
      read returns early, because the page cache must spill first, the state
      runs again from the first sibling.

   2. `^{\tt Pager::read\_page\_into}^' in `^{\tt core/storage/pager.rs}^'
      returns an explicit yield when the page is in the cache but its read is
      still in flight.

   3. `^{\tt Connection::checkpoint}^' waits with
      `^{\tt IO::wait\_for\_completion}^' in `^{\tt core/io/mod.rs}^', which
      calls `^{\tt IO::step}^' only while the completion is not finished. An
      explicit yield is always finished.

   `^\textbf{I/O.}^' One thread runs the checkpoint. The kernel can finish an
   operation at any time, but the thread sees the result only when it calls
   `^{\tt IO::step}^'. One call can see any of the operations in flight,
   because io_uring does not complete operations in the order of submission.
   Each call sees at least one operation. Calls that see none change nothing.

   `^\textbf{Where a page is read from.}^' A read of a WAL frame is
   asynchronous. A read of the database file finishes at once, as in a server
   that keeps the database file in its own page cache.

   `^\textbf{Room at the start.}^' `^{\tt Pager::allocate\_page}^' spills early,
   when 90 percent of the cache is dirty. So after an allocation there is room for
   all the siblings. Inserts allocate pages before they balance. Deletes do
   not, and they can start a balance with any amount of room. `MinRoom' is
   the room that is left for certain.

   `^\textbf{What is not modeled.}^' Page contents, I/O errors, the write of
   the WAL header before the first spill, and siblings that are dirty before
   the balance starts. No spill and no read is in flight at the start.
*)

EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    NumSiblings,    \* Number of siblings that the balance reads
    MinRoom,        \* Lower bound on the initial value of `room'
    MaxRoom,        \* Upper bound on the initial value of `room'
    MaxDirty,       \* Upper bound on the initial value of `dirty'
    StepOnYield,    \* TRUE: the waiter steps I/O once for an explicit yield
    KeepSiblings,   \* TRUE: the balance keeps the siblings that it has read
    InOrder         \* TRUE: operations complete in the order of submission

Siblings == 1..NumSiblings

VARIABLES
    home,       \* `home'[s]: "wal" or "db", where sibling s is read from
    resident,   \* Siblings that are in the page cache
    loaded,     \* Siblings whose contents are in memory
    pending,    \* Siblings in `^{\tt Pager::pending\_reads}^'
    pinned,     \* Siblings that the current pass of the loop has pinned
    next,       \* The sibling that the loop reads next
    room,       \* Free cache slots plus other pages that can be evicted.
                \* Negative while the cache is over its capacity.
    dirty,      \* Other dirty pages, which can be evicted only after a spill
    spill,      \* "idle" or "writing", the state of the cache spill
    inflight,   \* Submitted operations not yet seen, in order of submission
    waitFor,    \* What the checkpoint waits for, or "none" while it runs
    pc          \* "pick", "wait" or "balance", the state of the balance

vars == <<home, resident, loaded, pending, pinned, next, room, dirty, spill,
          inflight, waitFor, pc>>

--------------------------------------------------------------------------------

ReadOf(s) == [op |-> "read", page |-> s]

SpillWrite == [op |-> "spill", page |-> 0]

InFlight(o) == \E i \in 1..Len(inflight) : inflight[i] = o

ReadsInFlight == {s \in Siblings : InFlight(ReadOf(s))}

(* `^\textbf{Finished}^' --- `^{\tt Completion::finished}^'. An explicit yield
   has no operation behind it, so it is finished from the start. *)
Finished(c) ==
    CASE c = "yield" -> TRUE
      [] c = "spill" -> ~InFlight(SpillWrite)
      [] c = "group" -> ReadsInFlight = {}

(* `^\textbf{Running}^' --- the balance runs only while the checkpoint does
   not wait. *)
Running(s) == pc = "pick" /\ waitFor = "none" /\ next = s

(* `^\textbf{Evictable siblings.}^' The clock policy is not modeled. Any page
   that it is allowed to evict can be the victim. *)
Evictable == (resident \cap loaded) \ pinned

CacheFull == room <= 0 /\ Evictable = {}

--------------------------------------------------------------------------------
(* `^\textbf{Type Invariant.}^' *)

TypeOK ==
    /\ home \in [Siblings -> {"wal", "db"}]
    /\ resident \subseteq Siblings
    /\ loaded \subseteq Siblings
    /\ pending \subseteq Siblings
    /\ pinned \subseteq resident
    /\ next \in Siblings
    /\ room \in (-NumSiblings)..(MaxRoom + MaxDirty)
    /\ dirty \in 0..MaxDirty
    /\ spill \in {"idle", "writing"}
    /\ \A i \in 1..Len(inflight) :
           inflight[i] \in {ReadOf(s) : s \in Siblings} \cup {SpillWrite}
    /\ waitFor \in {"none", "yield", "spill", "group"}
    /\ pc \in {"pick", "wait", "balance"}

(* `^\textbf{Unloaded Pages Are In Flight.}^' A page in the cache without
   contents always has a read in flight that will fill it. *)
UnloadedPagesAreInFlight == resident \ loaded \subseteq ReadsInFlight

(* `^\textbf{Siblings Loaded.}^' The next balance state,
   `^{\tt NonRootDoBalancing}^', asserts that every sibling is loaded. *)
SiblingsLoaded == pc = "balance" => Siblings \subseteq resident \cap loaded

(* `^\textbf{Checkpoint Continues.}^' The balance gets all its siblings, so
   the checkpoint continues. This is the property that the bug violates. *)
CheckpointContinues == <>(pc = "balance")

(* `^\textbf{Freeze Is Permanent.}^' If the waiter does not step I/O for an
   explicit yield, then one yield is enough: the checkpoint never continues,
   whatever the kernel does. This holds for the code as it is, and it must
   not hold for a fix. *)
FreezeIsPermanent == [](waitFor = "yield" => [](pc # "balance"))

--------------------------------------------------------------------------------
(* `^\textbf{Initial State.}^' Any sibling can be in the cache already, and
   the cache can have any amount of room. *)

Init ==
    /\ home \in [Siblings -> {"wal", "db"}]
    /\ resident \in SUBSET Siblings
    /\ loaded = resident
    /\ pending = {}
    /\ pinned = {}
    /\ next = NumSiblings
    /\ room \in MinRoom..MaxRoom
    /\ dirty \in 0..MaxDirty
    /\ spill = "idle"
    /\ inflight = <<>>
    /\ waitFor = "none"
    /\ pc = "pick"

--------------------------------------------------------------------------------
(* `^\textbf{Returning from the loop.}^' *)

(* `^\textbf{Pick}^' --- the read of sibling s returned the page. The loop
   pins it and goes on. After the last sibling, the balance waits for the
   reads that are still in flight. *)
Pick(s) ==
    /\ pinned' = pinned \cup {s}
    /\ IF s > 1
       THEN /\ next' = s - 1
            /\ UNCHANGED <<waitFor, pc>>
       ELSE /\ pc' = "wait"
            /\ waitFor' = "group"
            /\ UNCHANGED next

(* `^\textbf{Yield}^' --- the read of the next sibling returned a completion
   instead of a page. The balance returns it to the checkpoint. This drops
   the pins, and the next pass starts from the first sibling. *)
Yield(c) ==
    /\ waitFor' = c
    /\ IF KeepSiblings
       THEN UNCHANGED <<pinned, next>>
       ELSE /\ pinned' = {}
            /\ next' = NumSiblings
    /\ UNCHANGED pc

--------------------------------------------------------------------------------
(* `^\textbf{Reading a page,}^' `^{\tt Pager::read\_page\_into}^'. *)

(* `^\textbf{HitLoaded}^' --- the page is in the cache with its contents. *)
HitLoaded(s) ==
    /\ Running(s)
    /\ s \notin pending
    /\ s \in resident \cap loaded
    /\ Pick(s)
    /\ UNCHANGED <<home, resident, loaded, pending, room, dirty, spill, inflight>>

(* `^\textbf{HitInFlight}^' --- the page is in the cache, but its read is
   still in flight. The pager has no completion to return for that read, so
   it returns an explicit yield. *)
HitInFlight(s) ==
    /\ Running(s)
    /\ s \notin pending
    /\ s \in resident \ loaded
    /\ Yield("yield")
    /\ UNCHANGED <<home, resident, loaded, pending, room, dirty, spill, inflight>>

(* `^\textbf{MissSubmit}^' --- the page is not in the cache. Submit the read
   and record it, before the page enters the cache. *)
MissSubmit(s) ==
    /\ Running(s)
    /\ s \notin pending \cup resident
    /\ pending' = pending \cup {s}
    /\ IF home[s] = "wal"
       THEN /\ inflight' = Append(inflight, ReadOf(s))
            /\ UNCHANGED loaded
       ELSE /\ loaded' = loaded \cup {s}
            /\ UNCHANGED inflight
    /\ UNCHANGED <<home, resident, pinned, next, room, dirty, spill, waitFor, pc>>

--------------------------------------------------------------------------------
(* `^\textbf{Inserting the page into the cache,}^'
   `^{\tt Pager::cache\_insert}^'. A page in `pending' waits for this step,
   in the same pass or in a later one. *)

(* `^\textbf{InsertPage}^' --- there is room, so the read returns the page.
   The caller gets the page before its read is complete. *)
InsertPage(s) ==
    /\ Running(s)
    /\ s \in pending
    /\ room > 0
    /\ room' = room - 1
    /\ resident' = resident \cup {s}
    /\ pending' = pending \ {s}
    /\ Pick(s)
    /\ UNCHANGED <<home, loaded, dirty, spill, inflight>>

(* `^\textbf{EvictSibling}^' --- make room by evicting a sibling that the
   current pass has not pinned. *)
EvictSibling(s, victim) ==
    /\ Running(s)
    /\ s \in pending
    /\ room <= 0
    /\ victim \in Evictable
    /\ resident' = resident \ {victim}
    /\ loaded' = loaded \ {victim}
    /\ room' = room + 1
    /\ UNCHANGED <<home, pending, pinned, next, dirty, spill, inflight, waitFor, pc>>

(* `^\textbf{StartSpill}^' --- the cache is full and has dirty pages. Write
   them to the WAL, and return the completion of that write. *)
StartSpill(s) ==
    /\ Running(s)
    /\ s \in pending
    /\ CacheFull
    /\ spill = "idle"
    /\ dirty > 0
    /\ spill' = "writing"
    /\ inflight' = Append(inflight, SpillWrite)
    /\ Yield("spill")
    /\ UNCHANGED <<home, resident, loaded, pending, room, dirty>>

(* `^\textbf{ContinueSpill}^' --- a spill is in progress. If its write is
   complete, the dirty pages can be evicted. If not, wait again. *)
ContinueSpill(s) ==
    /\ Running(s)
    /\ s \in pending
    /\ CacheFull
    /\ spill = "writing"
    /\ IF InFlight(SpillWrite)
       THEN /\ Yield("spill")
            /\ UNCHANGED <<room, dirty, spill>>
       ELSE /\ spill' = "idle"
            /\ room' = room + dirty
            /\ dirty' = 0
            /\ UNCHANGED <<pinned, next, waitFor, pc>>
    /\ UNCHANGED <<home, resident, loaded, pending, inflight>>

(* `^\textbf{InsertOverCapacity}^' --- the cache is full and nothing can be
   spilled. The capacity is a soft limit, so insert the page anyway. *)
InsertOverCapacity(s) ==
    /\ Running(s)
    /\ s \in pending
    /\ CacheFull
    /\ spill = "idle"
    /\ dirty = 0
    /\ room' = room - 1
    /\ resident' = resident \cup {s}
    /\ pending' = pending \ {s}
    /\ Pick(s)
    /\ UNCHANGED <<home, loaded, dirty, spill, inflight>>

--------------------------------------------------------------------------------
(* `^\textbf{Waiting,}^' `^{\tt IO::wait\_for\_completion}^'. *)

(* `^\textbf{StepIO}^' --- one call of `^{\tt IO::step}^'. It is the only
   action that sees completed operations. The waiter calls it while the
   completion is not finished. With `StepOnYield' it also calls it once for
   an explicit yield. *)
StepIO ==
    /\ waitFor # "none"
    /\ ~Finished(waitFor) \/ (StepOnYield /\ waitFor = "yield")
    /\ \E seen \in SUBSET {inflight[i] : i \in 1..Len(inflight)} :
           /\ seen # {}
           /\ InOrder => \E n \in 1..Len(inflight) :
                             seen = {inflight[i] : i \in 1..n}
           /\ inflight' = SelectSeq(inflight, LAMBDA o : o \notin seen)
           /\ loaded' = loaded \cup {s \in Siblings : ReadOf(s) \in seen}
    /\ waitFor' = IF waitFor = "yield" THEN "none" ELSE waitFor
    /\ UNCHANGED <<home, resident, pending, pinned, next, room, dirty, spill, pc>>

(* `^\textbf{WaitReturns}^' --- the completion is finished, so the checkpoint
   runs the balance again. *)
WaitReturns ==
    /\ waitFor # "none"
    /\ Finished(waitFor)
    /\ ~(StepOnYield /\ waitFor = "yield")
    /\ waitFor' = "none"
    /\ pc' = IF waitFor = "group" THEN "balance" ELSE pc
    /\ UNCHANGED <<home, resident, loaded, pending, pinned, next, room, dirty,
                   spill, inflight>>

--------------------------------------------------------------------------------

Done == pc = "balance" /\ UNCHANGED vars

Next ==
    \/ \E s \in Siblings :
        \/ HitLoaded(s)
        \/ HitInFlight(s)
        \/ MissSubmit(s)
        \/ InsertPage(s)
        \/ \E victim \in Siblings : EvictSibling(s, victim)
        \/ StartSpill(s)
        \/ ContinueSpill(s)
        \/ InsertOverCapacity(s)
    \/ StepIO
    \/ WaitReturns
    \/ Done

(* `^\textbf{Fairness.}^' The thread never stops, and the kernel completes
   every operation that the thread waits for. Strong fairness of `StepIO' is
   the most that I/O can give. The checkpoint freezes in spite of it, because
   the loop never enables `StepIO'. *)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next) /\ SF_vars(StepIO)

================================================================================
