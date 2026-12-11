use super::{LogRecord, TxID};
use crate::io::Completion;
use crate::storage::wal::TursoRwLock;
#[cfg(any(test, feature = "test_helper"))]
use crate::sync::atomic::AtomicUsize;
use crate::sync::atomic::{fence, AtomicBool, Ordering};
use crate::sync::Arc;
use crate::sync::{Mutex, MutexGuard};
use crate::SyncMode;
use rustc_hash::FxHashSet as HashSet;
use std::collections::{BTreeMap, VecDeque};
use std::ops::{Deref, DerefMut};

#[derive(Debug)]
pub(crate) struct QueuedCommit {
    pub(super) ticket: u64,
    pub tx_id: TxID,
    pub log_record: LogRecord,
    pub(super) sync_mode: SyncMode,
}

#[derive(Debug)]
pub(crate) struct GroupBatch {
    pub rest: VecDeque<QueuedCommit>,
    pub(super) writing: QueuedCommit,
    pub(super) advanced_through: Option<u64>,
}

impl GroupBatch {
    pub(super) fn from_lead(writing: QueuedCommit, rest: VecDeque<QueuedCommit>) -> Self {
        Self {
            writing,
            rest,
            advanced_through: None,
        }
    }
}

#[derive(Debug)]
struct GroupState {
    next_ticket: u64,
    durable_through: u64,
    written_through: u64,
    full_sync_written_through: u64,
    pending: VecDeque<QueuedCommit>,
    /// Tickets whose in-flight `log_tx` was discarded before the offset was
    /// advanced. The waiter rebuilds its log record instead of hanging.
    retry: HashSet<u64>,
    /// Tx currently inside `log_tx`, before the offset advanced.
    issued: Option<TxID>,
    /// Waiters that dropped after `log_tx`. The leader finishes or rolls them
    /// back. They must not roll back themselves.
    abandoned: HashSet<TxID>,
    /// Tickets the leader already took, whose owner then dropped. A retry
    /// hole for one of these is never taken, and it parks every later commit.
    dropped_claimed: HashSet<u64>,
    /// Waiters asleep until the leader makes their ticket durable, asks
    /// them to retry, or releases the commit lock.
    parked: BTreeMap<u64, Completion>,
}

impl GroupState {
    fn enqueue(&mut self, tx_id: TxID, log_record: LogRecord, sync_mode: SyncMode) -> u64 {
        self.next_ticket += 1;
        let ticket = self.next_ticket;
        self.pending.push_back(QueuedCommit {
            ticket,
            tx_id,
            log_record,
            sync_mode,
        });
        ticket
    }

    fn note_written(&mut self, ticket: u64) {
        self.dropped_claimed.remove(&ticket);
        if self.retry.iter().any(|&hole| hole <= ticket) {
            return;
        }
        self.written_through = self.written_through.max(ticket);
    }
}

pub(crate) enum GroupWork {
    Lead {
        writing: QueuedCommit,
        rest: VecDeque<QueuedCommit>,
    },
    SyncPrefix,
    None,
}

#[derive(Debug)]
pub(crate) struct CommitCoordinator {
    pub(super) pager_commit_lock: Arc<TursoRwLock>,
    group_commit_enabled: AtomicBool,
    group: Mutex<GroupState>,
    /// Shadowed from GroupState::parked so that an unlock with no waiters skips the group lock.
    has_parked: AtomicBool,
    /// Whether a commit that needs a full fsync is in the log but not yet durable. Shadowed from
    /// GroupState so that a leader that does not need a full fsync itself skips the group lock.
    has_unsynced_full_sync: AtomicBool,
    #[cfg(any(test, feature = "test_helper"))]
    last_group_size: AtomicUsize,
    #[cfg(any(test, feature = "test_helper"))]
    park_calls: AtomicUsize,
}

impl CommitCoordinator {
    pub(crate) fn new() -> Self {
        Self {
            pager_commit_lock: Arc::new(TursoRwLock::new()),
            group_commit_enabled: AtomicBool::new(true),
            group: Mutex::new(GroupState {
                next_ticket: 0,
                durable_through: 0,
                written_through: 0,
                full_sync_written_through: 0,
                pending: VecDeque::new(),
                retry: HashSet::default(),
                issued: None,
                abandoned: HashSet::default(),
                dropped_claimed: HashSet::default(),
                parked: BTreeMap::new(),
            }),
            has_parked: AtomicBool::new(false),
            has_unsynced_full_sync: AtomicBool::new(false),
            #[cfg(any(test, feature = "test_helper"))]
            last_group_size: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test_helper"))]
            park_calls: AtomicUsize::new(0),
        }
    }

    /// The completion a waiter sleeps on while another transaction holds the
    /// commit lock. Returns a plain yield when the waiter can already make
    /// progress.
    pub(crate) fn park(&self, ticket: u64) -> Completion {
        #[cfg(any(test, feature = "test_helper"))]
        self.park_calls.fetch_add(1, Ordering::Relaxed);
        let mut group = self.lock_group();
        if group.durable_through >= ticket || group.retry.contains(&ticket) {
            return Completion::new_yield();
        }
        // `unlock_pager_commit_lock` clears the commit lock and then reads `has_parked`. Here the
        // order is the opposite, and both sides have a fence in between. Thus either the unlock
        // sees this waiter, or this waiter sees that the commit lock is free.
        self.has_parked.store(true, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        if !self.pager_commit_lock.is_write_locked() {
            return Completion::new_yield();
        }
        group
            .parked
            .entry(ticket)
            .or_insert_with(Completion::new_wait)
            .clone()
    }

    pub(super) fn unlock_pager_commit_lock(&self) {
        self.pager_commit_lock.unlock();
        fence(Ordering::SeqCst);
        if !self.has_parked.load(Ordering::Relaxed) {
            return;
        }
        let woken = {
            let mut group = self.lock_group();
            take_parked_through(&mut group, u64::MAX)
        };
        wake(woken);
    }

    pub(super) fn group_commit_enabled(&self) -> bool {
        self.group_commit_enabled.load(Ordering::Acquire)
    }

    pub(super) fn set_group_commit_enabled(&self, enabled: bool) {
        self.group_commit_enabled.store(enabled, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn enqueue(&self, tx_id: TxID, log_record: LogRecord, sync_mode: SyncMode) -> u64 {
        self.lock_group().enqueue(tx_id, log_record, sync_mode)
    }

    /// Queues a commit and returns its ticket. If the commit lock is free, also takes it and
    /// claims the work of the leader. With `GroupWork::None` the caller does not hold the lock.
    pub(super) fn enqueue_and_try_lead(
        &self,
        tx_id: TxID,
        log_record: LogRecord,
        sync_mode: SyncMode,
    ) -> (u64, GroupWork) {
        let locked = self.pager_commit_lock.write();
        let mut group = self.lock_group();
        let ticket = group.enqueue(tx_id, log_record, sync_mode);
        if !locked {
            return (ticket, GroupWork::None);
        }
        let work = self.claim_work(&mut group);
        drop(group);
        if matches!(work, GroupWork::None) {
            self.unlock_pager_commit_lock();
        }
        (ticket, work)
    }

    #[cfg(test)]
    pub(super) fn take_pending(&self) -> VecDeque<QueuedCommit> {
        let mut group = self.lock_group();
        let batch = std::mem::take(&mut group.pending);
        #[cfg(test)]
        if !batch.is_empty() {
            self.last_group_size.store(batch.len(), Ordering::Release);
        }
        batch
    }

    pub(super) fn take_work(&self) -> GroupWork {
        self.claim_work(&mut self.lock_group())
    }

    fn claim_work(&self, group: &mut GroupState) -> GroupWork {
        if !group.retry.is_empty() {
            return if group.written_through > group.durable_through {
                GroupWork::SyncPrefix
            } else {
                GroupWork::None
            };
        }
        match group.pending.pop_front() {
            Some(writing) => {
                // An empty queue stays in place, so that the next commit reuses its allocation.
                let rest = if group.pending.is_empty() {
                    VecDeque::new()
                } else {
                    std::mem::take(&mut group.pending)
                };
                #[cfg(any(test, feature = "test_helper"))]
                {
                    self.last_group_size
                        .store(rest.len() + 1, Ordering::Release);
                }
                GroupWork::Lead { writing, rest }
            }
            None if group.written_through > group.durable_through => GroupWork::SyncPrefix,
            None => GroupWork::None,
        }
    }

    pub(super) fn requeue(&self, records: impl DoubleEndedIterator<Item = QueuedCommit>) {
        let mut group = self.lock_group();
        for entry in records.rev() {
            group.pending.push_front(entry);
        }
    }

    /// Marks every written commit before the first retry hole as durable.
    pub(super) fn mark_written_durable(&self) {
        let woken = {
            let mut group = self.lock_group();
            let ticket = dense_prefix_cap(group.written_through, &group.retry);
            group.durable_through = group.durable_through.max(ticket);
            let durable_through = group.durable_through;
            // request_retry runs before a later commit is marked durable.
            group
                .dropped_claimed
                .retain(|&dropped| dropped > durable_through);
            take_parked_through(&mut group, durable_through)
        };
        wake(woken);
    }

    pub(super) fn durable_through(&self) -> u64 {
        self.lock_group().durable_through
    }

    pub(super) fn note_written(&self, ticket: u64) {
        self.lock_group().note_written(ticket);
    }

    /// Records that the write that `note_write_issued` announced is in the log.
    pub(super) fn finish_write(&self, ticket: u64, sync_mode: SyncMode) {
        let mut group = self.lock_group();
        group.note_written(ticket);
        if sync_mode == SyncMode::Full {
            group.full_sync_written_through = group.full_sync_written_through.max(ticket);
        }
        group.issued = None;
    }

    pub(super) fn needs_full_sync(&self) -> bool {
        self.has_unsynced_full_sync.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn written_through(&self) -> u64 {
        self.lock_group().written_through
    }

    /// Removes `ticket` from the queue. Returns whether it was still waiting.
    pub(super) fn drop_pending(&self, ticket: u64) -> bool {
        let mut group = self.lock_group();
        group.retry.remove(&ticket);
        group.parked.remove(&ticket);
        if let Some(index) = group
            .pending
            .iter()
            .position(|queued| queued.ticket == ticket)
        {
            group.pending.remove(index);
            true
        } else {
            // The leader already popped this ticket. The owner is gone, so
            // a later request_retry must not leave a hole.
            group.dropped_claimed.insert(ticket);
            false
        }
    }

    pub(super) fn request_retry(&self, ticket: u64) {
        let woken = {
            let mut group = self.lock_group();
            if group.dropped_claimed.remove(&ticket) {
                None
            } else {
                group.retry.insert(ticket);
                if group.written_through >= ticket {
                    group.written_through = ticket.saturating_sub(1);
                }
                if group.durable_through >= ticket {
                    group.durable_through = ticket.saturating_sub(1);
                }
                group.parked.remove(&ticket)
            }
        };
        wake(woken);
    }

    pub(super) fn take_retry(&self, ticket: u64) -> bool {
        self.lock_group().retry.remove(&ticket)
    }

    pub(super) fn note_write_issued(&self, tx_id: TxID) {
        self.lock_group().issued = Some(tx_id);
    }

    pub(super) fn clear_issued(&self) {
        self.lock_group().issued = None;
    }

    pub(super) fn abandon_if_issued(&self, tx_id: TxID) -> bool {
        let mut group = self.lock_group();
        if group.issued == Some(tx_id) {
            group.abandoned.insert(tx_id);
            true
        } else {
            false
        }
    }

    pub(super) fn is_abandoned(&self, tx_id: TxID) -> bool {
        self.lock_group().abandoned.contains(&tx_id)
    }

    pub(super) fn take_abandoned(&self, tx_id: TxID) -> bool {
        self.lock_group().abandoned.remove(&tx_id)
    }

    #[cfg(any(test, feature = "test_helper"))]
    pub(super) fn last_group_size(&self) -> usize {
        self.last_group_size.load(Ordering::Acquire)
    }

    #[cfg(any(test, feature = "test_helper"))]
    pub(super) fn parked_tickets(&self) -> Vec<u64> {
        self.lock_group().parked.keys().copied().collect()
    }

    #[cfg(any(test, feature = "test_helper"))]
    pub(super) fn park_calls(&self) -> usize {
        self.park_calls.load(Ordering::Relaxed)
    }

    fn lock_group(&self) -> GroupGuard<'_> {
        GroupGuard {
            group: self.group.lock(),
            coordinator: self,
        }
    }
}

/// The locked group state. Its drop updates the shadow flags before it releases the lock.
struct GroupGuard<'a> {
    group: MutexGuard<'a, GroupState>,
    coordinator: &'a CommitCoordinator,
}

impl Drop for GroupGuard<'_> {
    fn drop(&mut self) {
        self.coordinator
            .has_parked
            .store(!self.group.parked.is_empty(), Ordering::Relaxed);
        self.coordinator.has_unsynced_full_sync.store(
            self.group.full_sync_written_through > self.group.durable_through,
            Ordering::Release,
        );
    }
}

impl Deref for GroupGuard<'_> {
    type Target = GroupState;

    fn deref(&self) -> &GroupState {
        &self.group
    }
}

impl DerefMut for GroupGuard<'_> {
    fn deref_mut(&mut self) -> &mut GroupState {
        &mut self.group
    }
}

fn take_parked_through(group: &mut GroupState, through: u64) -> Vec<Completion> {
    let keep = group.parked.split_off(&through.saturating_add(1));
    std::mem::replace(&mut group.parked, keep)
        .into_values()
        .collect()
}

fn wake(parked: impl IntoIterator<Item = Completion>) {
    for completion in parked {
        completion.complete(0);
    }
}

fn dense_prefix_cap(written_through: u64, retry: &HashSet<u64>) -> u64 {
    let mut cap = written_through;
    if let Some(hole) = retry.iter().copied().filter(|&t| t <= cap).min() {
        cap = hole.saturating_sub(1);
    }
    cap
}
