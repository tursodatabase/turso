use super::{LogRecord, TxID};
use crate::io::Completion;
use crate::storage::wal::TursoRwLock;
use crate::sync::atomic::{fence, AtomicBool, AtomicUsize, Ordering};
use crate::sync::Arc;
use crate::sync::Mutex;
use crate::SyncMode;
use rustc_hash::FxHashSet as HashSet;
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug)]
pub(crate) struct QueuedCommit {
    pub ticket: u64,
    pub tx_id: TxID,
    pub log_record: LogRecord,
    pub sync_mode: SyncMode,
}

#[derive(Debug)]
pub(crate) struct GroupBatch {
    pub rest: VecDeque<QueuedCommit>,
    pub writing: QueuedCommit,
    pub advanced_through: Option<u64>,
}

impl GroupBatch {
    pub fn from_lead(writing: QueuedCommit, rest: VecDeque<QueuedCommit>) -> Self {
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

pub(crate) enum GroupWork {
    Lead {
        writing: QueuedCommit,
        rest: VecDeque<QueuedCommit>,
    },
    SyncPrefix,
    None,
}

pub(crate) enum EnqueueOrLead {
    Lead {
        writing: QueuedCommit,
        rest: VecDeque<QueuedCommit>,
    },
    SyncPrefix {
        ticket: u64,
    },
    Wait {
        ticket: u64,
    },
}

#[derive(Debug)]
pub(crate) struct CommitCoordinator {
    pub pager_commit_lock: Arc<TursoRwLock>,
    group_commit_enabled: AtomicBool,
    parked_count: AtomicUsize,
    has_unsynced_full_sync: AtomicBool,
    group: Mutex<GroupState>,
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
            parked_count: AtomicUsize::new(0),
            has_unsynced_full_sync: AtomicBool::new(false),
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
            #[cfg(any(test, feature = "test_helper"))]
            last_group_size: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test_helper"))]
            park_calls: AtomicUsize::new(0),
        }
    }

    /// The completion a waiter sleeps on while another transaction holds the
    /// commit lock. Returns a plain yield when the waiter can already make
    /// progress, so the lock check and the registration happen under one
    /// lock and a release cannot slip in between them.
    pub(crate) fn park(&self, ticket: u64) -> Completion {
        #[cfg(any(test, feature = "test_helper"))]
        self.park_calls.fetch_add(1, Ordering::Relaxed);
        self.parked_count.fetch_add(1, Ordering::SeqCst);
        let mut group = self.group.lock();
        let can_progress = group.durable_through >= ticket
            || group.retry.contains(&ticket)
            || !self.pager_commit_lock.is_write_locked();
        if can_progress {
            self.parked_count.fetch_sub(1, Ordering::Relaxed);
            return Completion::new_yield();
        }
        match group.parked.entry(ticket) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                let completion = Completion::new_wait();
                entry.insert(completion.clone());
                completion
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                self.parked_count.fetch_sub(1, Ordering::Relaxed);
                entry.get().clone()
            }
        }
    }

    pub(crate) fn unlock_pager_commit_lock(&self) {
        self.pager_commit_lock.unlock();
        fence(Ordering::SeqCst);
        if self.parked_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let woken = {
            let mut group = self.group.lock();
            take_parked_through(&mut group, u64::MAX, &self.parked_count)
        };
        wake(woken);
    }

    pub(crate) fn group_commit_enabled(&self) -> bool {
        self.group_commit_enabled.load(Ordering::Acquire)
    }

    pub(crate) fn set_group_commit_enabled(&self, enabled: bool) {
        self.group_commit_enabled.store(enabled, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn enqueue(&self, tx_id: TxID, log_record: LogRecord, sync_mode: SyncMode) -> u64 {
        let mut group = self.group.lock();
        group.next_ticket += 1;
        let ticket = group.next_ticket;
        group.pending.push_back(QueuedCommit {
            ticket,
            tx_id,
            log_record,
            sync_mode,
        });
        ticket
    }

    /// Fast-path entry into group commit: tries the commit lock up front so an
    /// uncontended committer takes leadership under a single mutex acquisition
    /// without going through `AwaitGroupCommit`.
    pub(crate) fn try_lead_or_enqueue(
        &self,
        tx_id: TxID,
        log_record: LogRecord,
        sync_mode: SyncMode,
    ) -> EnqueueOrLead {
        let got_lock = self.pager_commit_lock.write();
        let mut group = self.group.lock();
        group.next_ticket += 1;
        let ticket = group.next_ticket;
        let entry = QueuedCommit {
            ticket,
            tx_id,
            log_record,
            sync_mode,
        };
        if !got_lock {
            group.pending.push_back(entry);
            return EnqueueOrLead::Wait { ticket };
        }
        if !group.retry.is_empty() {
            group.pending.push_back(entry);
            if group.written_through > group.durable_through {
                return EnqueueOrLead::SyncPrefix { ticket };
            }
            drop(group);
            self.unlock_pager_commit_lock();
            return EnqueueOrLead::Wait { ticket };
        }
        if group.pending.is_empty() {
            #[cfg(any(test, feature = "test_helper"))]
            self.last_group_size.store(1, Ordering::Release);
            EnqueueOrLead::Lead {
                writing: entry,
                rest: VecDeque::new(),
            }
        } else {
            group.pending.push_back(entry);
            let writing = group
                .pending
                .pop_front()
                .expect("pending queue is non-empty");
            let rest = std::mem::take(&mut group.pending);
            #[cfg(any(test, feature = "test_helper"))]
            self.last_group_size
                .store(rest.len() + 1, Ordering::Release);
            EnqueueOrLead::Lead { writing, rest }
        }
    }

    #[cfg(test)]
    pub(crate) fn take_pending(&self) -> VecDeque<QueuedCommit> {
        let mut group = self.group.lock();
        let batch = std::mem::take(&mut group.pending);
        #[cfg(test)]
        if !batch.is_empty() {
            self.last_group_size.store(batch.len(), Ordering::Release);
        }
        batch
    }

    pub(crate) fn take_work(&self) -> GroupWork {
        let mut group = self.group.lock();
        if !group.retry.is_empty() {
            return if group.written_through > group.durable_through {
                GroupWork::SyncPrefix
            } else {
                GroupWork::None
            };
        }
        match group.pending.pop_front() {
            Some(writing) => {
                let rest = std::mem::take(&mut group.pending);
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

    pub(crate) fn requeue(&self, records: impl DoubleEndedIterator<Item = QueuedCommit>) {
        let mut group = self.group.lock();
        for entry in records.rev() {
            group.pending.push_front(entry);
        }
    }

    #[cfg(test)]
    pub(crate) fn mark_durable(&self, ticket: u64) {
        let woken = {
            let mut group = self.group.lock();
            let ticket = dense_prefix_cap(ticket, group.written_through, &group.retry);
            group.durable_through = group.durable_through.max(ticket);
            let durable_through = group.durable_through;
            self.has_unsynced_full_sync.store(
                group.full_sync_written_through > durable_through,
                Ordering::Release,
            );
            // request_retry runs before a later commit is marked durable.
            if !group.dropped_claimed.is_empty() {
                group
                    .dropped_claimed
                    .retain(|&dropped| dropped > durable_through);
            }
            take_parked_through(&mut group, durable_through, &self.parked_count)
        };
        wake(woken);
    }

    pub(crate) fn mark_durable_written(&self) {
        let woken = {
            let mut group = self.group.lock();
            let ticket =
                dense_prefix_cap(group.written_through, group.written_through, &group.retry);
            group.durable_through = group.durable_through.max(ticket);
            let durable_through = group.durable_through;
            self.has_unsynced_full_sync.store(
                group.full_sync_written_through > durable_through,
                Ordering::Release,
            );
            if !group.dropped_claimed.is_empty() {
                group
                    .dropped_claimed
                    .retain(|&dropped| dropped > durable_through);
            }
            take_parked_through(&mut group, durable_through, &self.parked_count)
        };
        wake(woken);
    }

    /// Combines `note_written`, optional `note_full_sync_written`, and
    /// `clear_issued` under a single lock acquisition.
    pub(crate) fn finish_written_record(&self, ticket: u64, full_sync: bool) {
        let mut group = self.group.lock();
        group.dropped_claimed.remove(&ticket);
        if group.retry.is_empty() || !group.retry.iter().any(|&hole| hole <= ticket) {
            group.written_through = group.written_through.max(ticket);
        }
        if full_sync {
            group.full_sync_written_through = group.full_sync_written_through.max(ticket);
            if group.full_sync_written_through > group.durable_through {
                self.has_unsynced_full_sync.store(true, Ordering::Release);
            }
        }
        group.issued = None;
    }

    pub(crate) fn durable_through(&self) -> u64 {
        self.group.lock().durable_through
    }

    pub(crate) fn note_written(&self, ticket: u64) {
        let mut group = self.group.lock();
        group.dropped_claimed.remove(&ticket);
        if group.retry.iter().any(|&hole| hole <= ticket) {
            return;
        }
        group.written_through = group.written_through.max(ticket);
    }

    pub(crate) fn needs_full_sync(&self) -> bool {
        self.has_unsynced_full_sync.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn written_through(&self) -> u64 {
        self.group.lock().written_through
    }

    /// Removes `ticket` from the queue. Returns whether it was still waiting.
    pub(crate) fn drop_pending(&self, ticket: u64) -> bool {
        let mut group = self.group.lock();
        group.retry.remove(&ticket);
        if group.parked.remove(&ticket).is_some() {
            self.parked_count.fetch_sub(1, Ordering::Relaxed);
        }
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

    pub(crate) fn request_retry(&self, ticket: u64) {
        let woken = {
            let mut group = self.group.lock();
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
                self.has_unsynced_full_sync.store(
                    group.full_sync_written_through > group.durable_through,
                    Ordering::Release,
                );
                let removed = group.parked.remove(&ticket);
                if removed.is_some() {
                    self.parked_count.fetch_sub(1, Ordering::Relaxed);
                }
                removed
            }
        };
        wake(woken);
    }

    pub(crate) fn take_retry(&self, ticket: u64) -> bool {
        self.group.lock().retry.remove(&ticket)
    }

    pub(crate) fn note_write_issued(&self, tx_id: TxID) {
        self.group.lock().issued = Some(tx_id);
    }

    pub(crate) fn clear_issued(&self) {
        self.group.lock().issued = None;
    }

    pub(crate) fn abandon_if_issued(&self, tx_id: TxID) -> bool {
        let mut group = self.group.lock();
        if group.issued == Some(tx_id) {
            group.abandoned.insert(tx_id);
            true
        } else {
            false
        }
    }

    pub(crate) fn is_abandoned(&self, tx_id: TxID) -> bool {
        self.group.lock().abandoned.contains(&tx_id)
    }

    pub(crate) fn take_abandoned(&self, tx_id: TxID) -> bool {
        self.group.lock().abandoned.remove(&tx_id)
    }

    #[cfg(any(test, feature = "test_helper"))]
    pub(crate) fn last_group_size(&self) -> usize {
        self.last_group_size.load(Ordering::Acquire)
    }

    #[cfg(any(test, feature = "test_helper"))]
    pub(crate) fn parked_tickets(&self) -> Vec<u64> {
        self.group.lock().parked.keys().copied().collect()
    }

    #[cfg(any(test, feature = "test_helper"))]
    pub(crate) fn park_calls(&self) -> usize {
        self.park_calls.load(Ordering::Relaxed)
    }
}

fn take_parked_through(
    group: &mut GroupState,
    through: u64,
    parked_count: &AtomicUsize,
) -> Vec<Completion> {
    if group.parked.is_empty() {
        return Vec::new();
    }
    let keep = group.parked.split_off(&through.saturating_add(1));
    let woken: Vec<Completion> = std::mem::replace(&mut group.parked, keep)
        .into_values()
        .collect();
    if !woken.is_empty() {
        parked_count.fetch_sub(woken.len(), Ordering::Relaxed);
    }
    woken
}

fn wake(parked: impl IntoIterator<Item = Completion>) {
    for completion in parked {
        completion.complete(0);
    }
}

fn dense_prefix_cap(ticket: u64, written_through: u64, retry: &HashSet<u64>) -> u64 {
    let mut cap = ticket.min(written_through);
    if let Some(hole) = retry.iter().copied().filter(|&t| t <= cap).min() {
        cap = hole.saturating_sub(1);
    }
    cap
}
