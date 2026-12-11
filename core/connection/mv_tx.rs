use crate::mvcc::database::TxID;
use crate::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::sync::RwLock;
use crate::{turso_assert, TransactionMode};
use rustc_hash::FxHashMap as HashMap;

/// The MVCC transaction of a connection on one database, readable without a lock.
///
/// The top bit of the word says that there is a transaction. The next two bits hold its mode, and
/// the other bits hold its ID.
pub(super) struct AtomicMvTx(AtomicU64);

impl AtomicMvTx {
    const PRESENT: u64 = 1 << 63;
    const MODE_SHIFT: u32 = 61;
    const MODE_MASK: u64 = 0b11;
    const MAX_TX_ID: TxID = (1 << Self::MODE_SHIFT) - 1;

    pub(super) fn none() -> Self {
        Self(AtomicU64::new(0))
    }

    #[inline(always)]
    pub(super) fn get(&self) -> Option<(TxID, TransactionMode)> {
        let word = self.0.load(Ordering::Acquire);
        if word & Self::PRESENT == 0 {
            return None;
        }
        let mode = match (word >> Self::MODE_SHIFT) & Self::MODE_MASK {
            0 => TransactionMode::None,
            1 => TransactionMode::Read,
            2 => TransactionMode::Write,
            3 => TransactionMode::Concurrent,
            _ => unreachable!("two bits hold the mode"),
        };
        Some((word & Self::MAX_TX_ID, mode))
    }

    pub(super) fn set(&self, tx: Option<(TxID, TransactionMode)>) {
        let word = match tx {
            None => 0,
            Some((tx_id, mode)) => {
                turso_assert!(
                    tx_id <= Self::MAX_TX_ID,
                    "MVCC transaction ID must leave room for the mode",
                    { "tx_id": tx_id }
                );
                let mode: u64 = match mode {
                    TransactionMode::None => 0,
                    TransactionMode::Read => 1,
                    TransactionMode::Write => 2,
                    TransactionMode::Concurrent => 3,
                };
                Self::PRESENT | (mode << Self::MODE_SHIFT) | tx_id
            }
        };
        self.0.store(word, Ordering::Release);
    }
}

type MvTxByDatabase = HashMap<usize, (TxID, TransactionMode)>;

/// The MVCC transactions of a connection on its attached databases.
pub(super) struct AttachedMvTxs {
    /// None until the first transaction on an attached database, because most connections attach
    /// no MVCC database.
    by_database: RwLock<Option<Box<MvTxByDatabase>>>,
    /// Lets a connection with no attached transaction skip the lock.
    has_any: AtomicBool,
}

impl AttachedMvTxs {
    pub(super) fn new() -> Self {
        Self {
            by_database: RwLock::new(None),
            has_any: AtomicBool::new(false),
        }
    }

    /// Returns `None` when there is no attached transaction.
    #[inline(always)]
    pub(super) fn read<R>(&self, f: impl FnOnce(&MvTxByDatabase) -> R) -> Option<R> {
        if !self.has_any.load(Ordering::Acquire) {
            return None;
        }
        let txs = self.by_database.read();
        let txs = txs.as_deref();
        turso_assert!(
            txs.is_some(),
            "attached MVCC transactions must exist when the flag is set"
        );
        txs.map(f)
    }

    /// Out of line, so that the callers inline only the path of the main database.
    #[inline(never)]
    pub(super) fn get(&self, db: usize) -> Option<(TxID, TransactionMode)> {
        self.read(|txs| txs.get(&db).copied()).flatten()
    }

    pub(super) fn update(&self, change: impl FnOnce(&mut Option<Box<MvTxByDatabase>>)) {
        let mut txs = self.by_database.write();
        change(&mut txs);
        let has_any = txs.as_ref().is_some_and(|txs| !txs.is_empty());
        self.has_any.store(has_any, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_id_and_mode_up_to_the_largest_id() {
        let slot = AtomicMvTx::none();
        assert_eq!(slot.get(), None);
        for mode in [
            TransactionMode::None,
            TransactionMode::Read,
            TransactionMode::Write,
            TransactionMode::Concurrent,
        ] {
            for tx_id in [0, 1, 0x1fff_ffff_ffff_ffff] {
                slot.set(Some((tx_id, mode)));
                assert_eq!(slot.get(), Some((tx_id, mode)));
            }
        }
        slot.set(None);
        assert_eq!(slot.get(), None);
    }

    #[test]
    #[should_panic(expected = "MVCC transaction ID must leave room for the mode")]
    fn refuses_an_id_that_overwrites_the_mode() {
        AtomicMvTx::none().set(Some((0x2000_0000_0000_0000, TransactionMode::Read)));
    }

    #[test]
    fn attached_transactions_are_visible_until_the_last_one_ends() {
        let txs = AttachedMvTxs::new();
        assert_eq!(txs.read(|_| ()), None);

        txs.update(|txs| {
            let txs = txs.get_or_insert_with(Box::default);
            txs.insert(2, (7, TransactionMode::Read));
            txs.insert(3, (8, TransactionMode::Concurrent));
        });
        txs.update(|txs| {
            txs.as_deref_mut().unwrap().remove(&2);
        });
        assert_eq!(txs.get(2), None);
        assert_eq!(txs.get(3), Some((8, TransactionMode::Concurrent)));

        txs.update(|txs| txs.as_deref_mut().unwrap().clear());
        assert_eq!(txs.read(|_| ()), None);
    }
}
