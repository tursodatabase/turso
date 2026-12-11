use crate::mvcc::database::TxID;
use crate::sync::atomic::{AtomicU64, Ordering};
use crate::{turso_assert, TransactionMode};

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
}
