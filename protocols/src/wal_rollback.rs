//! Core of the WAL rollback.
//!
//! A full rollback (`ROLLBACK`) moves the WAL position of the connection back
//! to the committed snapshot. A savepoint rollback moves it back to the
//! position that the savepoint captured. In both cases the shell drops the
//! cached frames above the new position, because a later append writes new
//! frames at those positions.
//!
//! - [`plan`] is the decision of `WalFile::rollback`.
//! - [`must_discard_on_rollback`] is the decision of
//!   `PageRef::must_discard_on_rollback`.

/// The WAL position of a connection: the max frame, the checksum of the frame
/// at the max frame, and the WAL generation (`checkpoint_seq`). Only the tests
/// derive `Debug` and `PartialEq`, because Aeneas translates these impls of a
/// tuple as axioms.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub struct WalPos {
    pub frame: u64,
    pub checksum: (u32, u32),
    pub checkpoint_seq: u32,
}

/// What the shell does for a rollback.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub struct RollbackPlan {
    /// The new max frame of the connection. The shell drops the cached frames
    /// above it.
    pub max_frame: u64,
    /// The new last checksum of the connection.
    pub checksum: (u32, u32),
    /// Reset the internal states of the WAL (a full rollback only).
    pub reset_states: bool,
}

/// A savepoint position that cannot occur. The shell asserts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Impossible {
    /// The savepoint position is from an earlier WAL generation. A savepoint
    /// of the current write transaction has a position of the current
    /// generation, because no restart can occur while the write lock is held.
    StaleGeneration,
    /// The savepoint position is below the committed max frame. The committed
    /// max frame does not move while the write lock is held.
    BehindCommitted,
}

/// `WalFile::rollback`: the new WAL position of the connection.
/// `committed` is the committed snapshot. `savepoint` is the position of the
/// savepoint for a savepoint rollback, or `None` for a full rollback.
pub fn plan(committed: WalPos, savepoint: Option<WalPos>) -> Result<RollbackPlan, Impossible> {
    match savepoint {
        None => Ok(RollbackPlan {
            max_frame: committed.frame,
            checksum: committed.checksum,
            reset_states: true,
        }),
        Some(sp) => {
            if sp.checkpoint_seq != committed.checkpoint_seq {
                Err(Impossible::StaleGeneration)
            } else if sp.frame < committed.frame {
                Err(Impossible::BehindCommitted)
            } else {
                Ok(RollbackPlan {
                    max_frame: sp.frame,
                    checksum: sp.checksum,
                    reset_states: false,
                })
            }
        }
    }
}

/// `PageRef::must_discard_on_rollback`: the rollback removes the page from the
/// page cache. `dirty_or_locked`: the page is dirty or locked. `loaded`: the
/// page is loaded. `pinned`: the pin count is above 0. `wal_frame`: the WAL
/// frame that the WAL tag of the page holds, if any.
pub fn must_discard_on_rollback(
    dirty_or_locked: bool,
    loaded: bool,
    pinned: bool,
    wal_frame: Option<u64>,
    committed_max_frame: u64,
) -> bool {
    if dirty_or_locked || !loaded || pinned {
        return true;
    }
    match wal_frame {
        Some(frame) => frame > committed_max_frame,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const COMMITTED: WalPos = WalPos {
        frame: 10,
        checksum: (1, 2),
        checkpoint_seq: 3,
    };

    #[test]
    fn full_rollback_goes_to_committed() {
        assert_eq!(
            plan(COMMITTED, None),
            Ok(RollbackPlan {
                max_frame: 10,
                checksum: (1, 2),
                reset_states: true
            })
        );
    }

    #[test]
    fn savepoint_rollback_goes_to_savepoint() {
        let sp = WalPos {
            frame: 14,
            checksum: (7, 8),
            checkpoint_seq: 3,
        };
        assert_eq!(
            plan(COMMITTED, Some(sp)),
            Ok(RollbackPlan {
                max_frame: 14,
                checksum: (7, 8),
                reset_states: false
            })
        );
        let at = WalPos { frame: 10, ..sp };
        assert_eq!(plan(COMMITTED, Some(at)).map(|p| p.max_frame), Ok(10));
    }

    #[test]
    fn savepoint_of_other_generation_is_impossible() {
        let sp = WalPos {
            frame: 14,
            checksum: (7, 8),
            checkpoint_seq: 2,
        };
        assert_eq!(plan(COMMITTED, Some(sp)), Err(Impossible::StaleGeneration));
        // The generation check comes first.
        let behind = WalPos { frame: 1, ..sp };
        assert_eq!(
            plan(COMMITTED, Some(behind)),
            Err(Impossible::StaleGeneration)
        );
    }

    #[test]
    fn savepoint_behind_committed_is_impossible() {
        let sp = WalPos {
            frame: 9,
            checksum: (7, 8),
            checkpoint_seq: 3,
        };
        assert_eq!(plan(COMMITTED, Some(sp)), Err(Impossible::BehindCommitted));
    }

    #[test]
    fn discard_dirty_locked_unloaded_or_pinned() {
        assert!(must_discard_on_rollback(true, true, false, None, 10));
        assert!(must_discard_on_rollback(false, false, false, None, 10));
        assert!(must_discard_on_rollback(false, true, true, None, 10));
    }

    #[test]
    fn discard_only_frames_above_committed() {
        assert!(!must_discard_on_rollback(false, true, false, None, 10));
        assert!(!must_discard_on_rollback(false, true, false, Some(10), 10));
        assert!(must_discard_on_rollback(false, true, false, Some(11), 10));
    }
}
