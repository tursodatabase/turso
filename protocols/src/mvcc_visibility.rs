//! Row-version visibility and write-write conflict detection of MVCC under
//! snapshot isolation (Hekaton, sections 2.5 and 2.6).
//!
//! A row version has a begin field and an end field. Each field is unset, a
//! commit timestamp, or the ID of the transaction that wrote it. The shell in
//! `core/mvcc/database/mod.rs` looks up the state of that transaction and gives
//! it to the core as a [`Mark`]. The core decides. It returns a [`Verdict`]: a
//! decision, and the effect "register a commit dependency" when the decision
//! is speculative. The shell runs the effect.

/// The state of a transaction. It is the same as
/// `core::mvcc::database::TransactionState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxState {
    Active,
    /// The transaction prepares to commit at this end timestamp.
    Preparing(u64),
    Aborted,
    Terminated,
    Committed(u64),
}

/// Where the shell found the state of a transaction ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    /// The transaction is in the map of live transactions.
    Live(TxState),
    /// The transaction is only in the cache of finalized states.
    Finalized(TxState),
    /// The transaction is in neither place.
    Gone,
}

/// The begin or end field of a row version, with the state of its
/// transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mark {
    Unset,
    /// The commit timestamp of a committed transaction.
    Ts(u64),
    /// The ID of a transaction that did not convert the field to a timestamp yet.
    Tx {
        id: u64,
        owner: Owner,
    },
}

/// The transaction that reads or writes the row version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reader {
    pub tx_id: u64,
    pub begin_ts: u64,
}

/// A state that the shell must never give to the core. The shell panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Violation {
    /// The begin timestamp of the reader is equal to a commit or end timestamp.
    /// Timestamps are strictly monotonic.
    EqualTimestamps,
    /// The reader reads its own row version while it prepares.
    OwnVersionWhilePreparing,
    /// The finalized cache holds a state that is not final.
    LiveStateInFinalizedCache,
}

/// The decision about one field of a row version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Visible,
    Hidden,
    /// Visible. The shell registers a commit dependency of the reader on the
    /// transaction with this ID.
    VisibleWithDependency(u64),
    /// Hidden. The shell registers a commit dependency of the reader on the
    /// transaction with this ID.
    HiddenWithDependency(u64),
    Impossible(Violation),
}

/// Decides if the begin field `begin` of a row version lets `reader` see the
/// version. `end_unset` is true when the end field of the version is unset.
pub fn begin_visible(reader: Reader, begin: Mark, end_unset: bool) -> Verdict {
    match begin {
        Mark::Ts(ts) => visible_after(reader, ts),
        Mark::Tx { id, owner } => match owner {
            Owner::Live(state) => match state {
                TxState::Active => {
                    if reader.tx_id == id && end_unset {
                        Verdict::Visible
                    } else {
                        Verdict::Hidden
                    }
                }
                // Hekaton Table 1: a speculative read of a version that a
                // preparing transaction wrote.
                TxState::Preparing(end_ts) => {
                    if reader.tx_id == id {
                        Verdict::Impossible(Violation::OwnVersionWhilePreparing)
                    } else if reader.begin_ts == end_ts {
                        Verdict::Impossible(Violation::EqualTimestamps)
                    } else if reader.begin_ts > end_ts {
                        Verdict::VisibleWithDependency(id)
                    } else {
                        Verdict::Hidden
                    }
                }
                TxState::Committed(ts) => visible_after(reader, ts),
                TxState::Aborted | TxState::Terminated => Verdict::Hidden,
            },
            Owner::Finalized(state) => match state {
                TxState::Committed(ts) => visible_after(reader, ts),
                TxState::Aborted | TxState::Terminated => Verdict::Hidden,
                TxState::Active | TxState::Preparing(_) => {
                    Verdict::Impossible(Violation::LiveStateInFinalizedCache)
                }
            },
            // The transaction converted its IDs to timestamps and left the
            // map, but the shell read the old ID. Hide the version.
            Owner::Gone => Verdict::Hidden,
        },
        Mark::Unset => Verdict::Hidden,
    }
}

/// A version that a transaction committed at `ts` is visible to `reader` when
/// `ts` is before the begin timestamp of `reader`.
fn visible_after(reader: Reader, ts: u64) -> Verdict {
    if reader.begin_ts == ts {
        Verdict::Impossible(Violation::EqualTimestamps)
    } else if reader.begin_ts > ts {
        Verdict::Visible
    } else {
        Verdict::Hidden
    }
}

/// Decides if the end field `end` of a row version lets `reader` see the
/// version. The version is visible when nothing deleted or replaced it before
/// the snapshot of `reader`.
pub fn end_visible(reader: Reader, end: Mark) -> Verdict {
    match end {
        Mark::Ts(ts) => hidden_after(reader, ts),
        Mark::Tx { id, owner } => match owner {
            Owner::Live(state) => match state {
                // https://avi.im/blag/2023/hekaton-paper-typo/
                TxState::Active => {
                    if reader.tx_id != id {
                        Verdict::Visible
                    } else {
                        Verdict::Hidden
                    }
                }
                // Hekaton Table 2: a speculative ignore of the version.
                TxState::Preparing(end_ts) => {
                    if reader.tx_id == id {
                        Verdict::Impossible(Violation::OwnVersionWhilePreparing)
                    } else if reader.begin_ts < end_ts {
                        Verdict::Visible
                    } else {
                        Verdict::HiddenWithDependency(id)
                    }
                }
                TxState::Committed(ts) => hidden_after(reader, ts),
                // Terminated comes only after Aborted, and the abort resets the
                // end field.
                TxState::Aborted | TxState::Terminated => Verdict::Visible,
            },
            Owner::Finalized(state) => match state {
                TxState::Committed(ts) => hidden_after(reader, ts),
                TxState::Aborted | TxState::Terminated => Verdict::Visible,
                TxState::Active | TxState::Preparing(_) => {
                    Verdict::Impossible(Violation::LiveStateInFinalizedCache)
                }
            },
            // The transaction converted its IDs to timestamps and left the map.
            Owner::Gone => Verdict::Visible,
        },
        Mark::Unset => Verdict::Visible,
    }
}

/// A deletion that a transaction committed at `ts` hides the version from
/// `reader` when `ts` is before the begin timestamp of `reader`.
fn hidden_after(reader: Reader, ts: u64) -> Verdict {
    if reader.begin_ts < ts {
        Verdict::Visible
    } else {
        Verdict::Hidden
    }
}

/// Decides if `writer` conflicts with another transaction when it updates or
/// deletes a row version with the end field `end`. An end field that is set
/// is a write lock on the version (Hekaton 2.6). `owner` in `end` is the
/// state from the live map, else from the finalized cache.
pub fn write_write_conflict(writer: Reader, end: Mark) -> bool {
    match end {
        Mark::Tx { id, owner } => {
            if id == writer.tx_id {
                false
            } else {
                match owner {
                    Owner::Live(state) | Owner::Finalized(state) => match state {
                        TxState::Aborted | TxState::Terminated => false,
                        TxState::Active | TxState::Preparing(_) | TxState::Committed(_) => true,
                    },
                    // Treat a missing transaction as a conflict.
                    Owner::Gone => true,
                }
            }
        }
        // A deletion committed before the snapshot does not conflict. A
        // deletion committed after the snapshot does.
        Mark::Ts(end_ts) => end_ts > writer.begin_ts,
        Mark::Unset => false,
    }
}
