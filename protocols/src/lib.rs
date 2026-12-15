//! Protocol cores. A core holds the state of one durability protocol as a
//! phase enum and a `step` function. It has no bytes, no page references, no
//! completions and no I/O. It emits effect values, and a shell in the pager
//! runs them.
//!
//! The crate has no dependencies and no interior mutability, so that Aeneas
//! can translate it to Lean.
#![cfg_attr(not(test), no_std)]

pub mod mvcc_commit;
pub mod mvcc_durability;
pub mod mvcc_exclusive;
pub mod mvcc_txn;
pub mod mvcc_versions;
pub mod mvcc_visibility;
pub mod rw_lock;
pub mod wal_checkpoint;
pub mod wal_commit;
pub mod wal_read;
pub mod wal_recovery;
pub mod wal_rollback;
pub mod wal_sync;
