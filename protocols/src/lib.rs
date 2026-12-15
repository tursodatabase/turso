//! Protocol cores. A core holds the decisions of one concurrency or durability
//! protocol of Turso as pure functions or as a phase enum and a `step`
//! function. It has no bytes, no page references, no completions and no I/O.
//! The code in `core/` calls the core and does the I/O and the atomics.
//!
//! The crate has no dependencies and no interior mutability, so that Aeneas
//! can translate it to Lean (`protocols/lean/extract.sh`).
#![cfg_attr(not(test), no_std)]
pub mod mvcc_exclusive;
