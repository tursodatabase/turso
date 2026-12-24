//! Reproducers for open GitHub issues of the Rust binding.
//!
//! Each module `issue_<N>` reproduces the open issue N. Each test asserts the
//! correct behavior, and `#[should_panic(expected = ..)]` inverts the result.
//! The expected text names the wrong behavior, so an unrelated panic does not count.
//! While the issue is open, the test passes. When a change fixes the issue, the
//! test fails with "test did not panic as expected". Then remove the
//! `should_panic` attribute and move the test to `tests/integration_tests.rs`.
//!
//! Run: `cargo test -p turso --test issues`.

mod issue_11746;
mod issue_11759;
mod issue_13330;
mod issue_14030;
