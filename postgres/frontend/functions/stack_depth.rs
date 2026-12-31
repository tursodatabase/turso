//! Port of `src/backend/utils/misc/stack_depth.c`.

use std::cell::Cell;

use turso_core::Result;

use super::error::{Report, ERRCODE_STATEMENT_TOO_COMPLEX};

/// Fails when the stack is too deep. A function that calls itself for each
/// level of a JSON value calls it, so that a value with very many levels gives
/// an error and does not end the process. The function keeps the guard until
/// it returns: `let _depth = check_stack_depth()?;`.
// FIXME(pg-stack-depth): PostgreSQL compares the depth of the stack of the
// process with the setting `max_stack_depth` (2MB when the server starts).
// A port cannot read where the stack of its thread starts nor how large it
// is, and a thread of the engine can have a stack of only 2MB. So the depth
// here is from the outermost function that keeps its guard, and the limit is
// 1MB, half of PostgreSQL's 2MB. The stack that the engine used before that
// function does not count. PostgreSQL parses about 16000 levels of JSON
// arrays. The number of levels here is smaller and is not the
// same in each build: a frame of a build without optimization is larger, so
// that build reaches the limit at fewer levels (a debug build fails at 1000
// levels, which PostgreSQL parses). A function of the engine that gives the
// stack that is left, with the setting, replaces this.
pub(super) fn check_stack_depth() -> Result<StackDepthGuard> {
    let outer_base = STACK_BASE.get();
    let guard = StackDepthGuard {
        base: outer_base.unwrap_or_else(stack_address),
        outermost: outer_base.is_none(),
    };
    STACK_BASE.set(Some(guard.base));
    guard.check()?;
    Ok(guard)
}

/// A function that called [check_stack_depth] keeps this until it returns.
/// The guard of the outermost function clears [STACK_BASE], because the next
/// call on the thread can run on a different stack. The stack does not change
/// while a guard is alive, because a port does no I/O: it runs to its end.
#[must_use = "the depth is measured from the outermost function that keeps its guard"]
pub(super) struct StackDepthGuard {
    /// The value of [STACK_BASE] while this guard is alive.
    base: usize,
    outermost: bool,
}

impl StackDepthGuard {
    /// Fails when the stack is too deep. A function that calls itself takes
    /// the guard of its caller and calls this. It keeps no guard of its own,
    /// so each level of a value uses less stack, and a value can have more
    /// levels.
    pub(super) fn check(&self) -> Result<()> {
        // The stack grows to lower addresses. Two calls that the compiler puts
        // in one frame can have their markers in the other order.
        if self.base.saturating_sub(stack_address()) > STACK_DEPTH_LIMIT {
            return Err(
                Report::new(ERRCODE_STATEMENT_TOO_COMPLEX, "stack depth limit exceeded")
                    .hint(format!(
                    "Increase the configuration parameter \"max_stack_depth\" (currently {}kB), \
             after ensuring the platform's stack depth limit is adequate.",
                    STACK_DEPTH_LIMIT / 1024
                ))
                    .into(),
            );
        }
        Ok(())
    }
}

impl Drop for StackDepthGuard {
    fn drop(&mut self) {
        if self.outermost {
            STACK_BASE.set(None);
        }
    }
}

// The stack belongs to the thread. The guard clears the address when the
// outermost call ends.
// ast-grep-ignore: no-thread-local
thread_local! {
    /// The address of the stack at the outermost call of [check_stack_depth]
    /// whose [StackDepthGuard] is alive. None when there is no such guard.
    static STACK_BASE: Cell<Option<usize>> = const { Cell::new(None) };
}

/// The bytes of stack that a port uses before it fails.
pub(super) const STACK_DEPTH_LIMIT: usize = 1024 * 1024;

/// The address of a variable on the stack of the caller, more or less.
/// The difference of two such addresses is the stack that the calls in
/// between use.
#[inline(never)]
pub(super) fn stack_address() -> usize {
    let here = 0u8;
    std::ptr::from_ref(std::hint::black_box(&here)) as usize
}
