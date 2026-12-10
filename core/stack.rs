macro_rules! trace_stack {
    () => {
        let _stack = $crate::stack::trace_scope(concat!("line:", line!()));
    };
    ($label:expr $(,)?) => {
        let _stack = $crate::stack::trace_scope($label);
    };
    ($label:expr, $detail:expr $(,)?) => {
        let _stack = $crate::stack::trace_scope_with_detail($label, $detail);
    };
}
pub(crate) use trace_stack;

#[cfg(feature = "stacker")]
pub(crate) struct TraceGuard {
    label: &'static str,
    detail: Option<&'static str>,
}

#[cfg(feature = "stacker")]
impl TraceGuard {
    fn emit(&self, phase: &'static str) {
        if std::env::var_os("TURSO_TRACE_STACK").is_none() {
            return;
        }

        tracing::debug!(
            target: "turso_stack",
            label = self.label,
            detail = self.detail,
            phase,
            remaining_stack = stacker::remaining_stack(),
            "stacker remaining stack"
        );
    }
}

#[cfg(feature = "stacker")]
impl Drop for TraceGuard {
    fn drop(&mut self) {
        self.emit("exit");
    }
}

#[cfg(feature = "stacker")]
pub(crate) fn trace_scope(label: &'static str) -> TraceGuard {
    let guard = TraceGuard {
        label,
        detail: None,
    };
    guard.emit("enter");
    guard
}

#[cfg(feature = "stacker")]
pub(crate) fn trace_scope_with_detail(label: &'static str, detail: &'static str) -> TraceGuard {
    let guard = TraceGuard {
        label,
        detail: Some(detail),
    };
    guard.emit("enter");
    guard
}

#[cfg(feature = "stacker")]
pub(crate) fn trace_remaining(label: &'static str) {
    if std::env::var_os("TURSO_TRACE_STACK").is_none() {
        return;
    }

    tracing::debug!(
        target: "turso_stack",
        label,
        phase = "sample",
        remaining_stack = stacker::remaining_stack(),
        "stacker remaining stack"
    );
}

#[cfg(not(feature = "stacker"))]
#[inline]
pub(crate) fn trace_scope(_label: &'static str) {}

#[cfg(not(feature = "stacker"))]
#[inline]
pub(crate) fn trace_scope_with_detail(_label: &'static str, _detail: &'static str) {}

#[cfg(not(feature = "stacker"))]
#[inline]
pub(crate) fn trace_remaining(_label: &'static str) {}

/// The message of the error for a query that is nested too deeply for the
/// stack that is left. It is the message of PostgreSQL's error.
pub const STACK_DEPTH_LIMIT_EXCEEDED: &str = "stack depth limit exceeded";

/// The largest reserve of a statement. On the 2 MiB stack of a server worker,
/// the planner stops when less stack than this is left.
const STACK_RESERVE: usize = 256 * 1024;

std::thread_local! {
    /// The reserve of the statement that this thread plans now, or None when
    /// no check is active on this thread. The outermost check sets it, and its
    /// guard clears it.
    static STATEMENT_RESERVE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// Clears the reserve of the statement when the outermost check that set it
/// ends.
#[must_use]
pub(crate) struct StackCheckGuard {
    outermost: bool,
}

impl Drop for StackCheckGuard {
    fn drop(&mut self) {
        if self.outermost {
            STATEMENT_RESERVE.with(|reserve| reserve.set(None));
        }
    }
}

/// Refuses to plan one more level of nested query, or to code one more level
/// of nested expression, when the stack is almost used. The frontends bound
/// the depth of queries and expressions, but on a thread with a small stack,
/// such as a server worker, a query within these bounds can still use all of
/// the stack.
///
/// The first check of a statement on a thread is the outermost one. It sets
/// the reserve that [statement_reserve] gives. The checks that the outermost
/// check calls, directly or not, use the same reserve. Keep the returned guard
/// until the level that the check is for ends.
pub(crate) fn check_stack_depth() -> crate::Result<StackCheckGuard> {
    // stacker reads the bounds of the thread's own stack. Code that runs on a
    // different stack, such as a shuttle task, reads 0 because stacker clips a
    // stack pointer below these bounds to 0. On the thread's own stack the
    // reading cannot be 0, because the guard page stops the thread first. Thus
    // a reading of 0 means that the stack is not known, and the check passes.
    // On wasm, stacker cannot read the stack and gives None, so the check
    // passes.
    let Some(left) = stacker::remaining_stack().filter(|&left| left != 0) else {
        return Ok(StackCheckGuard { outermost: false });
    };
    STATEMENT_RESERVE.with(|reserve| match reserve.get() {
        Some(limit) if left < limit => Err(stack_depth_limit_exceeded_error()),
        Some(_) => Ok(StackCheckGuard { outermost: false }),
        None => {
            reserve.set(Some(statement_reserve(left)));
            Ok(StackCheckGuard { outermost: true })
        }
    })
}

/// The reserve of a statement that starts with `left` bytes of stack:
/// [STACK_RESERVE], or a quarter of `left` if that is less.
///
/// A fixed reserve refuses every statement on a thread whose whole stack is
/// smaller than the reserve. A reserve of a half refused statements that used
/// between a half and three quarters of a small stack, and that ran without
/// the check. A quarter stopped the same overflows in the measurements, so
/// the planner can use three quarters of a small stack.
#[turso_macros::spec(ensures: |out| *out <= STACK_RESERVE && *out <= left / 4)]
fn statement_reserve(left: usize) -> usize {
    STACK_RESERVE.min(left / 4)
}

#[cold]
#[inline(never)]
fn stack_depth_limit_exceeded_error() -> crate::LimboError {
    crate::LimboError::ParseError(STACK_DEPTH_LIMIT_EXCEEDED.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_reserve_is_a_quarter_of_a_small_stack() {
        assert_eq!(statement_reserve(2 << 20), STACK_RESERVE);
        assert_eq!(statement_reserve(1 << 20), STACK_RESERVE);
        assert_eq!(statement_reserve(512 << 10), 128 << 10);
        assert_eq!(statement_reserve(160 << 10), 40 << 10);
        assert_eq!(statement_reserve(0), 0);
    }
}
