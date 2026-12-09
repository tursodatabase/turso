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

/// The planner stops when less stack than this is left.
const STACK_RESERVE: usize = 256 * 1024;

/// Refuses to plan one more level of nested query, or to code one more level
/// of nested expression, when the stack is almost used. The frontends bound
/// the depth of queries and expressions, but on a thread with a small stack,
/// such as a server worker, a query within these bounds can still use all of
/// the stack.
pub(crate) fn check_stack_depth() -> crate::Result<()> {
    // stacker reads the bounds of the thread's own stack. Code that runs on a
    // different stack, such as a shuttle task, reads 0 because stacker clips a
    // stack pointer below these bounds to 0. On the thread's own stack the
    // reading cannot be 0, because the guard page stops the thread first. Thus
    // a reading of 0 means that the stack is not known, and the check passes.
    // On wasm, stacker cannot read the stack and gives None, so the check
    // passes.
    if stacker::remaining_stack().is_some_and(|left| (1..STACK_RESERVE).contains(&left)) {
        return Err(stack_depth_limit_exceeded_error());
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn stack_depth_limit_exceeded_error() -> crate::LimboError {
    crate::LimboError::ParseError(STACK_DEPTH_LIMIT_EXCEEDED.to_string())
}
